"""Claim: order, accepted/published types, exclusivity under concurrency, tokens, rollback."""

from __future__ import annotations

import asyncio
import secrets
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from fronta import Client, Reason, Settings, State, Worker, codec
from fronta.model import NewTask
from tests import workers
from tests.conftest import CLAIM_TOKEN, FAST, running_all, settle, wait_until
from tests.workers import In, fail_task, limited_task, sleep_task


async def publish(client, conn, *definitions):
    for definition in definitions:
        await client.store.publish_types(conn, [definition.spec])


async def claim(client, conn, *types, token=CLAIM_TOKEN):
    return (
        (
            await client.store.claim(
                conn, types=list(types), worker="w", lease_s=30, count=1, token=token
            )
        ).tasks
        or [None]
    )[0]


async def test_claim_order_is_priority_desc_run_at_asc_id_asc(client, conn):
    await publish(client, conn, sleep_task)
    past = datetime.now(UTC) - timedelta(seconds=10)
    earlier = past - timedelta(seconds=5)
    a = await client.enqueue(sleep_task, In(n=1), priority=0, run_at=past)
    b = await client.enqueue(sleep_task, In(n=2), priority=5, run_at=past)
    c = await client.enqueue(sleep_task, In(n=3), priority=5, run_at=earlier)
    d = await client.enqueue(sleep_task, In(n=4), priority=5, run_at=past)
    e = await client.enqueue(sleep_task, In(n=5), priority=-1)
    order = [(await claim(client, conn, "sleep")).id for _ in range(5)]
    assert order == [c, b, d, a, e]
    assert await claim(client, conn, "sleep") is None


async def test_only_accepted_types_are_claimed(client, conn):
    await publish(client, conn, sleep_task, fail_task)
    await client.enqueue(sleep_task, In())
    fail_id = await client.enqueue(fail_task, In())
    row = await claim(client, conn, "fail")
    assert row is not None
    assert row.id == fail_id
    assert await claim(client, conn, "fail") is None


async def test_only_published_types_are_claimed(client, conn):
    await client.store.enqueue(conn, NewTask("unpublished", "{}"))
    assert await claim(client, conn, "unpublished") is None
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.store.enqueue(conn, NewTask("sleep", "{}"))
    assert (await claim(client, conn, "unpublished", "sleep")).type == "sleep"


async def test_a_claim_increments_the_attempt(client, conn):
    await publish(client, conn, sleep_task)
    await client.enqueue(sleep_task, In(), retries=1)
    first = await claim(client, conn, "sleep")
    assert first.state is State.RUNNING
    assert first.attempt == 1
    assert first.lease_until is not None
    assert first.worker == "w"
    assert await settle(client, conn, first, Reason.SHUTDOWN) is State.QUEUED
    second = await claim(client, conn, "sleep")
    assert second.attempt == 2


async def test_a_released_task_gets_its_attempt_and_its_place_back(client, conn):
    await publish(client, conn, sleep_task)
    first = await client.enqueue(sleep_task, In())
    second = await client.enqueue(sleep_task, In())
    before = await client.get_task(first)
    assert await settle(client, conn, await claim(client, conn, "sleep"), "release") is State.QUEUED
    after = await client.get_task(first)
    assert (after.attempt, after.started_at, after.reason) == (0, None, None)
    assert after.run_at == before.run_at
    assert [(await claim(client, conn, "sleep")).id for _ in range(2)] == [first, second]


@pytest.mark.postgres
async def test_a_rolled_back_claim_leaves_no_trace(client, conn, dsn):
    await publish(client, conn, sleep_task)
    task_id = await client.enqueue(sleep_task, In())
    async with await psycopg.AsyncConnection.connect(dsn) as other, other.transaction():
        row = await claim(client, other, "sleep")
        assert row is not None
        raise psycopg.Rollback
    fresh = await client.get_task(task_id)
    assert fresh.state is State.QUEUED
    assert fresh.attempt == 0


@pytest.mark.postgres
async def test_a_task_locked_by_another_claim_is_skipped_not_waited_for(client, conn, dsn):
    await publish(client, conn, sleep_task)
    first = await client.enqueue(sleep_task, In(n=1))
    second = await client.enqueue(sleep_task, In(n=2))
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute("SELECT id FROM fronta.tasks WHERE id = %s FOR UPDATE", (first,))
        row = await asyncio.wait_for(claim(client, conn, "sleep"), 2)
        assert row.id == second


async def test_twenty_workers_hundred_jobs_all_succeed_exactly_once_without_overlap(
    client, conn, dsn
):
    workers.INTERVALS.clear()
    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 3})
    fleet = [Worker(Client(settings=settings), [sleep_task]) for _ in range(20)]
    await publish(client, conn, sleep_task)
    ids = [
        await client.store.enqueue(
            conn,
            NewTask("sleep", f'{{"n": {i}, "sleep_s": 0.05}}'),
        )
        for i in range(100)
    ]
    async with running_all(fleet):
        await wait_until(lambda: _all_in(conn, ids, State.SUCCEEDED), timeout=60)
    cur = await conn.execute(
        "SELECT count(*) FILTER (WHERE attempt = 1 AND reason IS NULL) FROM fronta.tasks"
    )
    assert (await cur.fetchone())[0] == 100
    seen = [i.task_id for i in workers.INTERVALS]
    assert sorted(seen) == sorted(ids)  # every job ran in exactly one handler, exactly once
    for row_id in ids:
        row = await client.get_task(row_id)
        assert row.result["n"] == row.input["n"]


async def _all_in(conn, ids, state):
    cur = await conn.execute(
        "SELECT count(*) FROM fronta.tasks WHERE id = ANY(%s) AND state = %s", (ids, state.value)
    )
    return (await cur.fetchone())[0] == len(ids)


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None):
    return (
        await client.store.claim(
            conn, types=types or ["sleep"], worker="batch", lease_s=30, count=count
        )
    ).tasks


async def batch_seed(client, conn, definition=sleep_task, count=16):
    await client.store.publish_types(conn, [definition.spec])
    return [
        await client.store.enqueue(conn, NewTask(definition.name, "{}", retries=1))
        for _ in range(count)
    ]


async def batch_all_done(conn, ids):
    rows = await (
        await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE id=ANY(%s) AND state='succeeded'", (ids,)
        )
    ).fetchone()
    return rows[0] == len(ids)


@pytest.mark.postgres
@pytest.mark.parametrize("priorities", [[3, 2, 1, 0], [0, 0, 0, 0]])
async def test_multiple_types_merge_global_order_and_skip_locked_heads(
    client, conn, dsn, priorities
):
    await client.set_limit("service", running=2)
    for definition in (sleep_task, limited_task):
        await client.store.publish_types(conn, [definition.spec])
    due = datetime.now(UTC) - timedelta(seconds=1)
    ids = [
        await client.store.enqueue(conn, NewTask(ty, "{}", priority=priority, run_at=due))
        for ty, priority in zip(["sleep", "limited", "sleep", "limited"], priorities, strict=True)
    ]
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute("SELECT id FROM fronta.tasks WHERE id = %s FOR UPDATE", (ids[0],))
        first = await batch_claims(client, conn, types=["limited", "sleep"])
        assert [r.id for r in first] == ids[1:]
    assert [r.id for r in await batch_claims(client, conn, types=["limited", "sleep"])] == [ids[0]]


@pytest.mark.postgres
async def test_claim_byte_budget_admits_at_least_one_and_bounds_large_batches(client, conn):

    await client.store.publish_types(conn, [sleep_task.spec])
    # Disable TOAST compression to measure the actual stored byte budget deterministically.
    await conn.execute("ALTER TABLE fronta.tasks ALTER COLUMN input SET STORAGE EXTERNAL")
    try:
        payload = codec.encode({"n": 1, "data": secrets.token_hex(100 * 1024)})
        for _ in range(32):
            await client.store.enqueue(conn, NewTask("sleep", payload))
        rows = (
            await client.store.claim(conn, types=["sleep"], worker="bytes", lease_s=30, count=256)
        ).tasks
        assert len(rows) == 2
        total = (
            await (
                await conn.execute(
                    "SELECT sum(pg_column_size(input)) FROM fronta.tasks WHERE id=ANY(%s)",
                    ([r.id for r in rows],),
                )
            ).fetchone()
        )[0]
        assert total <= 512 * 1024
        await conn.execute("TRUNCATE fronta.tasks")
        task_id = await client.store.enqueue(
            conn,
            NewTask("sleep", codec.encode({"data": "x" * (9 * 1024 * 1024)})),
        )
        rows = (
            await client.store.claim(conn, types=["sleep"], worker="bytes", lease_s=30, count=256)
        ).tasks
        assert [r.id for r in rows] == [task_id]
    finally:
        await conn.execute("ALTER TABLE fronta.tasks ALTER COLUMN input SET STORAGE EXTENDED")


@pytest.mark.postgres
async def test_batch_claim_refills_past_a_fully_locked_head_in_priority_order(client, conn, dsn):
    await batch_seed(client, conn, count=600)
    await conn.execute("UPDATE fronta.tasks SET priority = id % 7")
    ordered = [
        row[0]
        for row in await (
            await conn.execute("SELECT id FROM fronta.tasks ORDER BY priority DESC, run_at, id")
        ).fetchall()
    ]
    # Busy candidates must still advance the search, even when the entire head is locked.
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute(
            "SELECT id FROM fronta.tasks WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
            (ordered[:256],),
        )
        first = await asyncio.wait_for(batch_claims(client, conn, count=256), 2)
        second = await asyncio.wait_for(batch_claims(client, conn, count=256), 2)
        assert [row.id for row in first] == ordered[256:512]
        assert [row.id for row in second] == ordered[512:]
        assert await batch_claims(client, conn, count=256) == []
    assert [row.id for row in await batch_claims(client, conn, count=256)] == ordered[:256]


@pytest.mark.postgres
@pytest.mark.parametrize("accepted", [["sleep"], ["sleep", "fail"]])
async def test_a_claim_never_locks_rows_of_a_type_it_does_not_accept(client, conn, dsn, accepted):
    """Locked rows are invisible to other claims: they would look like an empty queue there."""
    await client.set_limit("service", running=2)
    await publish(client, conn, sleep_task, fail_task, limited_task)
    for _ in range(5):
        await client.store.enqueue(conn, NewTask("limited", "{}", priority=10))
    for name in accepted:
        await client.store.enqueue(conn, NewTask(name, "{}"))
    args = {"lease_s": 30, "count": 10}
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        rows = (await client.store.claim(busy, types=accepted, worker="one", **args)).tasks
        assert sorted(r.type for r in rows) == sorted(accepted)
        # `busy` still holds its locks: its transaction is open.
        other = (await client.store.claim(conn, types=["limited"], worker="two", **args)).tasks
        assert len(other) == 2


@pytest.mark.postgres
async def test_workers_that_share_types_do_not_hide_rows_from_each_other(client, conn, dsn):
    """An idle foreign type must not make a claim lock more rows than it takes."""
    await publish(client, conn, sleep_task, fail_task, limited_task)  # `limited` has no task
    names = ["sleep", "fail", "sleep", "fail"]
    ids = [await client.store.enqueue(conn, NewTask(n, "{}")) for n in names]
    args = {"types": ["sleep", "fail"], "lease_s": 30, "count": 2}
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        for worker, connection in (("one", busy), ("two", conn)):
            rows = (await client.store.claim(connection, worker=worker, **args)).tasks
            assert [row.id for row in rows] == [ids.pop(0), ids.pop(0)]


@pytest.mark.postgres
async def test_a_claim_keeps_the_order_while_another_one_holds_the_best_task(client, conn, dsn):
    await publish(client, conn, sleep_task, fail_task)
    best = await client.enqueue(sleep_task, In(), priority=9)
    await client.enqueue(sleep_task, In(), priority=1)
    second = await client.enqueue(fail_task, In(), priority=5)
    args = {"types": ["sleep", "fail"], "worker": "w", "lease_s": 30, "count": 1}
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        assert [r.id for r in (await client.store.claim(busy, **args)).tasks] == [best]
        assert [r.id for r in (await client.store.claim(conn, **args)).tasks] == [second]


@pytest.mark.postgres
async def test_a_claim_finds_tasks_behind_many_that_others_hold(client, conn, dsn):
    await publish(client, conn, sleep_task)
    ids = [await client.enqueue(sleep_task, In()) for _ in range(60)]
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        await busy.execute("SELECT 1 FROM fronta.tasks WHERE id = ANY(%s) FOR UPDATE", (ids[:55],))
        claim = await client.store.claim(conn, ["sleep"], "w", 30, 2)
        assert [r.id for r in claim.tasks] == ids[55:57]


@pytest.mark.postgres
async def test_a_claim_reads_few_rows_also_behind_the_tasks_of_many_workers(client, conn, dsn):
    """It read all that others hold again for each 20 of them: 16 workers had 1/4 of the rate."""
    ids = await batch_seed(client, conn, count=3000)

    async def rows_read(expected):
        query = "SELECT idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relname = 'tasks'"
        async with conn.transaction(force_rollback=True):
            before = (await (await conn.execute(query)).fetchone())[0] or 0
            assert [row.id for row in await batch_claims(client, conn, count=4)] == expected
            return (await (await conn.execute(query)).fetchone())[0] - before

    assert await rows_read(ids[:4]) < 40
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        held = "SELECT 1 FROM fronta.tasks WHERE id = ANY(%s) FOR UPDATE"
        await busy.execute(held, (ids[:2000],))
        assert await rows_read(ids[2000:2004]) < 10_000
