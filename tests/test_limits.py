"""Concurrency limits: exact under 20 workers, per key, atomic, no starvation, live changes."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import replace
from typing import Any

import psycopg
import pytest
from psycopg import sql

from fronta import Client, Settings, State, Worker, task
from fronta.model import NewTask, Policy
from tests import workers
from tests.conftest import FAST, max_overlap, running_all, settle, wait_until
from tests.workers import In, Out, limited_task, sleep_task


async def all_done(conn, ids):
    cur = await conn.execute(
        "SELECT count(*) FROM fronta.tasks WHERE id = ANY(%s) AND state = 'succeeded'", (ids,)
    )
    return (await cur.fetchone())[0] == len(ids)


async def test_type_limit_holds_under_twenty_workers(client, conn, dsn):
    workers.INTERVALS.clear()
    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 3})
    fleet = [Worker(Client(settings=settings), [limited_task]) for _ in range(20)]
    await client.store.publish_types(conn, [limited_task.spec])
    ids = [
        await client.store.enqueue(
            conn,
            NewTask("limited", f'{{"n": {i}, "sleep_s": 0.1}}', limited_task.policy),
            notify=False,
        )
        for i in range(30)
    ]
    async with running_all(fleet):
        await wait_until(lambda: all_done(conn, ids), timeout=90)
    assert len(workers.INTERVALS) == 30
    assert max_overlap(workers.INTERVALS) <= 2
    assert max_overlap(workers.INTERVALS) == 2  # the limit is used, not just respected


async def test_per_key_limit_holds_and_other_keys_run_concurrently(client, conn, dsn):
    workers.INTERVALS.clear()

    @task("keyed", input=In, output=Out, attempt_timeout=30, max_concurrency_per_key=1)
    async def keyed(ctx: Any, inp: In) -> Out:
        return await workers._timed_sleep(ctx, inp)

    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 4})
    fleet = [Worker(Client(settings=settings), [keyed]) for _ in range(5)]
    await client.store.publish_types(conn, [keyed.spec])
    ids = []
    for i in range(12):
        key = f"k{i % 3}"
        ids.append(
            await client.store.enqueue(
                conn,
                NewTask(
                    "keyed",
                    f'{{"n": {i}, "sleep_s": 0.2, "key": "{key}"}}',
                    keyed.policy,
                    concurrency_key=key,
                ),
                notify=False,
            )
        )
    async with running_all(fleet):
        await wait_until(lambda: all_done(conn, ids), timeout=90)
    for key in ("k0", "k1", "k2"):
        assert max_overlap(workers.INTERVALS, key) == 1
    assert max_overlap(workers.INTERVALS) >= 2  # different keys did overlap


async def test_both_limits_are_acquired_atomically(client, conn, dsn):
    workers.INTERVALS.clear()
    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 5})
    fleet = [Worker(Client(settings=settings), [limited_task]) for _ in range(4)]
    await client.store.publish_types(conn, [limited_task.spec])
    ids = []
    for i in range(12):
        key = f"k{i % 4}"
        ids.append(
            await client.store.enqueue(
                conn,
                NewTask(
                    "limited",
                    f'{{"n": {i}, "sleep_s": 0.15, "key": "{key}"}}',
                    limited_task.policy,
                    concurrency_key=key,
                ),
                notify=False,
            )
        )
    async with running_all(fleet):
        await wait_until(lambda: all_done(conn, ids), timeout=90)
    assert max_overlap(workers.INTERVALS) <= 2
    for key in ("k0", "k1", "k2", "k3"):
        assert max_overlap(workers.INTERVALS, key) <= 1


async def test_a_saturated_type_does_not_starve_other_types_or_lower_priorities(
    client, conn, run_worker
):
    await client.store.publish_types(conn, [limited_task.spec])
    await client.store.publish_types(conn, [sleep_task.spec])
    blockers = [
        await client.store.enqueue(
            conn,
            NewTask("limited", '{"sleep_s": 4}', limited_task.policy, priority=10),
            notify=False,
        )
        for _ in range(6)
    ]
    quick = [
        await client.store.enqueue(
            conn, NewTask("sleep", '{"sleep_s": 0}', sleep_task.policy, priority=0), notify=False
        )
        for _ in range(3)
    ]
    async with run_worker(Worker(client, [limited_task, sleep_task])):
        await wait_until(
            lambda: all_done(conn, quick), timeout=3
        )  # long before the blockers finish
        cur = await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE type = 'limited' AND state = 'succeeded'"
        )
        assert (await cur.fetchone())[0] == 0
        await wait_until(lambda: all_done(conn, blockers), timeout=60)


async def test_limits_are_the_published_value_not_the_workers_own(client, conn, dsn, run_worker):
    """Two workers declare different limits; the last publisher's value binds both."""
    workers.INTERVALS.clear()

    @task("shared", input=In, output=Out, attempt_timeout=30, max_concurrency=3)
    async def generous(ctx: Any, inp: In) -> Out:
        return await workers._timed_sleep(ctx, inp)

    @task("shared", input=In, output=Out, attempt_timeout=30, max_concurrency=1)
    async def strict(ctx: Any, inp: In) -> Out:
        return await workers._timed_sleep(ctx, inp)

    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2})
    ids = []
    async with (
        run_worker(Worker(Client(settings=settings), [generous])),
        run_worker(Worker(Client(settings=settings), [strict])),
    ):
        for i in range(6):
            ids.append(
                await client.store.enqueue(
                    conn,
                    NewTask("shared", f'{{"n": {i}, "sleep_s": 0.15}}', strict.policy),
                    notify=False,
                )
            )
        await wait_until(lambda: all_done(conn, ids), timeout=60)
    assert max_overlap(workers.INTERVALS) == 1


async def test_shrinking_a_limit_admits_nothing_until_running_drops_below_it(client, conn):
    await client.store.publish_types(conn, [_spec(limited_task, max_concurrency=3)])
    for _ in range(5):
        await client.store.enqueue(conn, NewTask("limited", "{}", Policy()), notify=False)
    running = [await _claim(client, conn) for _ in range(3)]
    assert all(running)
    assert await _claim(client, conn) is None
    await client.store.publish_types(conn, [_spec(limited_task, max_concurrency=1)])
    assert await _claim(client, conn) is None
    assert await settle(client, conn, running[0], "succeed", "1")
    assert await _claim(client, conn) is None  # 2 still running > 1
    assert await settle(client, conn, running[1], "succeed", "1")
    assert await _claim(client, conn) is None  # 1 running == 1
    assert await settle(client, conn, running[2], "succeed", "1")
    assert await _claim(client, conn) is not None
    assert await _claim(client, conn) is None


async def test_enabling_a_limit_counts_tasks_already_running(client, conn):
    await client.store.publish_types(conn, [_spec(limited_task, max_concurrency=None)])
    for _ in range(3):
        await client.store.enqueue(conn, NewTask("limited", "{}", Policy()), notify=False)
    assert await _claim(client, conn)
    assert await _claim(client, conn)
    await client.store.publish_types(conn, [_spec(limited_task, max_concurrency=2)])
    assert await _claim(client, conn) is None


async def test_reaping_a_holder_frees_its_share(client, conn):
    await client.store.publish_types(conn, [_spec(limited_task, max_concurrency=1)])
    for _ in range(2):
        await client.store.enqueue(
            conn, NewTask("limited", "{}", Policy(max_attempts=5)), notify=False
        )
    holder = await _claim(client, conn)
    assert await _claim(client, conn) is None
    await conn.execute(
        "UPDATE fronta.tasks SET lease_until = now() - interval '1 second' WHERE id = %s",
        (holder.id,),
    )
    assert await client.store.reap(conn)
    replacement = await _claim(client, conn)
    assert replacement is not None
    assert replacement.state is State.RUNNING


def _spec(definition, **overrides):
    spec = definition.spec
    policy = Policy(**{**_policy_dict(spec.policy), **overrides})
    return type(spec)(spec.name, spec.executor, spec.input_schema, spec.output_schema, policy)


def _policy_dict(policy):
    return {
        "max_attempts": policy.max_attempts,
        "attempt_timeout_s": policy.attempt_timeout_s,
        "backoff": policy.backoff,
        "max_concurrency": policy.max_concurrency,
        "max_concurrency_per_key": policy.max_concurrency_per_key,
    }


async def _claim(client, conn):
    return (
        await client.store.claim(conn, types=["limited"], worker="w", lease_s=30, count=1) or [None]
    )[0]


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None):
    return await client.store.claim(
        conn, types=types or ["sleep"], worker="batch", lease_s=30, count=count
    )


async def batch_seed(client, conn, definition=sleep_task, count=16):
    await client.store.publish_types(conn, [definition.spec])
    return [
        await client.store.enqueue(
            conn, NewTask(definition.name, "{}", Policy(max_attempts=2)), notify=False
        )
        for _ in range(count)
    ]


async def batch_all_done(conn, ids):
    rows = await (
        await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE id=ANY(%s) AND state='succeeded'", (ids,)
        )
    ).fetchone()
    return rows[0] == len(ids)


async def test_concurrent_batches_enforce_type_limit(client, conn, dsn):
    await batch_seed(client, conn, limited_task, 64)

    async def claim(wide):
        async with wide.store.short() as c:
            return await batch_claims(wide, c, types=["limited"])

    async with Client(settings=Settings(dsn=dsn, pool_size=16)) as wide:
        batches = await asyncio.gather(*(claim(wide) for _ in range(16)))
    assert sum(map(len, batches)) == 2
    assert len({r.id for b in batches for r in b}) == 2


async def test_batch_per_key_limits_include_its_uncommitted_reservations(client, conn):
    @task("sleep", input=In, max_concurrency_per_key=1)
    async def keyed(ctx, inp):
        del ctx
        return inp.n

    await client.store.publish_types(conn, [keyed.spec])
    for key in ["hot"] * 20 + ["cold"] * 3 + [None] * 4:
        await client.store.enqueue(
            conn, NewTask("sleep", "{}", Policy(), concurrency_key=key), notify=False
        )
    batch = await batch_claims(client, conn)
    assert Counter(r.concurrency_key for r in batch) == {"hot": 1, "cold": 1, None: 4}
    assert await batch_claims(client, conn) == []


async def test_busy_type_and_rejected_key_do_not_skip_another_types_candidates(client, conn, dsn):
    for name in ("a", "b"):

        @task(name, input=In, max_concurrency_per_key=1)
        async def keyed(ctx, inp):
            del ctx
            return inp.n

        await client.store.publish_types(conn, [keyed.spec])
    ids = [
        await client.store.enqueue(
            conn, NewTask(typ, "{}", Policy(), concurrency_key=key), notify=False
        )
        for typ, key in [("a", "hot"), ("a", "hot"), ("b", "hot"), ("b", "cold")]
    ]
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        assert [r.id for r in await batch_claims(client, holder, count=1, types=["a"])] == [ids[0]]
        assert [r.id for r in await batch_claims(client, conn, types=["a", "b"])] == ids[2:]
    assert await batch_claims(client, conn, types=["a", "b"]) == []


async def test_batched_fleet_limits_and_slot_caps(client, conn, dsn):
    workers.INTERVALS.clear()
    await client.store.publish_types(conn, [limited_task.spec])
    ids = [
        await client.store.enqueue(
            conn, NewTask("limited", '{"sleep_s":0.04}', limited_task.policy), notify=False
        )
        for _ in range(80)
    ]
    settings = Settings(dsn=dsn, **FAST)
    fleet = [Worker(Client(settings=settings), [limited_task]) for _ in range(8)]
    async with running_all(fleet):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=30)
    assert len(workers.INTERVALS) == 80
    assert max_overlap(workers.INTERVALS) == 2


async def test_publication_waits_for_unlimited_admissions_then_recounts(client, conn, dsn):
    await batch_seed(client, conn, count=5)
    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admission,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as publisher,
    ):
        async with admission.transaction():
            assert len(await batch_claims(client, admission, count=2)) == 2
            limited = replace(sleep_task.spec, policy=Policy(max_concurrency=1))
            publishing = asyncio.create_task(client.store.publish_types(publisher, [limited]))
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(publishing), 0.05)
        await asyncio.wait_for(publishing, 5)
    assert (
        await batch_claims(client, conn) == []
    )  # the newly enabled limit includes both earlier admissions


async def test_raw_policy_update_waits_for_unlimited_admission(client, conn, dsn):
    await batch_seed(client, conn, count=5)
    async with (
        await psycopg.AsyncConnection.connect(dsn) as admission,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as publisher,
    ):
        assert len(await batch_claims(client, admission, count=2)) == 2
        update = asyncio.create_task(
            publisher.execute("UPDATE fronta.task_types SET max_concurrency=1 WHERE name='sleep'")
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(update), 0.05)
        await admission.commit()
        await asyncio.wait_for(update, 2)
    assert await batch_claims(client, conn) == []


async def test_the_client_pins_read_committed_over_a_repeatable_read_database(client, conn, dsn):

    await batch_seed(client, conn, limited_task, 64)
    name = (await (await conn.execute("SELECT current_database()")).fetchone())[0]
    statement = sql.SQL("ALTER DATABASE {} SET default_transaction_isolation = {}")
    await conn.execute(statement.format(sql.Identifier(name), sql.Literal("repeatable read")))

    async def claim(wide):
        async with wide.store.short() as c:
            level = await (await c.execute("SHOW transaction_isolation")).fetchone()
            assert level[0] == "read committed"
            return await batch_claims(wide, c, types=["limited"])

    try:
        async with Client(settings=Settings(dsn=dsn, pool_size=20)) as wide:
            batches = await asyncio.gather(*(claim(wide) for _ in range(20)))
        assert sum(map(len, batches)) == 2
    finally:
        await conn.execute(statement.format(sql.Identifier(name), sql.Literal("read committed")))


async def test_twenty_multi_type_workers_hold_type_and_key_limits(client, conn, settings):
    observed = []
    active = Counter()
    definitions = []
    for name in ("batch_a", "batch_b", "batch_c"):

        @task(name, input=In, max_concurrency=3, max_concurrency_per_key=1)
        async def handler(ctx, inp):
            typ = ctx._attempt.row.type
            active[typ] += 1
            active[typ, inp.key] += 1
            assert active[typ] <= 3
            assert active[typ, inp.key] <= 1
            try:
                await asyncio.sleep(0.015)
                observed.append(ctx.task_id)
            finally:
                active[typ] -= 1
                active[typ, inp.key] -= 1

        definitions.append(handler)
        await client.store.publish_types(conn, [handler.spec])
    ids = [
        await client.store.enqueue(
            conn,
            NewTask(
                definitions[i % 3].name,
                f'{{"key":"k{i % 5}"}}',
                Policy(),
                concurrency_key=f"k{i % 5}",
            ),
            notify=False,
        )
        for i in range(150)
    ]
    fleet = [
        Worker(
            Client(settings=settings.model_copy(update={"concurrency": 16, "pool_size": 2})),
            definitions,
        )
        for _ in range(20)
    ]
    async with running_all(fleet):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=30)
    assert sorted(observed) == ids
    assert not any(active.values())
    assert (
        await (
            await conn.execute("SELECT max(attempt), max(failures) FROM fronta.tasks")
        ).fetchone()
    ) == (1, 0)
