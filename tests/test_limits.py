"""Limits of running tasks: exact under 20 workers, per key, no starvation, live changes."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from psycopg import sql

from fronta import Client, InvalidInput, Settings, State, Waiting, Worker, task
from fronta.model import Claim, NewTask
from tests import workers
from tests.conftest import (
    CLAIM_TOKEN,
    FAST,
    completion,
    max_overlap,
    running,
    running_all,
    settle,
    wait_until,
)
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
    await client.set_limit("service", running=2, running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    ids = [
        await client.store.enqueue(
            conn,
            NewTask("limited", f'{{"n": {i}, "sleep_s": 0.1}}'),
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

    @task("keyed", input=In, output=Out, limit="service")
    async def keyed(ctx: Any, inp: In) -> Out:
        return await workers._timed_sleep(ctx, inp)

    settings = Settings(dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 4})
    fleet = [Worker(Client(settings=settings), [keyed]) for _ in range(5)]
    await client.set_limit("service", running_per_key=1)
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
                    limit_key=key,
                ),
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
    await client.set_limit("service", running=2, running_per_key=1)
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
                    limit_key=key,
                ),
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
    await client.set_limit("service", running=2, running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    await client.store.publish_types(conn, [sleep_task.spec])
    blockers = [
        await client.store.enqueue(
            conn,
            NewTask("limited", '{"sleep_s": 4}', priority=10),
        )
        for _ in range(6)
    ]
    quick = [
        await client.store.enqueue(conn, NewTask("sleep", '{"sleep_s": 0}', priority=0))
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


async def test_the_limit_of_a_type_is_the_published_one_not_the_workers_own(
    client, conn, dsn, run_worker
):
    """Two workers name different limits; the limit of the last publisher binds both."""
    workers.INTERVALS.clear()

    await client.set_limit("three", running=3)
    await client.set_limit("one", running=1)

    @task("shared", input=In, output=Out, limit="three")
    async def generous(ctx: Any, inp: In) -> Out:
        return await workers._timed_sleep(ctx, inp)

    @task("shared", input=In, output=Out, limit="one")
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
                    NewTask("shared", f'{{"n": {i}, "sleep_s": 0.15}}'),
                )
            )
        await wait_until(lambda: all_done(conn, ids), timeout=60)
    assert max_overlap(workers.INTERVALS) == 1


async def test_shrinking_a_limit_admits_nothing_until_running_drops_below_it(client, conn):
    await client.set_limit("service", running=3)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(5):
        await client.store.enqueue(conn, NewTask("limited", "{}"))
    running = [await _claim(client, conn) for _ in range(3)]
    assert all(running)
    assert await _claim(client, conn) is None
    await client.set_limit("service", running=1)
    assert await _claim(client, conn) is None
    assert await settle(client, conn, running[0], "succeed", "1")
    assert await _claim(client, conn) is None  # 2 still running > 1
    assert await settle(client, conn, running[1], "succeed", "1")
    assert await _claim(client, conn) is None  # 1 running == 1
    assert await settle(client, conn, running[2], "succeed", "1")
    assert await _claim(client, conn) is not None
    assert await _claim(client, conn) is None


async def test_enabling_a_limit_counts_tasks_already_running(client, conn):
    await client.store.publish_types(conn, [replace(limited_task.spec, limit_name=None)])
    for _ in range(3):
        await client.store.enqueue(conn, NewTask("limited", "{}"))
    assert await _claim(client, conn)
    assert await _claim(client, conn)
    await client.set_limit("service", running=2)
    await client.store.publish_types(conn, [limited_task.spec])
    assert await _claim(client, conn) is None


async def test_reaping_a_holder_frees_its_share(client, conn):
    await client.set_limit("service", running=1)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(2):
        await client.store.enqueue(conn, NewTask("limited", "{}", retries=4))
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


async def _claim(client, conn):
    return (
        (
            await client.store.claim(
                conn, types=["limited"], worker="w", lease_s=30, count=1, token=CLAIM_TOKEN
            )
        ).tasks
        or [None]
    )[0]


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None, token=None):
    return (
        await client.store.claim(
            conn, types=types or ["sleep"], worker="batch", lease_s=30, count=count, token=token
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


async def test_concurrent_batches_enforce_type_limit(client, conn, dsn):
    await client.set_limit("service", running=2)
    await batch_seed(client, conn, limited_task, 64)

    async def claim(wide):
        async with wide.store.short() as c:
            return await batch_claims(wide, c, types=["limited"])

    async with Client(settings=Settings(dsn=dsn, pool_size=16)) as wide:
        batches = await asyncio.gather(*(claim(wide) for _ in range(16)))
    assert sum(map(len, batches)) == 2
    assert len({r.id for b in batches for r in b}) == 2


async def test_batch_per_key_limits_include_its_uncommitted_reservations(client, conn):
    await client.set_limit("service", running_per_key=1)

    @task("sleep", input=In, limit="service")
    async def keyed(ctx, inp):
        del ctx
        return inp.n

    await client.store.publish_types(conn, [keyed.spec])
    for key in ["hot"] * 20 + ["cold"] * 3 + [None] * 4:
        await client.store.enqueue(conn, NewTask("sleep", "{}", limit_key=key))
    batch = await batch_claims(client, conn)
    assert Counter(r.limit_key for r in batch) == {"hot": 1, "cold": 1, None: 4}
    assert await batch_claims(client, conn) == []


@pytest.mark.postgres
async def test_busy_type_and_rejected_key_do_not_skip_another_types_candidates(client, conn, dsn):
    for name in ("a", "b"):
        await client.set_limit(name, running_per_key=1)

        @task(name, input=In, limit=name)
        async def keyed(ctx, inp):
            del ctx
            return inp.n

        await client.store.publish_types(conn, [keyed.spec])
    ids = [
        await client.store.enqueue(conn, NewTask(typ, "{}", limit_key=key))
        for typ, key in [("a", "hot"), ("a", "hot"), ("b", "hot"), ("b", "cold")]
    ]
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        assert [r.id for r in await batch_claims(client, holder, count=1, types=["a"])] == [ids[0]]
        assert [r.id for r in await batch_claims(client, conn, types=["a", "b"])] == ids[2:]
    assert await batch_claims(client, conn, types=["a", "b"]) == []


async def test_batched_fleet_limits_and_slot_caps(client, conn, dsn):
    workers.INTERVALS.clear()
    await client.set_limit("service", running=2, running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    ids = [
        await client.store.enqueue(conn, NewTask("limited", '{"sleep_s":0.04}')) for _ in range(80)
    ]
    settings = Settings(dsn=dsn, **FAST)
    fleet = [Worker(Client(settings=settings), [limited_task]) for _ in range(8)]
    async with running_all(fleet):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=30)
    assert len(workers.INTERVALS) == 80
    assert max_overlap(workers.INTERVALS) == 2


@pytest.mark.postgres
async def test_publication_waits_for_unlimited_admissions_then_recounts(client, conn, dsn):
    await client.set_limit("one", running=1)
    await batch_seed(client, conn, count=5)
    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admission,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as publisher,
    ):
        async with admission.transaction():
            assert len(await batch_claims(client, admission, count=2)) == 2
            limited = replace(sleep_task.spec, limit_name="one")
            publishing = asyncio.create_task(client.store.publish_types(publisher, [limited]))
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(publishing), 0.05)
        await asyncio.wait_for(publishing, 5)
    assert (
        await batch_claims(client, conn) == []
    )  # the newly enabled limit includes both earlier admissions


@pytest.mark.postgres
async def test_set_limit_waits_for_admissions_of_a_limit_without_numbers(client, conn, dsn):
    await client.set_limit("service")
    await batch_seed(client, conn, limited_task, 5)
    async with await psycopg.AsyncConnection.connect(dsn) as admission:
        assert len(await batch_claims(client, admission, count=2, types=["limited"])) == 2
        change = asyncio.create_task(client.set_limit("service", running=1))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(change), 0.05)
        await admission.commit()
        await asyncio.wait_for(change, 2)
    assert await batch_claims(client, conn, types=["limited"]) == []


@pytest.mark.postgres
async def test_the_client_pins_read_committed_over_a_repeatable_read_database(client, conn, dsn):

    await client.set_limit("service", running=2)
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
        await client.set_limit(name, running=3, running_per_key=1)

        @task(name, input=In, limit=name)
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
                limit_key=f"k{i % 5}",
            ),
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
            await conn.execute("SELECT max(attempt), count(reason) FROM fronta.tasks")
        ).fetchone()
    ) == (1, 0)


# Rates, limits shared by types, and the reasons to wait


async def _waiting(client, task_id):
    return (await client.get_task(task_id)).waiting


async def test_a_rate_holds_over_several_workers_and_is_used(client, conn, settings):
    @task("call", input=In, limit="service")
    async def call(ctx, inp):
        del ctx, inp

    await client.set_limit("service", rate=40, burst=4)
    await client.store.publish_types(conn, [call.spec])
    ids = [await client.store.enqueue(conn, NewTask("call", "{}")) for _ in range(80)]
    fleet = [Worker(Client(settings=settings), [call]) for _ in range(4)]
    async with running_all(fleet):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=15)
    # The limit counts the claims. A handler starts a little later, and not always equally late.
    cur = await conn.execute("SELECT extract(epoch FROM started_at) FROM fronta.tasks")
    starts = sorted(float(started_at) for (started_at,) in await cur.fetchall())
    for first, start in enumerate(starts):
        for n, later in enumerate(starts[first:], 1):
            # 50 ms: `started_at` is the begin of the claim, and the claim counts a little later.
            assert n <= 4 + 40 * (later - start + 0.05), (first, n, later - start)
    assert starts[-1] - starts[0] < 4  # 76 tasks after the burst need 1.9 s


async def test_tasks_wait_until_somebody_sets_their_limit(client, run_worker, caplog):
    with caplog.at_level(logging.WARNING, logger="fronta.worker"):
        async with run_worker(Worker(client, [limited_task, sleep_task])):
            task_id = await client.enqueue(limited_task, In())
            other = await client.enqueue(sleep_task, In())
            await wait_until(lambda: _succeeded(client, other))
            row = await client.get_task(task_id)
            assert (row.state, row.waiting) == (State.QUEUED, Waiting.LIMIT_NOT_SET)
            types = {t.type: t for t in (await client.stats()).types}
            assert (types["limited"].limit, types["limited"].waiting) == ("service", row.waiting)
            assert (types["sleep"].limit, types["sleep"].waiting) == (None, None)
            await client.set_limit("service", running=1)
            await wait_until(lambda: _succeeded(client, task_id), timeout=3)
    warnings = [r.message for r in caplog.records if "nobody has set" in r.message]
    assert len(warnings) == 1
    assert "'limited'" in warnings[0]
    assert "'service'" in warnings[0]


async def _succeeded(client, task_id):
    return (await client.get_task(task_id)).state is State.SUCCEEDED


async def test_a_task_says_why_it_waits(client, conn):
    later = datetime.now(UTC) + timedelta(hours=1)
    scheduled = await client.enqueue(limited_task, In(), run_at=later, limit_key="a")
    assert await _waiting(client, scheduled) is Waiting.SCHEDULED
    await client.store.publish_types(conn, [limited_task.spec])
    first = await client.enqueue(limited_task, In(), limit_key="a")
    second = await client.enqueue(limited_task, In(), limit_key="a")
    third = await client.enqueue(limited_task, In(), limit_key="b")
    assert await _waiting(client, scheduled) is Waiting.SCHEDULED
    await client.set_limit("service", running_per_key=1)
    assert await _waiting(client, first) is None
    [running] = [await _claim(client, conn)]
    assert running.id == first
    assert await _waiting(client, first) is None
    assert await _waiting(client, second) is Waiting.KEY_LIMIT
    assert await _waiting(client, third) is None
    await client.set_limit("service", running=1)
    assert await _waiting(client, third) is Waiting.PARALLEL_LIMIT
    await client.set_limit("service", rate=1, per=timedelta(hours=1))
    assert await _waiting(client, third) is None
    assert (await _claim(client, conn)).id == second
    assert await _waiting(client, third) is Waiting.RATE_LIMIT
    await client.pause(task="limited")
    assert await _waiting(client, third) is Waiting.PAUSED


async def test_types_share_the_numbers_of_one_limit(client, conn):
    definitions = [task(name, input=In, limit="service")(_nothing) for name in ("one", "two")]
    await client.set_limit("service", running=3, running_per_key=2)
    await client.store.publish_types(conn, [d.spec for d in definitions])
    for definition in definitions:
        for key in ("k", "k", "other", None):
            await client.store.enqueue(conn, NewTask(definition.name, "{}", limit_key=key))
    rows = await batch_claims(client, conn, types=["one", "two"])
    assert len(rows) == 3
    assert Counter(r.limit_key for r in rows)["k"] <= 2
    await client.set_limit("service", running_per_key=2)
    rows += await batch_claims(client, conn, types=["one", "two"])
    assert Counter(r.limit_key for r in rows) == {"k": 2, "other": 2, None: 2}


async def _nothing(ctx, inp):
    del ctx, inp


async def test_limit_and_key_stay_two_values(client, conn):
    """("a", "b:c") and ("a:b", "c") are not the same key."""
    definitions = [task(f"of {name}", input=In, limit=name)(_nothing) for name in ("a", "a:b")]
    for definition, key in zip(definitions, ("b:c", "c"), strict=True):
        await client.set_limit(definition.limit, running_per_key=1)
        await client.store.publish_types(conn, [definition.spec])
        await client.store.enqueue(conn, NewTask(definition.name, "{}", limit_key=key))
    assert len(await batch_claims(client, conn, types=["of a", "of a:b"])) == 2


# Tasks of a full key leave the queue and come back


async def test_a_large_customer_does_not_delay_the_others(client, conn, run_worker, caplog):
    """Also: with completions only, the check of the reaper never has to return a task."""
    await client.set_limit("service", running_per_key=2)
    await client.store.publish_types(conn, [limited_task.spec])
    for key, n in (("large", 300), ("small", 3)):
        await conn.execute(
            "INSERT INTO fronta.tasks (type, state, input, limit_key, max_attempts)"
            """ SELECT 'limited', 'queued', '{"sleep_s": 0.02}', %s, 1"""
            " FROM generate_series(1, %s)",
            (key, n),
        )

    async def finished(key, n):
        cur = await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE limit_key = %s AND state = 'succeeded'", (key,)
        )
        return (await cur.fetchone())[0] >= n

    with caplog.at_level(logging.INFO, logger="fronta.worker"):
        async with run_worker(Worker(client, [limited_task])):
            await wait_until(lambda: finished("small", 3), timeout=2)
            assert not await finished("large", 250)
            await wait_until(lambda: finished("large", 300), timeout=30)
    assert not [r.message for r in caplog.records if "returned" in r.message]


async def _succeeded_and_parked(conn):
    cur = await conn.execute(
        "SELECT count(*) FILTER (WHERE state = 'succeeded'), count(*) FILTER (WHERE parked)"
        " FROM fronta.tasks"
    )
    return await cur.fetchone()


async def _seed_key(client, conn, n=6):
    """One task of the key runs, the others are out of the queue."""
    await client.set_limit("service", running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(n):
        await client.store.enqueue(conn, NewTask("limited", "{}", limit_key="k", retries=2))
    [running] = await batch_claims(client, conn, types=["limited"], token=CLAIM_TOKEN)
    assert await batch_claims(client, conn, types=["limited"]) == []
    assert await _succeeded_and_parked(conn) == (0, n - 1)
    return running


@pytest.mark.postgres
async def test_a_completion_returns_tasks_that_a_claim_is_just_taking_out(client, conn, dsn):
    """The claim has counted the running task, so the task must not end before the claim commits."""
    running = await _seed_key(client, conn, n=1)
    waiting = await client.enqueue(limited_task, In(), limit_key="k")
    async with await psycopg.AsyncConnection.connect(dsn) as claiming:
        assert await batch_claims(client, claiming, types=["limited"]) == []
        ending = asyncio.create_task(settle(client, conn, running, "succeed"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(ending), 0.1)
        await claiming.commit()
        assert await asyncio.wait_for(ending, 5) is State.SUCCEEDED
    assert [r.id for r in await batch_claims(client, conn, types=["limited"])] == [waiting]


@pytest.mark.postgres
async def test_a_claim_takes_nothing_out_while_a_task_of_the_key_ends(client, conn, dsn):
    running = await _seed_key(client, conn, n=1)
    waiting = await client.enqueue(limited_task, In(), limit_key="k")
    async with await psycopg.AsyncConnection.connect(dsn) as ending:
        assert await settle(client, ending, running, "succeed") is State.SUCCEEDED
        claim = await client.store.claim(conn, types=["limited"], worker="w", lease_s=30, count=16)
        assert claim == Claim([], again=True)  # look again in a moment
        await ending.commit()
    assert [r.id for r in await batch_claims(client, conn, types=["limited"])] == [waiting]


@pytest.mark.postgres
async def test_two_completions_at_the_same_moment_return_two_tasks(client, conn, dsn):
    """Neither sees the other one. A new task is in the queue, so each thinks that it is enough."""
    await client.set_limit("service", running_per_key=2)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(2):
        await client.enqueue(limited_task, In(), limit_key="k")
    running = await batch_claims(client, conn, types=["limited"], token=CLAIM_TOKEN)
    waiting = await client.enqueue(limited_task, In(), limit_key="k")
    assert await batch_claims(client, conn, types=["limited"]) == []  # parks it
    new = await client.enqueue(limited_task, In(), limit_key="k", priority=1)
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        assert await settle(client, other, running[0], "succeed") is State.SUCCEEDED
        assert await settle(client, conn, running[1], "succeed") is State.SUCCEEDED
        await other.commit()
    assert [r.id for r in await batch_claims(client, conn, types=["limited"])] == [new, waiting]
    assert await client._return_parked() == 0


@pytest.mark.postgres
async def test_a_completion_during_the_check_returns_its_task(client, conn, dsn):
    """The check finds nothing to return, so it must not hold the task that the completion needs."""
    await client.set_limit("service", running_per_key=2)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(2):
        await client.enqueue(limited_task, In(), limit_key="k")
    running = await batch_claims(client, conn, types=["limited"], token=CLAIM_TOKEN)
    waiting = [await client.enqueue(limited_task, In(), limit_key="k") for _ in range(2)]
    assert await batch_claims(client, conn, types=["limited"]) == []  # parks them
    assert await settle(client, conn, running[0], "succeed") is State.SUCCEEDED
    async with await psycopg.AsyncConnection.connect(dsn) as checking:
        [key] = await client.store.check_limits(checking)
        assert await client.store.unpark(checking, [key]) == ({}, [])
        assert await settle(client, conn, running[1], "succeed") is State.SUCCEEDED
        await checking.commit()
    assert [r.id for r in await batch_claims(client, conn, types=["limited"])] == waiting


class _Abort(Exception):
    pass


async def _three_of_one_key(client, conn):
    await client.set_limit("service", running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    async with client.run(_Nothing(), "a") as run:
        ids = await run.enqueue_many(limited_task, [In(n=n) for n in range(3)], limit_key="k")
    claim = await batch_claims(client, conn, types=["limited"], token=CLAIM_TOKEN)  # parks the rest
    assert [row.id for row in claim] == ids[:1]
    return claim[0], ids


async def _held_during(client, task_id, action):
    """`action` runs while an open transaction has cancelled the task; then it rolls back."""
    async with client.run(_Nothing(), "a") as run:
        await run.cancel_task(task_id)
        await action()
        raise _Abort


@pytest.mark.postgres
async def test_a_new_limit_returns_nothing_after_a_task_that_a_transaction_holds(client, conn):
    """Else they start before it after a rollback. The next check returns all in order."""
    _, ids = await _three_of_one_key(client, conn)
    with pytest.raises(_Abort):
        await _held_during(client, ids[1], lambda: client.set_limit("service", running_per_key=3))
    assert await batch_claims(client, conn, types=["limited"]) == []
    assert await client._return_parked() == 2
    assert [row.id for row in await batch_claims(client, conn, types=["limited"])] == ids[1:]


@pytest.mark.postgres
async def test_a_completion_returns_nothing_after_a_task_that_a_transaction_holds(client, conn):
    first, ids = await _three_of_one_key(client, conn)
    ended = []

    async def end_first():
        ended.extend(await client.store.complete(conn, [completion(first, "succeed")]))

    with pytest.raises(_Abort):
        await _held_during(client, ids[1], end_first)
    assert [task.held for task in ended] == ["k"]
    assert await batch_claims(client, conn, types=["limited"]) == []
    async with client.store.short() as tx:
        assert await client.store.unpark(tx, [("limited", "k")]) == ({"service": 1}, [])
    assert [row.id for row in await batch_claims(client, conn, types=["limited"])] == ids[1:2]


@pytest.mark.postgres
async def test_a_worker_returns_a_held_task_soon_after_the_transaction(dsn, conn):
    """Without the check of the reaper, which comes a minute later here."""
    settings = Settings(dsn=dsn, **{**FAST, "reaper_interval_s": 60})
    async with Client(settings=settings) as client:
        await client.set_limit("service", running_per_key=1)
        await client.store.publish_types(conn, [limited_task.spec])
        first, second, third = await client.enqueue_many(
            limited_task, [In(sleep_s=0.5), In(), In()], limit_key="k"
        )

        async def started(task_id):
            return (await client.get_task(task_id)).started_at is not None

        async def first_ended():
            return (await client.get_task(first)).finished_at is not None

        async with running(Worker(client, [limited_task])):
            await wait_until(lambda: started(first))
            async with conn.transaction():
                await conn.execute("SELECT FROM fronta.tasks WHERE id = %s FOR UPDATE", (second,))
                await wait_until(first_ended)
                await asyncio.sleep(0.2)
            ended_at = time.monotonic()
            await wait_until(lambda: started(third), timeout=5)
        assert time.monotonic() - ended_at < 3
        rows = [await client.get_task(i) for i in (first, second, third)]
        assert rows[0].finished_at < rows[1].started_at < rows[2].started_at


async def test_a_claim_with_many_full_keys_takes_nothing_before_a_better_task(client, conn):
    """At 100 keys it stops. It must not go on with the tasks behind them."""
    definitions = [task(name, input=In, limit=name)(_nothing) for name in ("x", "y")]
    await client.store.publish_types(conn, [d.spec for d in (*definitions, sleep_task)])
    for definition in definitions:
        await client.set_limit(definition.limit, running_per_key=1)
        for priority in (9, 8):
            for i in range(100):
                await client.store.enqueue(
                    conn,
                    NewTask(definition.name, "{}", limit_key=str(i), priority=priority),
                )
            if priority == 9:
                started = await batch_claims(client, conn, count=100, types=[definition.name])
                assert len(started) == 100
    best = await client.enqueue(definitions[0], In(), limit_key="free", priority=1)
    await client.enqueue(sleep_task, In())
    args = {"types": ["x", "y", "sleep"], "worker": "w", "lease_s": 30, "count": 1}
    assert await client.store.claim(conn, **args) == Claim([], again=True)
    cur = await conn.execute("SELECT count(*) FROM fronta.tasks WHERE parked")
    assert 1 <= (await cur.fetchone())[0] <= 100  # fewer if its time was over first
    claim = Claim([], again=True)
    while claim.again and not claim.tasks:
        claim = await client.store.claim(conn, **args)
    assert [r.id for r in claim.tasks] == [best]


@pytest.mark.postgres
async def test_a_claim_locks_no_more_limits_than_it_wants_tasks(client, conn, dsn):
    """Also if the best task of each limit cannot start, because its key is full."""
    names = ["x", "y", "z"]
    for name in names:
        definition = task(name, input=In, limit=name)(_nothing)
        await client.set_limit(name, running_per_key=1)
        await client.store.publish_types(conn, [definition.spec])
        for key in ("full", "full", "free"):
            await client.enqueue(definition, In(), limit_key=key)
        assert len(await batch_claims(client, conn, count=1, types=[name])) == 1
    args = {"types": names, "worker": "w", "lease_s": 30, "count": 1}
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        assert len((await client.store.claim(busy, **args)).tasks) == 1
        for _ in range(2):
            assert len((await client.store.claim(conn, **args)).tasks) == 1


@pytest.mark.postgres
async def test_a_claim_under_one_limit_does_not_delay_the_others(client, conn, dsn):
    definitions = [task(f"of {name}", input=In, limit=name)(_nothing) for name in ("x", "y")]
    ids = []
    for definition in definitions:
        await client.set_limit(definition.limit, running=10)
        await client.store.publish_types(conn, [definition.spec])
        ids += [await client.enqueue(definition, In()) for _ in range(2)]
    args = {"types": ["of x", "of y"], "worker": "w", "lease_s": 30}
    async with await psycopg.AsyncConnection.connect(dsn) as busy:
        # One task wanted, so one limit locked: the one with the best task.
        assert [r.id for r in (await client.store.claim(busy, count=1, **args)).tasks] == ids[:1]
        claim = await asyncio.wait_for(client.store.claim(conn, count=10, **args), 2)
        assert [r.id for r in claim.tasks] == ids[2:]
        assert claim.again
    assert [r.id for r in (await client.store.claim(conn, count=10, **args)).tasks] == ids[1:2]


@pytest.mark.parametrize(
    ("change", "started"),
    [
        ({"running_per_key": 3}, 2),
        ({"running": 4}, 3),
        ({}, 5),
    ],
)
async def test_a_higher_limit_returns_waiting_tasks_at_once(client, conn, change, started):
    await _seed_key(client, conn)
    await client.set_limit("service", **change)
    assert len(await batch_claims(client, conn, types=["limited"])) == started


async def test_tasks_of_a_full_key_follow_their_type_to_another_limit(
    client, conn, settings, run_worker
):
    running = await _seed_key(client, conn)
    await client.set_limit("other", running_per_key=2)

    @task("limited", input=In, limit="other")
    async def moved(ctx, inp):
        del inp
        done.append(ctx.task_id)

    done = []

    async def all_others():
        return len(done) == 5

    no_reaper = settings.model_copy(update={"reaper_interval_s": 3600.0})
    async with run_worker(Worker(Client(settings=no_reaper), [moved])):
        await wait_until(all_others, timeout=5)
        assert (await client.get_task(running.id)).state is State.RUNNING


async def test_the_reaper_finds_a_key_that_nobody_returned(client, conn, run_worker, caplog):
    """As after a change of the tables by hand: one check repairs it."""
    running = await _seed_key(client, conn)
    await conn.execute(
        "UPDATE fronta.tasks SET state = 'succeeded', token = NULL, lease_until = NULL,"
        " finished_at = now() WHERE id = %s",
        (running.id,),
    )
    assert await batch_claims(client, conn, types=["limited"]) == []

    async def all_succeeded():
        return await _succeeded_and_parked(conn) == (6, 0)

    with caplog.at_level(logging.INFO, logger="fronta.worker"):
        async with run_worker(Worker(client, [limited_task])):
            await wait_until(all_succeeded)
    assert [r.message for r in caplog.records if "returned" in r.message] == [
        "returned 1 parked task(s) that no completion returned"
    ]


async def test_an_attempt_that_never_started_gives_its_start_back(client, conn):
    await client.set_limit("service", rate=1, per=timedelta(hours=1))
    await client.store.publish_types(conn, [limited_task.spec])
    ids = [await client.enqueue(limited_task, In()) for _ in range(2)]
    row = await _claim(client, conn)
    assert await _claim(client, conn) is None
    assert await settle(client, conn, row, "release") is State.QUEUED
    row = await _claim(client, conn)
    assert row.id == ids[0]
    assert await settle(client, conn, row, "succeed") is State.SUCCEEDED
    assert await _claim(client, conn) is None  # this one did start


@pytest.mark.postgres
async def test_a_new_limit_returns_no_task_that_a_transaction_cancels(client, conn):
    """It waited for the second one with the lock of the first: a deadlock with their cancels."""
    await client.set_limit("service", running_per_key=1)
    await client.store.publish_types(conn, [limited_task.spec])
    async with client.run(_Nothing(), "a") as run:
        ids = [await run.enqueue(limited_task, In(), limit_key="k") for _ in range(4)]
    assert len(await batch_claims(client, conn, types=["limited"])) == 1  # it parks the others
    assert [(await client.get_task(i)).waiting for i in ids[1:]] == [Waiting.KEY_LIMIT] * 3
    async with client.run(_Nothing(), "a") as run:
        await run.cancel_task(ids[2])
        await asyncio.wait_for(client.set_limit("service", running_per_key=3), 2)
        await run.cancel_task(ids[1])
    states = [(await client.get_task(i)).state for i in ids]
    assert states == [State.RUNNING, State.CANCELLED, State.CANCELLED, State.QUEUED]
    await client.set_limit("service", running_per_key=3)
    assert [row.id for row in await batch_claims(client, conn, types=["limited"])] == [ids[3]]


class _Nothing:
    async def on_events(self, run, events):
        pass


async def _days_pass(conn, days):
    async with conn.transaction():
        for change in (
            "UPDATE fronta.limits SET empty_at = empty_at - %s, updated_at = updated_at - %s",
            "UPDATE fronta.tasks SET started_at = started_at - %s, lease_until = lease_until + %s",
            "UPDATE fronta.task_types SET limit_changed_at = limit_changed_at - %s",
        ):
            await conn.execute(change, [timedelta(days=days)] * change.count("%s"))


async def _unstarted(client, conn, *, burst):
    """One claimed task of a limit with one start per day, and many that wait."""
    await client.set_limit("service", rate=1, per=timedelta(days=1), burst=burst)
    await client.store.publish_types(conn, [limited_task.spec])
    for _ in range(20):
        await client.enqueue(limited_task, In())
    return await _claim(client, conn)


async def test_a_late_return_of_a_start_gives_no_second_one(client, conn):
    unstarted = await _unstarted(client, conn, burst=1)
    await _days_pass(conn, 1.1)
    assert len(await batch_claims(client, conn, types=["limited"])) == 1
    assert await settle(client, conn, unstarted, "release") is State.QUEUED
    assert await batch_claims(client, conn, types=["limited"]) == []


async def test_a_returned_start_is_worth_less_after_the_bucket_was_nearly_full(client, conn):
    """Without it, the full bucket would have lost the half day until the next claims."""
    unstarted = await _unstarted(client, conn, burst=5)
    await _days_pass(conn, 0.5)
    assert len(await batch_claims(client, conn, types=["limited"])) == 4
    assert await settle(client, conn, unstarted, "release") is State.QUEUED
    started = []
    for days in (0.001, 0.5, 0.5):
        await _days_pass(conn, days)
        started.append(len(await batch_claims(client, conn, types=["limited"])))
    assert started == [1, 0, 1]  # at most 5 + rate * t from the first four on


async def test_a_start_from_before_set_limit_does_not_come_back(client, conn):
    unstarted = await _unstarted(client, conn, burst=1)
    await client.set_limit("service", rate=1, per=timedelta(days=10))  # a start is worth more now
    assert await settle(client, conn, unstarted, "release") is State.QUEUED
    await _days_pass(conn, 1)
    assert await batch_claims(client, conn, types=["limited"]) == []


async def test_a_start_from_before_the_type_got_its_limit_gives_nothing_back(client, conn):
    """It used nothing of the limit. Two tasks started at once under a rate of one per hour."""
    await client.set_limit("service", rate=1, per=timedelta(hours=1), burst=1)
    free = replace(limited_task.spec, name="free", limit_name=None)
    await client.store.publish_types(conn, [limited_task.spec, free])
    await client.store.enqueue(conn, NewTask("free", "{}"))
    ((unstarted,), _) = await client.store.claim(conn, ["free"], "w", 30, 1, token=CLAIM_TOKEN)
    for _ in range(2):
        await client.enqueue(limited_task, In())
    assert len(await batch_claims(client, conn, types=["limited"])) == 1
    await client.store.publish_types(conn, [replace(free, limit_name="service")])
    assert await settle(client, conn, unstarted, "release") is State.QUEUED
    assert (await client.limits())[0].next_start_s > 3500


async def test_a_new_tag_does_not_cost_the_start_of_a_task_that_did_not_start(client, conn):
    """The type has the same limit: its token goes back."""
    await client.set_limit("service", rate=1, per=timedelta(hours=1), burst=1)
    await client.store.publish_types(conn, [limited_task.spec])
    await client.enqueue(limited_task, In())
    unstarted = await _claim(client, conn)
    await client.store.publish_types(conn, [replace(limited_task.spec, tags=["new"])])
    assert await settle(client, conn, unstarted, "release") is State.QUEUED
    assert (await client.limits())[0].next_start_s < 1


async def test_a_limit_is_newer_than_the_claims_that_the_writer_did_before_it(sqlite_dsn):
    """SQLite: the change waited for the writer. The task started without the rate, and so its stop
    gives back nothing."""
    async with Client(settings=Settings(dsn=sqlite_dsn, **FAST)) as client:
        await client.set_limit("service", running=5)
        for _ in range(2):
            await client.enqueue(limited_task, In())
        async with client.store.short() as tx:
            await client.store.publish_types(tx, [limited_task.spec])
            async with client.transaction():  # it holds the file, so the writer waits
                jobs = tx._writer._jobs
                claim = asyncio.create_task(
                    client.store.claim(tx, ["limited"], "w", 30, 1, token=CLAIM_TOKEN)
                )
                await wait_until(lambda: asyncio.sleep(0, len(jobs) == 1))
                change = asyncio.create_task(
                    client.set_limit("service", rate=1, per=timedelta(hours=1), burst=1)
                )
                await wait_until(lambda: asyncio.sleep(0, len(jobs) == 2))
            ((unstarted,), _) = await claim
            await change
            assert len(await batch_claims(client, tx, types=["limited"])) == 1
            assert await settle(client, tx, unstarted, "release") is State.QUEUED
        assert (await client.limits())[0].next_start_s > 3500


@pytest.mark.parametrize(
    "values",
    [
        {"rate": 0},
        {"rate": -1},
        {"rate": float("nan")},
        {"rate": float("inf")},
        {"rate": 1, "per": timedelta(0)},
        {"rate": 1, "burst": 0},
        {"burst": 5},
        {"running": 0},
        {"running_per_key": -1},
        {"running": 2**31},
        {"running": 1.5},
    ],
)
async def test_a_wrong_limit_is_refused(client, values):
    with pytest.raises(InvalidInput):
        await client.set_limit("service", **values)
    assert await client.limits() == []


async def test_limits_shows_what_was_set(client):
    await client.set_limit("b", rate=100, per=timedelta(minutes=1), running=7)
    await client.set_limit("b", rate=600, per=timedelta(minutes=1), running_per_key=2)
    await client.set_limit("a")
    a, b = await client.limits()
    assert (a.name, a.rate, a.burst, a.running, a.running_per_key) == ("a", None, None, None, None)
    assert (b.name, b.rate, b.per, b.burst) == ("b", 600, timedelta(minutes=1), 1)
    assert (b.running, b.running_per_key) == (None, 2)  # the second call replaced all values


async def test_limits_shows_the_use_now_and_the_limits_that_nobody_has_set(client, conn):
    @task("call", input=In, limit="website")
    async def call(ctx, inp):
        del ctx, inp

    await client.set_limit("service", rate=1, per=timedelta(hours=1), burst=3, running_per_key=2)
    await client.set_limit("unused", running=1)
    await client.store.publish_types(conn, [limited_task.spec, call.spec])
    service, unused, website = await client.limits()
    assert (service.types, service.running_now, service.full_keys) == (["limited"], 0, 0)
    assert service.next_start_s == 0
    await conn.execute("UPDATE fronta.limits SET updated_at = now() + interval '1 hour'")
    assert (await client.limits())[0].next_start_s == 0  # the clock went back
    assert (unused.is_set, unused.types, unused.next_start_s) == (True, [], None)
    assert (website.is_set, website.types, website.updated_at) == (False, ["call"], None)
    for key in ("a", "a", "b"):
        await client.enqueue(limited_task, In(), limit_key=key)
        assert await _claim(client, conn) is not None
    [service, *_] = await client.limits()
    assert (service.running_now, service.full_keys) == (3, 1)  # only `a` has two
    assert 3500 < service.next_start_s <= 3600  # the burst of 3 is used, so one hour for the next
    await client.enqueue(limited_task, In(), limit_key="c")
    assert await _claim(client, conn) is None
