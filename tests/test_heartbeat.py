"""Lease renewal under contention: healthy attempts keep their leases when the ordinary pool is
saturated, and cancellation still reaches them promptly."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from fronta import Client, Context, Reason, Settings, State, Worker, task
from fronta.model import NewTask
from fronta.worker import Attempt
from tests.conftest import CLAIM_TOKEN, FAST, request_cancel, wait_until
from tests.workers import In, sleep_task

CANCELLED_AT: list[float] = []


@task("pool_hog", input=In)
async def pool_hog(ctx: Context[Any], inp: In) -> str:
    """Occupies every ordinary connection of the worker's client for `sleep_s` seconds."""

    async def occupy() -> None:
        async with ctx.client.store.short() as tx:
            await tx.execute("SELECT pg_sleep(%s)", (inp.sleep_s,))

    await asyncio.gather(*(occupy() for _ in range(ctx.client.settings.pool_size)))
    return "hogged"


@task("observed", input=In)
async def observed(ctx: Context[Any], inp: In) -> None:
    del ctx
    try:
        await asyncio.sleep(inp.sleep_s)
    except asyncio.CancelledError:
        CANCELLED_AT.append(time.monotonic())
        raise


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


@pytest.mark.postgres
async def test_healthy_attempts_keep_their_leases_while_the_pool_is_saturated(
    client, dsn, run_worker
):
    """The pool is busy for three leases; nothing gets reaped and nothing runs twice."""
    settings = Settings(
        dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 4, "statement_timeout_s": 10.0}
    )
    async with run_worker(Worker(Client(settings=settings), [pool_hog, sleep_task])):
        sleeper = await client.enqueue(sleep_task, In(n=1, sleep_s=3.0))
        await wait_until(lambda: _state(client, sleeper, State.RUNNING))
        hog = await client.enqueue(pool_hog, In(sleep_s=3.0))
        await wait_until(lambda: _state(client, hog, State.SUCCEEDED), timeout=30)
        await wait_until(lambda: _state(client, sleeper, State.SUCCEEDED), timeout=30)
    for task_id in (sleeper, hog):
        row = await client.get_task(task_id)
        assert row.attempt == 1, row.error


@pytest.mark.postgres
async def test_cancellation_reaches_a_handler_while_the_pool_is_saturated(
    client, conn, dsn, run_worker
):
    CANCELLED_AT.clear()
    settings = Settings(
        dsn=dsn, **{**FAST, "pool_size": 2, "concurrency": 4, "statement_timeout_s": 10.0}
    )
    async with run_worker(Worker(Client(settings=settings), [pool_hog, observed])):
        victim = await client.enqueue(observed, In(sleep_s=60))
        await wait_until(lambda: _state(client, victim, State.RUNNING))
        hog = await client.enqueue(pool_hog, In(sleep_s=3.0))
        await wait_until(lambda: _state(client, hog, State.RUNNING))
        await asyncio.sleep(0.3)  # the hog now holds every ordinary connection
        requested = time.monotonic()
        assert await request_cancel(client, conn, victim) is State.RUNNING
        await wait_until(lambda: _state(client, victim, State.CANCELLED), timeout=30)
    assert len(CANCELLED_AT) == 1
    assert CANCELLED_AT[0] - requested < settings.grace_s  # delivered, not queued behind the pool
    assert (await client.get_task(hog)).state is State.SUCCEEDED


@pytest.mark.postgres
async def test_renewals_use_their_own_connection(client, conn, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=1.5))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await asyncio.sleep(0.5)  # a few renewals
        cur = await conn.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
            " AND application_name = 'fronta-renewal'"
        )
        assert (await cur.fetchone())[0] == 1
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED))


async def test_renewal_batches_fence_each_row_and_report_cancellation(client, conn):

    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(3):
        await client.store.enqueue(conn, NewTask("sleep", "{}"))
    rows = (
        await client.store.claim(
            conn, types=["sleep"], worker="batch", lease_s=30, count=3, token=CLAIM_TOKEN
        )
    ).tasks
    await request_cancel(client, conn, rows[1].id)
    result = await client.store.renew(
        conn, [(rows[0].id, CLAIM_TOKEN), (rows[1].id, CLAIM_TOKEN), (rows[2].id, uuid4())], 30
    )
    assert result == {
        (rows[0].id, CLAIM_TOKEN): False,
        (rows[1].id, CLAIM_TOKEN): True,
    }  # the third row belongs to another token


async def test_expired_attempt_does_not_consume_healthy_renewal_budget(
    client, conn, settings, monkeypatch
):
    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(2):
        await client.store.enqueue(conn, NewTask("sleep", "{}"))
    rows = (
        await client.store.claim(
            conn, types=["sleep"], worker="w", lease_s=30, count=2, token=CLAIM_TOKEN
        )
    ).tasks
    worker = Worker(client, [sleep_task])
    expired, healthy = [Attempt(worker, row, CLAIM_TOKEN) for row in rows]
    expired.started = healthy.started = True
    expired._renewed_at -= settings.lease_s * 2
    original = client.store.renew
    seen = []

    async def delayed(c, renewals, lease_s):
        seen.extend(i for i, _ in renewals)
        await asyncio.sleep(0.02)  # exceeds the poisoned chunk's former 1 ms budget
        return await original(c, renewals, lease_s)

    monkeypatch.setattr(client.store, "renew", delayed)
    await worker._renew_attempts([expired, healthy])
    assert expired.cause is Reason.WORKER_LOST
    assert healthy.cause is None
    assert seen == [healthy.row.id]


async def test_renewal_loop_splits_more_than_one_thousand_attempts_oldest_first(
    client, conn, settings, monkeypatch
):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with conn.transaction():
        for _ in range(1001):
            await client.store.enqueue(conn, NewTask("sleep", "{}"))
    rows = []
    while len(rows) < 1001:
        rows.extend(
            (
                await client.store.claim(
                    conn, types=["sleep"], worker="w", lease_s=30, count=256, token=CLAIM_TOKEN
                )
            ).tasks
        )
    await request_cancel(client, conn, rows[-1].id)
    slow = Client(settings=settings.model_copy(update={"heartbeat_s": 10, "lease_s": 30}))
    worker = Worker(slow, [sleep_task])
    worker.attempts = {
        (row.id, CLAIM_TOKEN): Attempt(worker, row, CLAIM_TOKEN, claimed_at=time.monotonic() - 10)
        for row in rows
    }
    worker.attempts[rows[-1].id, CLAIM_TOKEN]._renewed_at -= 1
    original = slow.store.renew
    batches = []

    async def observed(c, renewals, lease_s):
        result = await original(c, renewals, lease_s)
        batches.append([i for i, _ in renewals])
        if sum(map(len, batches)) == 1001:
            worker._background_stop.set()
        return result

    monkeypatch.setattr(slow.store, "renew", observed)
    async with slow:
        await asyncio.wait_for(worker._renewals(), 10)
    assert [len(batch) for batch in batches] == [1000, 1]
    assert batches[0][0] == rows[-1].id  # the oldest lease goes first
    assert worker.attempts[rows[-1].id, CLAIM_TOKEN].cause is Reason.CANCELLED
    assert all(a.cause is not Reason.WORKER_LOST for a in worker.attempts.values())


async def test_many_running_tasks_share_renewal_statements(
    client, conn, settings, run_worker, monkeypatch
):

    wide = Client(settings=settings.model_copy(update={"concurrency": 120}))
    observed = []
    original = wide.store.renew

    async def heartbeat(c, renewals, lease_s):
        observed.append(len(renewals))
        return await original(c, renewals, lease_s)

    monkeypatch.setattr(wide.store, "renew", heartbeat)
    await client.store.publish_types(conn, [sleep_task.spec])
    ids = [
        await client.store.enqueue(conn, NewTask("sleep", '{"sleep_s":1.5}')) for _ in range(120)
    ]
    async with run_worker(Worker(wide, [sleep_task])):

        async def done():
            rows = await (
                await conn.execute("SELECT count(*) FROM fronta.tasks WHERE state='succeeded'")
            ).fetchone()
            return rows[0] == len(ids)

        await wait_until(done)
    assert max(observed) == 120
    assert sum(observed) > 120
    assert (
        await (
            await conn.execute("SELECT count(reason), max(attempt) FROM fronta.tasks")
        ).fetchone()
    ) == (0, 1)


async def _enqueue_spread(client, definition, count, seconds, sleep_s):
    """Claims at different times, so that the leases have every phase against the renewal loop."""
    ids = []
    for _ in range(count):
        ids.append(await client.enqueue(definition, In(sleep_s=sleep_s)))
        await asyncio.sleep(seconds / count)
    return ids


@pytest.mark.postgres
async def test_slow_renewals_keep_the_lease(client, conn, settings, run_worker):
    """Each answer takes longer than the interval of the loop, but less than the time limit."""
    slow = Client(settings=settings.model_copy(update={"lease_s": 3.0, "heartbeat_s": 1.0}))
    async with run_worker(Worker(slow, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=5))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        while await _state(client, task_id, State.RUNNING):
            async with conn.transaction():
                await conn.execute("SELECT 1 FROM fronta.tasks FOR UPDATE")
                await asyncio.sleep(0.7)
            await asyncio.sleep(0.1)
    row = await client.get_task(task_id)
    assert (row.state, row.reason, row.attempt) == (State.SUCCEEDED, None, 1)


@pytest.mark.postgres
async def test_one_stuck_renewal_costs_no_lease(client, settings, run_worker, monkeypatch):
    """The retry fits before the stop, also with the longest heartbeat that a lease permits."""
    tight = Client(settings=settings.model_copy(update={"lease_s": 6.0, "heartbeat_s": 3.0}))
    original = tight.store.renew
    stuck = []

    async def renew(tx, leases, lease_s):
        if len(leases) == tight.settings.concurrency and not stuck:  # some are due since long
            stuck.append(len(leases))
            await tx.execute("SELECT pg_sleep(60)")
        return await original(tx, leases, lease_s)

    monkeypatch.setattr(tight.store, "renew", renew)
    async with run_worker(Worker(tight, [sleep_task])):
        ids = await _enqueue_spread(client, sleep_task, tight.settings.concurrency, 1.5, 8)
        for task_id in ids:
            await wait_until(lambda i=task_id: _state(client, i, State.SUCCEEDED), timeout=20)
    assert stuck
    assert {(await client.get_task(i)).attempt for i in ids} == {1}


@pytest.mark.parametrize("failure", ["refused", "stuck"])
async def test_unconfirmed_renewals_stop_all_attempts_before_their_lease_ends(
    client, settings, run_worker, monkeypatch, failure
):
    stopped = {}

    @task("lease_cascade", input=In)
    async def sleeper(ctx, inp):
        try:
            await asyncio.sleep(inp.sleep_s)
        finally:
            stopped[ctx.task_id] = datetime.now(UTC)

    async def renew(*_args):
        if failure == "refused":
            raise client.store.TEMPORARY_ERRORS[0]("simulated outage")
        await asyncio.sleep(60)

    # A worker stops `heartbeat_s / 4` before the end. A CI machine can stand still for 0.4 s.
    slow = {"concurrency": 40, "reaper_interval_s": 60, "lease_s": 8.0, "heartbeat_s": 4.0}
    wide = Client(settings=settings.model_copy(update=slow))
    monkeypatch.setattr(wide.store, "renew", renew)
    worker = Worker(wide, [sleeper])
    async with run_worker(worker):
        ids = await _enqueue_spread(client, sleeper, 40, 0.75, 60)

        async def done():
            return len(stopped) == len(ids)

        await wait_until(done, timeout=20)
        ends = {i: (await client.get_task(i)).lease_until for i in ids}
        assert [i for i in ids if stopped[i] >= ends[i]] == []
    assert not worker.attempts
