"""Lease renewal under contention: healthy attempts keep their leases when the ordinary pool is
saturated, and cancellation still reaches them promptly."""

from __future__ import annotations

import asyncio
import time
from typing import Any
from uuid import uuid4

from fronta import Client, Context, Settings, State, Worker, task
from fronta.model import NewTask
from fronta.worker import Attempt, Cause
from tests.conftest import FAST, wait_until
from tests.workers import In, sleep_task

CANCELLED_AT: list[float] = []


@task("pool_hog", input=In, attempt_timeout=30)
async def pool_hog(ctx: Context[Any], inp: In) -> str:
    """Occupies every ordinary connection of the worker's client for `sleep_s` seconds."""

    async def occupy() -> None:
        async with ctx.client.store.short() as tx:
            await tx.execute("SELECT pg_sleep(%s)", (inp.sleep_s,))

    await asyncio.gather(*(occupy() for _ in range(ctx.client.settings.pool_size)))
    return "hogged"


@task("observed", input=In, attempt_timeout=30)
async def observed(ctx: Context[Any], inp: In) -> None:
    del ctx
    try:
        await asyncio.sleep(inp.sleep_s)
    except asyncio.CancelledError:
        CANCELLED_AT.append(time.monotonic())
        raise


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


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
        assert row.failures == 0, row.error
        assert row.attempt == 1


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
        assert await client.store.request_cancel(conn, victim) is State.RUNNING
        await wait_until(lambda: _state(client, victim, State.CANCELLED), timeout=30)
    assert len(CANCELLED_AT) == 1
    assert CANCELLED_AT[0] - requested < settings.grace_s  # delivered, not queued behind the pool
    row = await client.get_task(victim)
    assert row.failures == 0
    assert (await client.get_task(hog)).failures == 0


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
    assert (await client.get_task(task_id)).failures == 0


async def test_renewal_batches_fence_each_row_and_report_cancellation(client, conn):

    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(3):
        await client.store.enqueue(conn, NewTask("sleep", "{}", sleep_task.policy), notify=False)
    rows = await client.store.claim(conn, types=["sleep"], worker="batch", lease_s=30, count=3)
    await client.store.request_cancel(conn, rows[1].id)
    result = await client.store.renew(
        conn, [(rows[0].id, rows[0].token), (rows[1].id, rows[1].token), (rows[2].id, uuid4())], 30
    )
    assert result == {
        rows[0].token: False,
        rows[1].token: True,
    }  # the third row belongs to another token


async def test_expired_attempt_does_not_consume_healthy_renewal_budget(
    client, conn, settings, monkeypatch
):
    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(2):
        await client.store.enqueue(conn, NewTask("sleep", "{}", sleep_task.policy), notify=False)
    rows = await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=2)
    worker = Worker(client, [sleep_task])
    expired, healthy = [Attempt(worker, row) for row in rows]
    expired._renewed_at -= settings.lease_s * 2
    original = client.store.renew
    seen = []

    async def delayed(c, renewals, lease_s):
        seen.extend(i for i, _ in renewals)
        await asyncio.sleep(0.02)  # exceeds the poisoned chunk's former 1 ms budget
        return await original(c, renewals, lease_s)

    monkeypatch.setattr(client.store, "renew", delayed)
    assert await worker._renew_attempts([expired, healthy])
    assert expired.cause is Cause.LOST
    assert healthy.cause is None
    assert seen == [healthy.row.id]


async def test_renewal_loop_splits_more_than_one_thousand_attempts(
    client, conn, settings, monkeypatch
):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with conn.transaction():
        for _ in range(1001):
            await client.store.enqueue(
                conn, NewTask("sleep", "{}", sleep_task.policy), notify=False
            )
    rows = []
    while len(rows) < 1001:
        rows.extend(
            await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=256)
        )
    await client.store.request_cancel(conn, rows[-1].id)
    slow = Client(settings=settings.model_copy(update={"heartbeat_s": 10, "lease_s": 30}))
    worker = Worker(slow, [sleep_task])
    worker.attempts = {
        row.token: Attempt(worker, row, claimed_at=time.monotonic() - 10) for row in rows
    }
    original = slow.store.renew
    batches = []

    async def observed(c, renewals, lease_s):
        result = await original(c, renewals, lease_s)
        batches.append(len(renewals))
        if sum(batches) == 1001:
            worker._background_stop.set()
        return result

    monkeypatch.setattr(slow.store, "renew", observed)
    async with slow:
        await asyncio.wait_for(worker._renewals(), 10)
    assert batches == [1000, 1]
    assert worker.attempts[rows[-1].token].cause is Cause.CANCEL
    assert all(a.cause is not Cause.LOST for a in worker.attempts.values())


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
        await client.store.enqueue(
            conn, NewTask("sleep", '{"sleep_s":1.5}', sleep_task.policy), notify=False
        )
        for _ in range(120)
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
            await conn.execute("SELECT max(failures), max(attempt) FROM fronta.tasks")
        ).fetchone()
    ) == (0, 1)


async def test_unconfirmed_renewals_stop_all_attempts_by_lease_end(
    client, conn, settings, run_worker, monkeypatch
):

    stopped, began = [], []

    @task("lease_cascade", input=In)
    async def sleeper(ctx, inp):
        del inp
        began.append(ctx.task_id)
        try:
            await asyncio.sleep(60)
        finally:
            stopped.append(ctx.task_id)

    async def stall(*_args):
        await asyncio.sleep(60)

    wide = Client(settings=settings.model_copy(update={"concurrency": 40, "reaper_interval_s": 60}))
    monkeypatch.setattr(wide.store, "renew", stall)
    await client.store.publish_types(conn, [sleeper.spec])
    ids = [
        await client.store.enqueue(conn, NewTask(sleeper.name, "{}", sleeper.policy), notify=False)
        for _ in range(40)
    ]
    started = time.monotonic()
    worker = Worker(wide, [sleeper])
    async with run_worker(worker):

        async def done():
            return len(stopped) == len(ids)

        await wait_until(done, timeout=3)
        assert time.monotonic() - started < settings.lease_s + settings.heartbeat_s + 0.5
        assert sorted(stopped) == sorted(began) == ids
    assert not worker.attempts
