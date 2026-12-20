"""Crash recovery: reaping, fencing, lost leases, listener reconnection."""

from __future__ import annotations

import asyncio
import contextlib
import signal
import time

import psycopg

from fronta import Client, Reason, Settings, State, Worker, task
from fronta.model import NewTask
from tests.conftest import FAST, wait_until
from tests.workers import In, sleep_task


async def running_on(client, task_id, worker_prefix):
    row = await client.get_task(task_id)
    return row.state is State.RUNNING and (row.worker or "").startswith(worker_prefix)


async def test_sigkilled_worker_is_reaped_and_its_task_rerun(
    client, conn, settings, run_worker, subprocess_worker
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=3, sleep_s=3), retries=1)
    victim = subprocess_worker()
    await wait_until(lambda: running_on(client, task_id, ""), timeout=20)
    claimed = await client.get_task(task_id)
    assert claimed.attempt == 1
    killed_at = time.monotonic()
    victim.kill()
    victim.wait(timeout=10)
    async with run_worker(Worker(client, [sleep_task])):
        await wait_until(
            lambda: _reaped(client, task_id),
            timeout=settings.lease_s + settings.reaper_interval_s + 5,
        )
        reaped = await client.get_task(task_id)
        assert time.monotonic() - killed_at <= settings.lease_s + settings.reaper_interval_s + 3
        assert reaped.reason is Reason.WORKER_LOST
        assert claimed.worker in reaped.error["message"]
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=30)
    final = await client.get_task(task_id)
    assert final.attempt == 2
    assert final.result["n"] == 3
    assert final.worker != claimed.worker


async def test_fencing_rejects_the_stale_completion_of_a_stopped_worker(
    client, conn, settings, run_worker, subprocess_worker
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=1, sleep_s=3), retries=1)
    stale = subprocess_worker()
    await wait_until(lambda: running_on(client, task_id, ""), timeout=20)
    first = await client.get_task(task_id)
    stale.send_signal(signal.SIGSTOP)
    async with run_worker(Worker(client, [sleep_task])) as fresh:
        await wait_until(
            lambda: _reaped(client, task_id),
            timeout=settings.lease_s + settings.reaper_interval_s + 5,
        )
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=30)
        second = await client.get_task(task_id)
        assert second.attempt == 2
        assert second.worker == fresh.worker_id
        stale.send_signal(signal.SIGCONT)
        await asyncio.sleep(2.0)  # the stale worker wakes up and tries to complete attempt 1
        stale.send_signal(signal.SIGTERM)
        stale.wait(timeout=15)
    final = await client.get_task(task_id)
    assert final.state is State.SUCCEEDED
    assert final.attempt == 2
    assert final.worker == fresh.worker_id
    assert final.result["started"] == second.result["started"]  # the second worker's result stands
    stderr = stale.stderr.read().decode()
    assert "token no longer valid" in stderr or "lease lost" in stderr
    assert first.worker != fresh.worker_id


async def test_worker_whose_heartbeat_is_rejected_stops_its_task(
    client, conn, settings, run_worker
):
    async with run_worker(Worker(client, [sleep_task])) as worker:
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        assert not await _gone(worker, task_id)
        # Someone else owns the row now (a new token): this worker's writes must all fail.
        await conn.execute(
            "UPDATE fronta.tasks SET token = gen_random_uuid() WHERE id = %s", (task_id,)
        )
        await wait_until(
            lambda: _gone(worker, task_id), timeout=settings.heartbeat_s + settings.grace_s + 5
        )
    row = await client.get_task(task_id)
    assert row.state is State.RUNNING  # untouched: the outcome was discarded, not written
    assert row.attempt == 1


async def test_listener_reconnects_after_its_backend_is_terminated(client, conn, dsn, run_worker):
    slow_beats = Settings(dsn=dsn, **{**FAST, "heartbeat_s": 30.0, "lease_s": 60.0})
    async with run_worker(Worker(Client(settings=slow_beats), [sleep_task])):
        await wait_until(lambda: _listening(conn), timeout=10)
        old = await _listener_pids(conn)
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = current_database() AND query LIKE 'LISTEN%'"
        )
        # A terminated backend can linger in pg_stat_activity: wait for a *new* listener.
        await wait_until(lambda: _fresh_listener(conn, old), timeout=10)
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _state(client, task_id, State.RUNNING), timeout=10)
        assert await client.cancel(task_id) is State.RUNNING
        # Only NOTIFY can deliver this in time (heartbeats are 30 s apart).
        await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=5)


async def _listener_pids(conn) -> set[int]:
    cur = await conn.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
        " AND query LIKE 'LISTEN%' AND state = 'idle'"
    )
    return {row[0] for row in await cur.fetchall()}


async def _listening(conn):
    return bool(await _listener_pids(conn))


async def _fresh_listener(conn, old: set[int]):
    return bool(await _listener_pids(conn) - old)


async def _reaped(client, task_id):
    return (await client.get_task(task_id)).reason is Reason.WORKER_LOST


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def _gone(worker, task_id):
    return task_id not in [a.row.id for a in worker.attempts.values()]


async def test_heartbeats_end_when_the_attempt_settles_even_if_a_cancellation_is_lost(
    client, dsn, run_worker, monkeypatch
):
    """psycopg-pool < 3.2.8 could swallow the controller's cancellation inside `connection()`;
    the heartbeat loop must still end by itself, or a finished attempt keeps beating (and the
    worker cannot stop) until the pool closes."""
    quick = Client(settings=Settings(dsn=dsn, **{**FAST, "heartbeat_s": 0.05, "lease_s": 60.0}))
    real_heartbeat = quick.store.renew

    async def heartbeat_that_loses_cancellation(conn, renewals, lease_s):
        with contextlib.suppress(asyncio.CancelledError):  # the controller's cancel lands
            await asyncio.sleep(30)  # here and is lost, as in the buggy library
        return await real_heartbeat(conn, renewals, lease_s)

    monkeypatch.setattr(quick.store, "renew", heartbeat_that_loses_cancellation)
    started = time.monotonic()
    async with run_worker(Worker(quick, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=0.2))
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=10)
    assert time.monotonic() - started < 10, "the worker could not stop: heartbeats kept running"


@task("slow_to_stop", input=In)
async def slow_to_stop_task(_ctx, inp):
    """Winds down for half a second after cancellation, well within the grace period."""
    try:
        await asyncio.sleep(inp.sleep_s)
    except asyncio.CancelledError:
        await asyncio.sleep(0.5)
        raise


async def test_a_lost_lease_stops_the_heartbeats(client, dsn, run_worker, monkeypatch):
    """After the store reports the lease lost, the attempt is stopped and never beaten again,
    however long its handler takes to wind down."""
    calls = 0

    async def heartbeat_lost(*_args):
        nonlocal calls
        calls += 1
        return {}

    quick = Client(settings=Settings(dsn=dsn, **{**FAST, "heartbeat_s": 0.05, "lease_s": 60.0}))
    monkeypatch.setattr(quick.store, "renew", heartbeat_lost)
    async with run_worker(Worker(quick, [slow_to_stop_task])):
        task_id = await client.enqueue(slow_to_stop_task, In(sleep_s=30))
        await wait_until(lambda: _state(client, task_id, State.RUNNING), timeout=10)
        await wait_until(lambda: _beats_at_least(lambda: calls, 1), timeout=10)
        await asyncio.sleep(1.0)  # the handler winds down; twenty intervals pass
    assert calls == 1


async def _beats_at_least(count, n):
    return count() >= n


async def test_lost_claim_response_releases_orphans_without_using_an_attempt(
    client, conn, run_worker, monkeypatch
):

    await client.store.publish_types(conn, [sleep_task.spec])
    ids = [await client.store.enqueue(conn, NewTask("sleep", "{}"), notify=False) for _ in range(5)]
    original_claim, original_release = client.store.claim, client.store.release_orphans
    lost, released = [], []

    async def lose_response(c, *args):
        rows = await original_claim(c, *args)
        if rows and not lost:
            lost.extend(r.id for r in rows)
            await c.close()
            raise psycopg.OperationalError("committed claim response lost")
        return rows

    async def release(c, owner, after):
        rows = await original_release(c, owner, after)
        released.extend(i for i, _, _ in rows)
        return rows

    monkeypatch.setattr(client.store, "claim", lose_response)
    monkeypatch.setattr(client.store, "release_orphans", release)
    async with run_worker(Worker(client, [sleep_task])):

        async def done():
            return all([(await client.get_task(i)).state is State.SUCCEEDED for i in ids])

        await wait_until(done)
    assert sorted(lost) == sorted(released) == ids
    for i in ids:
        assert (await client.get_task(i)).attempt == 1


async def test_orphan_release_takes_only_the_claims_after_the_last_known_one(client, conn):

    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(4):
        await client.store.enqueue(conn, NewTask("sleep", "{}"), notify=False)

    async def claim(worker, count):
        return await client.store.claim(
            conn, types=["sleep"], worker=worker, lease_s=30, count=count
        )

    (known,) = await claim("one", 1)
    lost = await claim("one", 2)
    (other,) = await claim("two", 1)
    await client.store.request_cancel(conn, lost[1].id)
    assert await client.store.release_orphans(conn, "one", known.started_at) == [
        (lost[0].id, "sleep", State.QUEUED),
        (lost[1].id, "sleep", State.CANCELLED),
    ]
    assert (await client.get_task(known.id)).state is State.RUNNING
    assert (await client.get_task(other.id)).state is State.RUNNING
    # No claim is known yet: every task of this worker is an orphan.
    assert await client.store.release_orphans(conn, "two", None) == [
        (other.id, "sleep", State.QUEUED)
    ]


async def test_an_outage_longer_than_the_lease_never_starts_a_task_without_retries_again(
    client, conn, settings, run_worker, monkeypatch
):
    """The worker forgets a started task when its lease ends, but the row still names the worker."""
    starts = []

    @task("once", input=In)
    async def once(ctx, _inp):
        starts.append(ctx.task_id)
        await asyncio.sleep(60)

    outage = asyncio.Event()

    def cut(name):
        real = getattr(client.store, name)

        async def call(*args):
            if outage.is_set():
                raise psycopg.OperationalError("simulated outage")
            return await real(*args)

        monkeypatch.setattr(client.store, name, call)

    for name in ("claim", "release_orphans", "renew", "reap"):
        cut(name)
    async with run_worker(Worker(client, [once])) as worker:
        task_id = await client.enqueue(once, In())
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        outage.set()
        await wait_until(lambda: _gone(worker, task_id), timeout=settings.lease_s + 5)
        outage.clear()
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=10)
    row = await client.store.get_task(conn, task_id)
    assert (row.attempt, row.reason) == (1, Reason.WORKER_LOST)
    assert starts == [task_id]


async def test_a_reclaimed_task_is_renewed_while_its_lost_attempt_cleans_up(
    client, conn, settings, run_worker
):
    """One worker can own two attempts of one task; the end of the first must not orphan the other.

    The second attempt outlives several leases, so it succeeds only if its renewals continue.
    """
    ended = []

    @task("reclaimed", input=In)
    async def handler(ctx, _inp):
        if ctx.attempt > 1:
            await asyncio.sleep(4 * settings.lease_s)
            ended.append(ctx.attempt)
            return
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(1.5 * settings.lease_s)  # cleanup within the grace period
            ended.append(ctx.attempt)

    patient = settings.model_copy(update={"grace_s": 5.0})
    async with run_worker(Worker(Client(settings=patient), [handler])) as worker:
        task_id = await client.enqueue(handler, In(), retries=1)
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        async with conn.transaction():  # no renewal may slip in between
            await conn.execute("UPDATE fronta.tasks SET lease_until = now() - interval '1 s'")
            await client.store.reap(conn)

        async def two_attempts():
            return [a.row.attempt for a in worker.attempts.values()] == [1, 2]

        await wait_until(two_attempts)
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=15)
    assert ended == [1, 2]
