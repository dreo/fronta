"""Cancellation: queued, running (notify and heartbeat paths), terminal."""

from __future__ import annotations

import asyncio
from typing import Any

from fronta import Client, Reason, Settings, State, Worker, task
from fronta.model import Hint
from tests.conftest import FAST, wait_until
from tests.workers import In, sleep_task


async def test_queued_task_is_cancelled_at_once(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    assert await client.store.request_cancel(conn, task_id) is State.CANCELLED
    row = await client.get_task(task_id)
    assert row.state is State.CANCELLED
    assert row.finished_at is not None
    assert row.cancel_requested_at is not None
    assert row.attempt == 0
    assert (
        (await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=1)).tasks
        or [None]
    )[0] is None


async def test_running_task_is_stopped_within_the_grace_period_and_cancelled(
    client, conn, settings, run_worker
):
    observed: dict[str, Any] = {}

    @task("observe", input=In)
    async def observe(ctx: Any, inp: In) -> None:
        del inp
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            observed["cancelled_event"] = ctx.cancelled.is_set()
            raise

    async with run_worker(Worker(client, [observe])):
        task_id = await client.enqueue(observe, In())
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        assert await client.store.request_cancel(conn, task_id) is State.RUNNING
        await wait_until(
            lambda: _state(client, task_id, State.CANCELLED), timeout=settings.grace_s + 3
        )
    row = await client.get_task(task_id)
    assert (row.reason, row.error, row.attempt) == (Reason.CANCELLED, None, 1)
    assert row.finished_at is not None
    assert row.token is None
    assert observed == {"cancelled_event": True}


async def test_cancel_arrives_through_notify_while_heartbeats_are_disabled(client, dsn, run_worker):
    slow_beats = Settings(dsn=dsn, **{**FAST, "heartbeat_s": 30.0, "lease_s": 60.0})
    async with run_worker(Worker(Client(settings=slow_beats), [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        assert await client.cancel(task_id) is State.RUNNING
        await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=5)


async def test_cancel_arrives_through_the_heartbeat_when_notifications_are_missed(
    client, conn, settings, run_worker
):
    async with run_worker(Worker(client, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        # Flag the row without NOTIFY: only the heartbeat response can carry the request.
        await conn.execute(
            "UPDATE fronta.tasks SET cancel_requested_at = now() WHERE id = %s", (task_id,)
        )
        await wait_until(
            lambda: _state(client, task_id, State.CANCELLED), timeout=settings.heartbeat_s + 5
        )


async def test_delayed_cancel_hint_does_not_stop_a_requeued_attempt(client, conn, run_worker):
    second_started, finish = asyncio.Event(), asyncio.Event()

    @task("cancel_then_requeue", input=In)
    async def handler(ctx, inp):
        del inp
        if ctx.attempt == 2:
            second_started.set()
        await finish.wait()
        return "done"

    async with run_worker(Worker(client, [handler])) as worker:
        task_id = await client.enqueue(handler, In())
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await client.store.request_cancel(conn, task_id)
        await wait_until(lambda: _state(client, task_id, State.CANCELLED))
        await client.store.requeue(conn, task_id)
        await asyncio.wait_for(second_started.wait(), 5)
        [attempt] = [a for a in worker.attempts.values() if a.row.id == task_id]
        renewed = attempt._renewed_at
        worker._on_hint(Hint("cancel", str(task_id)))

        async def checked():
            return attempt._renewed_at > renewed or attempt.cause is not None

        await wait_until(checked)
        assert attempt.cause is None
        finish.set()
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED))
    row = await client.get_task(task_id)
    assert (row.attempt, row.reason, row.result) == (2, None, "done")


async def test_cancel_of_a_terminal_task_is_refused(client, conn, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In())
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED))
    assert await client.store.request_cancel(conn, task_id) is None
    assert await client.store.request_cancel(conn, 10**9) is None
    row = await client.get_task(task_id)
    assert row.state is State.SUCCEEDED
    assert row.cancel_requested_at is None


async def test_a_result_produced_after_the_stop_does_not_undo_the_cancel(
    client, conn, settings, run_worker
):
    """Once the worker issued the stop, the recorded cause decides, not a late return value."""

    @task("late", input=In)
    async def late(ctx: Any, inp: In) -> str:
        del ctx, inp
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            return "late result"  # swallows the cancellation and completes anyway
        return "never"

    async with run_worker(Worker(client, [late])):
        task_id = await client.enqueue(late, In())
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        assert await client.store.request_cancel(conn, task_id) is State.RUNNING
        await wait_until(lambda: _terminal(client, task_id), timeout=settings.grace_s + 5)
    row = await client.get_task(task_id)
    assert row.state is State.CANCELLED
    assert row.result is None


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def _terminal(client, task_id):
    return (await client.get_task(task_id)).state in (
        State.SUCCEEDED,
        State.CANCELLED,
        State.FAILED,
    )
