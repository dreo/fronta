"""Pause, requeue, stats and task metadata through the SDK."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from fronta import (
    NotRequeueable,
    PayloadTooLarge,
    Reason,
    State,
    TaskNotFound,
    UnknownTaskType,
    Worker,
    task,
)
from tests.conftest import settle, wait_until
from tests.workers import In, fail_task, sleep_task


async def test_pause_survives_publish_and_other_types_drain(client, conn, run_worker):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.pause(task="sleep")
    sleeper = await client.enqueue(sleep_task, In())
    failed = await client.enqueue(fail_task, In())
    async with run_worker(Worker(client, [sleep_task, fail_task])):

        async def other_started():
            return (await client.get_task(failed)).attempt > 0

        await wait_until(other_started)
        assert (await client.get_task(sleeper)).state is State.QUEUED
        assert (await client.store.get_task_type(conn, "sleep")).paused
        await client.resume(task="sleep")

        async def succeeded():
            return (await client.get_task(sleeper)).state is State.SUCCEEDED

        await wait_until(succeeded, timeout=2)
    with pytest.raises(UnknownTaskType):
        await client.pause(task="unknown")


@pytest.mark.parametrize("terminal", [State.FAILED, State.CANCELLED])
async def test_requeue_starts_once_more_and_emits_a_new_transition(
    client, conn, run_worker, terminal
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(), metadata={"trace": "abc"})
    rows = await client.store.claim(conn, types=["sleep"], worker="operator", lease_s=30, count=1)
    if terminal is State.CANCELLED:
        await client.store.request_cancel(conn, task_id)
    assert await settle(client, conn, rows[0], Reason.ERROR, '{"message":"test"}') is terminal
    async with client.subscribe("requeue", states=[State.QUEUED]) as feed:
        await client.requeue(task_id)
        batch = await asyncio.wait_for(anext(feed), 2)
        assert [(e.id, e.attempt, e.reason) for e in batch.events] == [(task_id, 1, None)]
        await batch.ack()
    row = await client.get_task(task_id)
    assert (row.attempt, row.max_attempts, row.reason) == (1, 2, None)
    assert row.error == {"message": "test"}
    assert row.cancel_requested_at is None
    assert row.metadata == {"trace": "abc"}
    async with run_worker(Worker(client, [sleep_task])):

        async def succeeded():
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(succeeded)
    assert (await client.get_task(task_id)).attempt == 2
    with pytest.raises(NotRequeueable):
        await client.requeue(task_id)
    with pytest.raises(TaskNotFound):
        await client.requeue(999999)


async def test_requeue_refuses_active_tasks_and_dedupe_conflicts(client, conn):
    first = await client.enqueue(sleep_task, In(), key="key")
    with pytest.raises(NotRequeueable):
        await client.requeue(first)
    await client.store.request_cancel(conn, first)
    await client.enqueue(sleep_task, In(), key="key")
    with pytest.raises(NotRequeueable, match="active duplicate"):
        await client.requeue(first)
    assert (await client.get_task(first)).state is State.CANCELLED


async def test_requeue_refuses_a_running_task(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    rows = await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=1)
    with pytest.raises(NotRequeueable, match="running"):
        await client.requeue(task_id)
    row = await client.get_task(task_id)
    assert row.state is State.RUNNING
    assert row.token == rows[0].token


async def test_stats_match_seeded_tasks_and_subscription_backlog(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with client.subscribe("stats", states=[State.QUEUED]):
        for _ in range(4):
            await client.enqueue(sleep_task, In())
        await client.enqueue(sleep_task, In(), run_at=datetime.now(UTC) + timedelta(hours=1))
        await client.store.claim(conn, types=["sleep"], worker="stats", lease_s=30, count=2)
        result = await client.stats()
    assert result["types"][0] | {"oldest_due_age_s": 0} == {
        "type": "sleep",
        "queued_due": 2,
        "queued_scheduled": 1,
        "running": 2,
        "oldest_due_age_s": 0,
    }
    assert result["types"][0]["oldest_due_age_s"] >= 0
    assert result["subscriptions"][0]["backlog"] == 5
    assert result["subscriptions"][0]["oldest_event_age_s"] >= 0


async def test_metadata_reaches_context_and_is_not_propagated(client, settings, run_worker):
    seen = []

    @task("metadata", input=In)
    async def handler(ctx, inp):
        seen.append(ctx.metadata)
        if inp.n == 0:
            await ctx.client.enqueue(handler, In(n=1))

    async with run_worker(Worker(client, [handler])):
        task_id = await client.enqueue(handler, In(n=0), metadata={"trace": "value"})

        async def done():
            return len(seen) == 2

        await wait_until(done)
    assert seen == [{"trace": "value"}, None]
    assert (await client.get_task(task_id)).metadata == {"trace": "value"}
    with pytest.raises(PayloadTooLarge, match="metadata"):
        await client.enqueue(handler, In(), metadata={"value": "x" * settings.progress_cap})
