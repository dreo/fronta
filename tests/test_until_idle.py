"""`Worker.run(until_idle=True)`: the worker of a test ends by itself when its work is done."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta

import pytest

from fronta import Client, ConfigurationError, State, Worker
from tests.conftest import running, wait_until
from tests.workers import In, fanout_task, limited_task, progress_task, sleep_task


async def _until_idle(client, *definitions):
    async with asyncio.timeout(30):
        assert await Worker(client, definitions).run(until_idle=True) == 0


async def test_it_ends_after_all_work_also_retries_children_and_scheduled_tasks(client):
    parent = await client.enqueue(fanout_task, In(n=1), retries=1)  # its first attempt fails
    soon = datetime.now(UTC) + timedelta(seconds=0.5)
    scheduled = await client.enqueue(sleep_task, In(n=7), run_at=soon)
    await _until_idle(client, fanout_task, sleep_task)
    assert (await client.get_task(parent)).attempt == 2
    assert (await client.get_task(scheduled)).started_at >= soon
    states = [t.state for t in await client.list_tasks()]
    assert states == [State.SUCCEEDED] * 3  # with the child of `parent`
    started = time.monotonic()
    await _until_idle(client, sleep_task)  # nothing to do
    assert time.monotonic() - started < 5


async def test_it_leaves_the_tasks_of_other_workers_but_waits_for_its_own_types(client, settings):
    other = await client.enqueue(limited_task, In())
    async with Client(settings=settings) as elsewhere, running(Worker(elsewhere, [sleep_task])):
        busy = await client.enqueue(sleep_task, In(sleep_s=1))

        async def runs():
            return (await client.get_task(busy)).state is State.RUNNING

        await wait_until(runs)
        await _until_idle(client, sleep_task)  # perhaps it must take over after a crash
        assert (await client.get_task(busy)).state is State.SUCCEEDED
    assert (await client.get_task(other)).state is State.QUEUED


async def test_tasks_that_nothing_can_start_are_an_error_and_not_a_test_that_hangs(client):
    await client.enqueue(limited_task, In())
    with pytest.raises(ConfigurationError, match=r"1 of 'limited': the type has no 'service' set"):
        await _until_idle(client, limited_task, sleep_task)
    await client.set_limit("service", running=1)
    await _until_idle(client, limited_task)
    await client.pause(task="limited")
    await client.enqueue(limited_task, In())
    done = await client.enqueue(sleep_task, In())
    with pytest.raises(ConfigurationError, match=r"1 of 'limited': the type is paused"):
        await _until_idle(client, limited_task, sleep_task)
    assert (await client.get_task(done)).state is State.SUCCEEDED


@pytest.mark.postgres  # until the SQLite store has workflow runs
async def test_it_waits_for_workflow_code_and_for_the_tasks_that_it_adds(client):
    class Two:
        async def on_events(self, run, events):
            for event in events:
                await asyncio.sleep(0.3)
                if event.type == "sleep":
                    await run.enqueue(progress_task, In())
                run.state["last"] = event.type

    async with client.run(Two(), "one") as run:
        await run.enqueue(sleep_task, In())
    async with asyncio.timeout(30):
        await Worker(client, [sleep_task, progress_task], workflows=[Two()]).run(until_idle=True)
    (row,) = await client.list_runs(workflow="Two")
    assert row.state["last"] == "progress"
