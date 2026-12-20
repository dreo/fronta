"""`Worker.run(until_idle=True)`: the worker of a test ends by itself when its work is done."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta

import pytest

from fronta import Client, ConfigurationError, State, Worker
from tests.conftest import running, wait_until
from tests.workers import In, fanout_task, limited_task, sleep_task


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


class Chain:
    async def on_events(self, run, events):
        run.state["done"] += len(events)
        if run.state["done"] < run.state["wanted"]:
            await run.enqueue(sleep_task, In())


@pytest.mark.postgres  # SQLite has no workflow runs yet
async def test_it_waits_for_the_events_of_its_workflows(client):
    async def work():
        async with asyncio.timeout(30):
            await Worker(client, [sleep_task], workflows=[Chain()]).run(until_idle=True)

    for number, wanted in enumerate((1, 2, 5) * 3):
        async with client.run(Chain(), f"{number}") as run:
            run.state.update(done=0, wanted=wanted)
            await run.enqueue(sleep_task, In())
        await work()
        (row,) = await client.list_runs(id=f"{number}")
        assert row.state["done"] == wanted
    async with client.run(Chain(), "broken") as run:
        run.state["done"] = 0
        await run.enqueue(sleep_task, In())
    await _until_idle(client, sleep_task)  # the events are for another worker
    with pytest.raises(ConfigurationError, match=r"run 'broken' of 'Chain': .* KeyError: 'wanted'"):
        await work()
