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


class Gate:
    """`broken`: the method that raises for the run "bad"."""

    broken = ""

    def _check(self, method, run):
        if method == self.broken and run.id == "bad":
            msg = f"{method} is broken"
            raise OSError(msg)

    async def decide_start(self, run, _task):
        self._check("decide_start", run)

    async def on_events(self, run, events):
        self._check("on_events", run)
        run.state["seen"] = run.state.get("seen", 0) + len(events)
        if run.state["seen"] < 4:
            await run.enqueue(sleep_task, In())


async def test_a_missing_workflow_class_is_an_error_after_all_other_work(client):
    soon = datetime.now(UTC) + timedelta(seconds=0.5)
    async with client.run(Gate(), "good") as run:
        gated = [await run.enqueue(sleep_task, In(), run_at=at) for at in (None, soon)]
    last = await client.enqueue(sleep_task, In(), run_at=soon + timedelta(seconds=0.5))
    with pytest.raises(ConfigurationError, match=r"2 task\(s\) .* workflow class 'Gate'"):
        await _until_idle(client, sleep_task)
    assert (await client.get_task(last)).state is State.SUCCEEDED
    assert {(await client.get_task(id)).state for id in gated} == {State.QUEUED}


async def test_a_missing_workflow_class_under_a_full_key_is_an_error(client):
    """The tasks behind the first one of the key are parked: they wait for the class as well."""
    await client.set_limit("service", running_per_key=1)
    await client.enqueue_many(limited_task, [In()] * 2, limit_key="account")
    async with client.run(Gate(), "good") as run:
        await run.enqueue_many(limited_task, [In()] * 5, limit_key="account")
    with pytest.raises(ConfigurationError, match=r"5 task\(s\) .* workflow class 'Gate'"):
        await _until_idle(client, limited_task)


@pytest.mark.parametrize("method", ["decide_start", "on_events"])
async def test_only_workflow_code_that_fails_now_is_an_error_after_all_other_work(
    client, conn, method
):
    gate = Gate()

    async def work(broken):
        gate.broken = broken
        # It asks `decide_start` again after 10 s.
        await conn.execute("UPDATE fronta.tasks SET run_at = now() WHERE state = 'queued'")
        async with asyncio.timeout(30):
            await Worker(client, [sleep_task], workflows=[gate]).run(until_idle=True)

    async def states():
        return {row.key: row.state.get("seen") for row in await client.list_runs()}

    for key in ("bad", "good"):
        async with client.run(gate, key) as run:
            await run.enqueue(sleep_task, In())
    for _ in range(2):  # the second worker finds the error of the first one
        with pytest.raises(
            ConfigurationError, match=f"'Gate': {method} fails: OSError: {method} is"
        ):
            await work(method)
        assert await states() == {"bad": None, "good": 4}
    await work("")
    assert await states() == {"bad": 4, "good": 4}


async def test_a_failing_decide_start_of_a_cancelled_run_does_not_hold_it_up(client):
    gate = Gate()
    gate.broken = "decide_start"
    async with client.run(gate, "bad") as run:
        await run.enqueue(sleep_task, In())

    async def cancel():
        async def refused():
            return (await client.list_tasks())[-1].run_at > soon

        await wait_until(refused)
        async with client.run(gate, "bad") as run:
            await run.cancel()

    soon = datetime.now(UTC) + timedelta(seconds=5)
    other = await client.enqueue(sleep_task, In(sleep_s=1))
    async with asyncio.timeout(30), asyncio.TaskGroup() as group:
        group.create_task(cancel())
        await Worker(client, [sleep_task], workflows=[gate]).run(until_idle=True)
    assert (await client.get_task(other)).state is State.SUCCEEDED
