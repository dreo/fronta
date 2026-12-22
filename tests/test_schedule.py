"""Tasks at the times of a cron expression."""

from __future__ import annotations

import asyncio
import random
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from pydantic import BaseModel, ValidationError

from fronta import (
    Client,
    ConfigurationError,
    InvalidInput,
    State,
    StateTooLarge,
    Worker,
    schedule,
    task,
)
from fronta.schedule import next_time, parse
from tests.conftest import CLAIM_TOKEN, running, settle, wait_until
from tests.workers import In, fail_task, progress_task, sleep_task

PRAGUE = ZoneInfo("Europe/Prague")
FAR = "0 3 1 1 *"  # no test runs then


def times(expression: str, start: str, number: int = 3, zone: ZoneInfo = PRAGUE) -> list[str]:
    """The next times in local form. `start` is a local time too."""
    after, found = datetime.fromisoformat(start).replace(tzinfo=zone).astimezone(UTC), []
    for _ in range(number):
        after = next_time(parse(expression), zone, after)
        found.append(after.astimezone(zone).strftime("%m-%d %H:%M%z")[:-2])
    return found


@pytest.mark.parametrize(
    ("expression", "expected"),
    [  # the start is Tuesday, 2026-12-22 16:20
        ("*/15 * * * *", ["12-22 16:30+01", "12-22 16:45+01", "12-22 17:00+01"]),
        ("20 16 * * *", ["12-23 16:20+01", "12-24 16:20+01", "12-25 16:20+01"]),
        ("0 3 * * mon-fri", ["12-23 03:00+01", "12-24 03:00+01", "12-25 03:00+01"]),
        ("0 3 * * 7", ["12-27 03:00+01", "01-03 03:00+01", "01-10 03:00+01"]),
        ("0 3 * * SUN", ["12-27 03:00+01", "01-03 03:00+01", "01-10 03:00+01"]),
        ("0 3 * * 5-7", ["12-25 03:00+01", "12-26 03:00+01", "12-27 03:00+01"]),
        ("5,50 8-18/5 * jan,feb *", ["01-01 08:05+01", "01-01 08:50+01", "01-01 13:05+01"]),
        # Both kinds of days: one is enough. But `*/2` is no restriction for this rule of cron.
        ("0 0 1 * mon", ["12-28 00:00+01", "01-01 00:00+01", "01-04 00:00+01"]),
        ("0 0 */10 * mon", ["01-11 00:00+01", "02-01 00:00+01", "03-01 00:00+01"]),
        ("0 0 29 2 *", ["02-29 00:00+01"] * 3),
    ],
)
def test_the_next_times(expression, expected):
    assert times(expression, "2026-12-22 16:20") == expected


def test_the_clock_changes():
    spring, autumn = "2027-03-27 12:00", "2027-10-30 12:00"
    # 02:30 does not exist on 28 March: once, one hour later. It comes twice on 31 October: once.
    assert times("30 2 * * *", spring) == ["03-28 03:30+02", "03-29 02:30+02", "03-30 02:30+02"]
    assert times("30 2 * * *", autumn) == ["10-31 02:30+02", "11-01 02:30+01", "11-02 02:30+01"]
    # Every hour: by the real time.
    hours = ["03-28 01:00+01", "03-28 03:00+02", "03-28 04:00+02"]
    assert times("0 * * * *", "2027-03-28 00:30") == hours
    hours = ["10-31 02:00+02", "10-31 02:00+01", "10-31 03:00+01"]
    assert times("0 * * * *", "2027-10-31 01:30") == hours
    # In Greenland, the last hour of a Saturday is missing.
    moved = times("30 23 * * *", "2027-03-27 22:00", 2, ZoneInfo("America/Nuuk"))
    assert moved == ["03-28 00:30-01", "03-28 23:30-01"]


@pytest.mark.parametrize("zone", ["Europe/Prague", "Australia/Lord_Howe", "Antarctica/Troll"])
def test_every_hour_agrees_with_a_walk_over_all_minutes(zone):
    place, dice = ZoneInfo(zone), random.Random(zone)  # noqa: S311  # test data
    begin = datetime(2027, 1, 1, tzinfo=UTC)
    hours = [begin + timedelta(hours=n) for n in range(365 * 24)]
    offsets = [hour.astimezone(place).utcoffset() for hour in hours]
    changes = [h for h, a, b in zip(hours[1:], offsets, offsets[1:], strict=False) if a != b]
    assert len(changes) == 2
    for change in changes:
        for expression in ("*/15 * * * *", "7 * * * *", "0,30 * */2 * *", "* * * * sun"):
            cron = parse(expression)
            start = at = change + timedelta(minutes=dice.randint(-300, 180))
            while True:
                at += timedelta(minutes=1)
                wall = at.astimezone(place)
                if wall.minute in cron.minutes and cron.has(wall.date()):
                    break
            assert next_time(cron, place, start) == at, (expression, start)


@pytest.mark.parametrize(
    "expression",
    ["", "0 3 * *", "0 3 * * * *", "@daily", "60 * * * *", "* 24 * * *", "0 0 0 * *", "0 0 * 13 *",
     "0 0 * * 8", "0 0 * * mo", "5/10 * * * *", "*/0 * * * *", "30-10 * * * *", "1,,2 * * * *",
     "-1 * * * *", "0 0 * * *;", "¹ * * * *", None, 5],
)  # fmt: skip
def test_a_wrong_expression_is_rejected(expression):
    with pytest.raises(InvalidInput, match="cron expression"):
        parse(expression)


# ---------------------------------------------------------------- in the database


async def tasks(client, state: str | None = None) -> list:
    return [t for t in await client.list_tasks() if state is None or t.state == state]


def soon():
    """Each next time is in a moment, so that a test need not wait for a full minute."""
    return patch.object(schedule, "next_time", lambda _cron, _zone, at: at + timedelta(seconds=0.3))


async def test_a_deployment_that_changes_nothing_changes_nothing(client):
    for _ in range(2):
        await client.set_schedule("nightly", FAR, sleep_task, In(n=1), timezone="Europe/Prague")
    await client.set_schedule("nightly", "0  3 1 1 *", sleep_task, {"n": 1}, timezone=PRAGUE.key)
    (one,) = await tasks(client)
    row = await client.get_task(one.id)
    assert row.state is State.QUEUED
    local = row.run_at.astimezone(PRAGUE)
    assert (local.month, local.day, local.hour, local.minute) == (1, 1, 3, 0)
    assert row.input["n"] == 1


async def test_new_values_replace_the_waiting_task(client):
    await client.set_schedule("nightly", FAR, sleep_task, In(n=1), retries=1)
    await client.set_schedule("nightly", "0 4 2 1 *", sleep_task, In(n=2), priority=3, metadata="x")
    new, old = [await client.get_task(t.id) for t in await tasks(client)]
    assert old.state is State.CANCELLED
    assert (new.state, new.run_at.hour, new.priority, new.metadata) == ("queued", 4, 3, "x")
    assert (new.input["n"], new.max_attempts) == (2, 1)
    # Its event comes to a worker, which plans nothing for it.
    async with running(Worker(client, [sleep_task])):
        await wait_until(lambda: no_events(client))
    assert [t.state for t in await tasks(client)] == ["queued", "cancelled"]


async def no_events(client) -> bool:
    return not any(w.events for w in (await client.stats()).workflows)


async def test_deployments_at_the_same_time_plan_one_task(client):
    async def deploy(n: int) -> None:
        await client.set_schedule("nightly", FAR, sleep_task, In(n=n % 2))

    await asyncio.gather(*(deploy(n) for n in range(8)))
    assert len(await tasks(client, "queued")) == 1


async def test_each_end_plans_the_next_task(client):
    """After a success and after an error, one at a time."""

    async def three_of_each() -> bool:
        found = [(t.type, t.state) for t in await tasks(client)]
        assert sum(name == "sleep" and state in ("queued", "running") for name, state in found) <= 1
        return min(found.count(("sleep", "succeeded")), found.count(("fail", "failed"))) >= 3

    with soon():
        await client.set_schedule("good", "* * * * *", sleep_task, In())
        await client.set_schedule("bad", "* * * * *", fail_task, In())
        async with running(Worker(client, [sleep_task, fail_task])):
            await wait_until(three_of_each, timeout=30)


async def planned(client, number: int) -> bool:
    return len(await tasks(client)) == number


async def due(client) -> int:
    """The task of the only schedule is due, and nobody has started it."""
    with soon():
        await client.set_schedule("nightly", FAR, sleep_task, In(n=1))
    await asyncio.sleep(0.5)
    (row,) = await tasks(client)
    return row.id


async def test_a_late_start_makes_up_for_nothing(client):
    """No worker for a while: the task starts once, and the next time is in the future."""
    await due(client)
    async with running(Worker(client, [sleep_task])):
        await wait_until(lambda: planned(client, 2))
    new, old = await tasks(client)
    assert (new.state, old.state) == ("queued", "succeeded")
    assert (await client.get_task(new.id)).run_at > datetime.now(UTC)


async def test_new_values_replace_a_due_task_that_no_worker_can_start(client):
    """Else the schedule would wait for ever, for example after a new name of the type."""
    old = await due(client)
    for _ in range(2):  # the second deployment changes nothing
        await client.set_schedule("nightly", FAR, progress_task, In(n=2))
    assert (await client.get_task(old)).state is State.CANCELLED
    async with running(Worker(client, [progress_task])):
        await wait_until(lambda: planned(client, 3))
    later, now, _ = [await client.get_task(t.id) for t in await tasks(client)]
    assert (now.type, now.state, now.input["n"]) == ("progress", "succeeded", 2)
    assert (later.state, later.run_at > datetime.now(UTC)) == ("queued", True)


async def test_new_values_let_a_running_task_go_on(client, conn):
    old = await due(client)
    await client.store.publish_types(conn, [sleep_task.spec])
    (row,) = (await client.store.claim(conn, ["sleep"], "w", 600, 1, token=CLAIM_TOKEN)).tasks
    await client.set_schedule("nightly", "0 5 1 1 *", sleep_task, In(n=2))
    await client.set_schedule("nightly", "0 6 1 1 *", sleep_task, In(n=2))
    assert (await client.get_task(old)).state is State.RUNNING
    assert await settle(client, conn, row, "succeed", "{}") is State.SUCCEEDED
    async with running(Worker(client, [progress_task])):
        await wait_until(lambda: planned(client, 2))
    (new,) = await tasks(client, "queued")
    row = await client.get_task(new.id)
    assert (row.run_at.hour, row.input["n"], row.cancel_requested_at) == (6, 2, None)


async def test_a_removed_schedule_comes_back_after_its_task(client):
    """Removed and set again in the last second: still one task at a time."""
    old = await due(client)
    await client.remove_schedule("nightly")
    await client.remove_schedule("nightly")
    await client.set_schedule("nightly", FAR, sleep_task, In(n=2))
    assert [(t.id, t.state) for t in await tasks(client)] == [(old, "cancelled")]
    async with running(Worker(client, [fail_task])):
        await wait_until(lambda: planned(client, 2))
        await client.remove_schedule("nightly")
        assert [t.state for t in await tasks(client)] == ["cancelled", "cancelled"]
        await wait_until(lambda: no_events(client))
    (run,) = await client.list_runs(workflow="fronta.schedule")
    assert run.state == {}


async def test_an_impossible_time_does_not_stop_a_schedule(client):
    await due(client)
    with pytest.raises(InvalidInput, match="never comes"):
        await client.set_schedule("nightly", "0 0 30 2 *", sleep_task, In(n=1))
    async with running(Worker(client, [sleep_task])):
        await wait_until(lambda: planned(client, 2))


async def test_equal_values_of_other_types_are_a_change(client):
    class Flexible(BaseModel):
        value: bool | int | float

    @task("flexible", input=Flexible)
    async def flexible(ctx, input) -> None: ...

    for value in (1, True, 2.5, 1e20):
        await client.set_schedule("nightly", FAR, flexible, {"value": value})
        await client.set_schedule("nightly", FAR, flexible, {"value": value})
        (one,) = await tasks(client, "queued")
        found = (await client.get_task(one.id)).input["value"]
        assert (found, type(found) is bool) == (value, value is True)
    assert len(await tasks(client)) == 4


async def test_until_idle_waits_for_the_next_task(client):
    """A worker that ended before would leave the schedule without a task."""
    with soon():
        await client.set_schedule("nightly", FAR, sleep_task, In())
    work = asyncio.create_task(Worker(client, [sleep_task]).run(until_idle=True))
    await wait_until(lambda: planned(client, 2))
    assert not work.done()
    await client.remove_schedule("nightly")
    assert await asyncio.wait_for(work, 20) == 0


async def test_any_worker_plans_the_next_task(client):
    """The worker of the task can be gone when it ends, and another one does not know its type."""
    await client.set_schedule("nightly", FAR, sleep_task, In(n=7), limit_key="k")
    (first,) = await tasks(client)
    await client.cancel(first.id)
    async with running(Worker(client, [fail_task])):
        await wait_until(lambda: planned(client, 2))
    (new,) = await tasks(client, "queued")
    row = await client.get_task(new.id)
    assert (row.type, row.input["n"], row.limit_key) == ("sleep", 7, "k")


async def test_the_jitter_delays_each_start(client):
    night = datetime(datetime.now(UTC).year + 1, 1, 1, 3, tzinfo=UTC)

    async def delays() -> set[float]:
        rows = [await client.get_task(t.id) for t in await tasks(client, "queued")]
        return {(row.run_at - night).total_seconds() for row in rows}

    async def deploy(jitter) -> None:
        for name in "abcdef":
            await client.set_schedule(name, FAR, sleep_task, In(), jitter=jitter)

    await deploy(600)
    first = await delays()
    assert len(first) > 1
    assert all(0 <= delay <= 600 for delay in first)
    await deploy(timedelta(minutes=10))  # the same: nobody throws the dice again
    assert await delays() == first
    await deploy(0)
    assert await delays() == {0}
    for wrong in (-1, float("nan"), timedelta(days=2)):
        with pytest.raises(InvalidInput, match="jitter"):
            await client.set_schedule("a", FAR, sleep_task, In(), jitter=wrong)


async def test_an_early_end_does_not_repeat_the_time(client):
    """An operator cancels the task within the jitter, before or after the time of the cron."""
    await client.set_schedule("nightly", FAR, sleep_task, In(), jitter=3600)
    (first,) = await tasks(client)
    await client.cancel(first.id)
    async with running(Worker(client, [sleep_task])):
        await wait_until(lambda: planned(client, 2))
    new, old = [(await client.get_task(t.id)).run_at for t in await tasks(client)]
    assert new.year == old.year + 1


async def test_new_values_during_the_jitter_keep_the_start(client):
    """The time of the cron has passed, the task still waits: the change must not skip this time."""
    with soon(), patch.object(schedule.random, "uniform", lambda _low, high: high):
        await client.set_schedule("nightly", FAR, sleep_task, In(n=1), jitter=3600)
    await asyncio.sleep(0.5)
    (old,) = [await client.get_task(t.id) for t in await tasks(client)]
    for n in (2, 3):
        await client.set_schedule("nightly", FAR, sleep_task, In(n=n), jitter=3600)
    async with running(Worker(client, [sleep_task])):
        await wait_until(lambda: planned(client, 2))
    (new,) = [await client.get_task(t.id) for t in await tasks(client, "queued")]
    assert (new.run_at, new.input["n"]) == (old.run_at, 3)


async def test_a_removed_schedule_can_come_back(client):
    await client.remove_schedule("nightly")  # there is none
    await client.set_schedule("nightly", FAR, sleep_task, In())
    await client.remove_schedule("nightly")
    assert [t.state for t in await tasks(client)] == ["cancelled"]
    await client.set_schedule("nightly", FAR, sleep_task, In())
    assert [t.state for t in await tasks(client)] == ["queued", "cancelled"]


async def test_an_operator_cancels_the_run_of_a_schedule(client):
    await client.set_schedule("nightly", FAR, sleep_task, In())
    (run,) = await client.list_runs(workflow="fronta.schedule")
    assert (run.key, run.state["cron"], run.state["task"]) == ("nightly", FAR, "sleep")
    for _ in range(2):
        await client.cancel_run(run.id)
    assert [t.state for t in await tasks(client)] == ["cancelled"]
    await client.set_schedule("nightly", FAR, sleep_task, In())  # the next deployment
    assert len(await tasks(client, "queued")) == 1


async def test_the_purge_keeps_a_schedule(client, conn):
    await client.set_schedule("nightly", FAR, sleep_task, In())
    await client.store.purge_runs(conn, 0, 0, 100)
    assert len(await client.list_runs(workflow="fronta.schedule")) == 1
    await client.remove_schedule("nightly")
    await client.store.purge_runs(conn, 0, 0, 100)


async def test_wrong_values_change_nothing(client):
    await client.set_schedule("nightly", FAR, sleep_task, In())
    for cron, zone, error in [
        ("0 3 * *", "UTC", "5 fields"),
        ("0 0 30 2 *", "UTC", "never comes"),
        (FAR, "Europe/Atlantis", "tzdata"),
        (FAR, "../etc/passwd", "tzdata"),
    ]:
        with pytest.raises(InvalidInput, match=error):
            await client.set_schedule("nightly", cron, sleep_task, In(), timezone=zone)
    with pytest.raises(ValidationError):
        await client.set_schedule("nightly", FAR, sleep_task, {"n": "many"})
    with pytest.raises(StateTooLarge):
        await client.set_schedule("nightly", FAR, sleep_task, In(key="x" * 70_000))
    assert [t.state for t in await tasks(client)] == ["queued"]


async def test_the_retries_of_the_type_count(client):
    @task("steady", input=In, retries=4)
    async def steady(ctx, input) -> None: ...

    await client.set_schedule("a", FAR, steady, In())
    await client.set_schedule("b", FAR, steady, In(), retries=0)
    rows = [await client.get_task(t.id) for t in await tasks(client)]
    assert [row.max_attempts for row in rows] == [1, 5]


def test_the_name_of_the_workflow_is_taken():
    class Mine:
        name = "fronta.schedule"

        async def on_events(self, run, events) -> None: ...

    with pytest.raises(ConfigurationError, match="duplicate workflow"):
        Worker(Client(), [], workflows=[Mine()])
