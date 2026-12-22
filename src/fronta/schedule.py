"""Schedules: a task at the times of a cron expression.

A schedule is a run of the workflow `Schedules`, which every worker has. Its next task always waits
in the queue with its `run_at`. So all workers can start it, and one that comes late starts it once.
The end of the task plans the next one.
"""

from __future__ import annotations

import random
import re
import zoneinfo
from datetime import UTC, date, datetime, time, timedelta
from itertools import product
from typing import TYPE_CHECKING, Any, NamedTuple

from fronta import codec
from fronta.errors import InvalidInput, StateTooLarge
from fronta.model import NewTask, State

if TYPE_CHECKING:
    from fronta.client import Client
    from fronta.model import RunEvent
    from fronta.workflow import Run

_MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
_WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]
_MOST_DAYS = 366 * 40
"""29 February can be a certain weekday only every 28 years, and around 2100 every 40."""
_CLOCKS_DIFFER = timedelta(seconds=5)
_MAX_JITTER_S = 86400


class Cron(NamedTuple):
    """The five fields of an expression, as `crontab(5)` describes them."""

    minutes: list[int]
    hours: list[int]
    days: list[int]
    months: list[int]
    weekdays: list[int]  # 0 = Sunday
    either: bool
    """Both kinds of days are restricted: then one of them is enough."""

    def has(self, day: date) -> bool:
        in_month, in_week = day.day in self.days, day.isoweekday() % 7 in self.weekdays
        return day.month in self.months and (
            in_month or in_week if self.either else in_month and in_week
        )


def parse(expression: str) -> Cron:
    fields = expression.split() if isinstance(expression, str) else []
    if len(fields) != 5:  # noqa: PLR2004
        msg = f"a cron expression has 5 fields (minute hour day month weekday), got {expression!r}"
        raise InvalidInput(msg)
    minute, hour, day, month, weekday = fields
    try:
        return Cron(
            _values(minute, 0, 59),
            _values(hour, 0, 23),
            _values(day, 1, 31),
            _values(month, 1, 12, _MONTHS),
            sorted({n % 7 for n in _values(weekday, 0, 7, _WEEKDAYS)}),
            either=not day.startswith("*") and not weekday.startswith("*"),
        )
    except ValueError as exc:
        msg = f"wrong cron expression {expression!r}: {exc}"
        raise InvalidInput(msg) from None


def _values(field: str, low: int, high: int, names: list[str] | None = None) -> list[int]:
    """The values of one field: `*`, `5`, `1-5`, `*/15`, `8-18/2`, and lists of them with commas."""

    def number(text: str) -> int:
        if names and text.lower() in names:
            return low + names.index(text.lower())
        value = int(text) if re.fullmatch("[0-9]{1,2}", text) else -1
        if not low <= value <= high:
            msg = f"{text!r} is not between {low} and {high}"
            raise ValueError(msg)
        return value

    values: set[int] = set()
    for part in field.split(","):
        found = re.fullmatch(r"(?:(\*)|(\w+)(?:-(\w+))?)(?:/([0-9]{1,2}))?", part)
        if found is None:
            msg = f"{part!r} is no value, range or step"
            raise ValueError(msg)
        every, first, last, step = found.groups()
        begin, end = (low, high) if every else (number(first), number(last or first))
        if begin > end or step == "0" or (step and not every and not last):
            msg = f"{part!r} is empty, or has a step without a range"
            raise ValueError(msg)
        values.update(range(begin, end + 1, int(step or 1)))
    return sorted(values)


def next_time(cron: Cron, zone: zoneinfo.ZoneInfo, after: datetime) -> datetime | None:
    """The first time after `after`, in UTC. None: there is none in the next 40 years.

    When the clocks change, a time that the day does not have moves by the change (02:30 becomes
    03:30), and one that comes twice counts once. But an expression for every hour goes by the real
    time, so `*/15 * * * *` has no pause and no double start.
    """
    today = after.astimezone(zone).date()
    for number in range(-1, _MOST_DAYS):  # a time of yesterday can have moved to today
        day = today + timedelta(days=number)
        if not cron.has(day):
            continue
        if len(cron.hours) == 24:  # noqa: PLR2004
            found = _by_real_time(cron, zone, day, after)
        else:
            walls = (datetime.combine(day, time(*at)) for at in product(cron.hours, cron.minutes))
            times = (wall.replace(tzinfo=zone).astimezone(UTC) for wall in walls)
            found = min((at for at in times if at > after), default=None)
        if found is not None:
            return found
    return None


def _by_real_time(
    cron: Cron, zone: zoneinfo.ZoneInfo, day: date, after: datetime
) -> datetime | None:
    minute = timedelta(minutes=1)
    midnight = datetime.combine(day, time(), tzinfo=zone).astimezone(UTC)
    at = max(midnight, after.replace(second=0, microsecond=0) + minute)
    while (wall := at.astimezone(zone)).date() == day:
        if wall.minute in cron.minutes:
            return at
        at += minute
    return None


class Schedules:
    """`Client.set_schedule`. The state of a run is the plan, and `_PRESENT` about its task."""

    name = "fronta.schedule"

    async def on_events(self, run: Run, events: list[RunEvent]) -> None:
        for event in events:
            if event.id == run.state.get("task_id"):
                await self._ended(run, event)

    async def _ended(self, run: Run, event: RunEvent) -> None:
        last = datetime.fromisoformat(run.state["next"])
        if "cron" not in run.state:
            run.state = {}  # the schedule was removed
        elif run.state.pop("replaced", False) and event.state == State.CANCELLED:
            await _add(run, last)
        else:
            # The clock of this worker can be behind the one of the database, which starts tasks.
            await _plan(run, max(last, datetime.now(UTC)))


_PRESENT = ("next", "task_id", "replaced")
"""Its time without the jitter, its id, and whether new values have cancelled it after that time."""


def _next(plan: dict[str, Any], after: datetime) -> datetime:
    at = next_time(parse(plan["cron"]), _zone(plan["timezone"]), after)
    if at is None:
        msg = f"the time of the cron expression {plan['cron']!r} never comes"
        raise InvalidInput(msg)
    return at


async def _plan(run: Run, after: datetime) -> None:
    await _add(run, _next(run.state, after), run.state["jitter_s"])


async def _add(run: Run, at: datetime, jitter_s: float = 0) -> None:
    plan = run.state
    task = NewTask(
        plan["task"],
        plan["input"],
        retries=plan["retries"],
        priority=plan["priority"],
        run_at=at + timedelta(seconds=random.uniform(0, jitter_s)),  # noqa: S311
        limit_key=plan["limit_key"],
        metadata_json=plan["metadata"],
    )
    await run._check_open()
    plan["next"], plan["task_id"] = at.isoformat(), await run._tx._add(task, run)


async def set_schedule(  # noqa: PLR0913  # the parts of a schedule
    client: Client, name: str, task: NewTask, *, cron: str, timezone: str, jitter_s: float
) -> None:
    """`Client.set_schedule`."""
    parse(cron)
    if not 0 <= jitter_s <= _MAX_JITTER_S:
        msg = f"jitter must be between 0 and 1 day, got {jitter_s:g} s"
        raise InvalidInput(msg)
    plan = {
        "cron": " ".join(cron.split()),
        "timezone": timezone,
        "jitter_s": jitter_s,
        "task": task.type,
        # As text: PostgreSQL changes the form of numbers, and for Python, 1 and True are equal.
        "input": task.input_json,
        "retries": task.retries,
        "priority": task.priority,
        "limit_key": task.limit_key,
        "metadata": task.metadata_json,
    }
    _next(plan, datetime.now(UTC))
    later = {"next": "9999-12-31T23:59:59+00:00", "task_id": 2**63 - 1, "replaced": True}
    try:  # now, and not when a longer id does not fit any more
        codec.encode_capped(plan | later, client.settings.run_state_cap, f"schedule {name!r}")
    except codec.OverCap as exc:
        raise StateTooLarge(str(exc)) from exc
    await _change(client, name, plan)


async def remove_schedule(client: Client, name: str) -> None:
    """`Client.remove_schedule`."""
    await _change(client, name, {})


async def cancel(run: Run) -> None:
    """`Client.cancel_run`: remove the schedule and cancel its task, also one that runs."""
    run.state = {key: run.state[key] for key in _PRESENT if key in run.state}
    if run.state:
        await run.cancel_task(run.state["task_id"])


async def _change(client: Client, name: str, plan: dict[str, Any]) -> None:
    async with client.run(Schedules(), name) as run:
        present: dict[str, Any] = {key: run.state[key] for key in _PRESENT if key in run.state}
        if run.state == plan | present and (present or not plan):
            return
        now = datetime.now(UTC)
        waits = present and "replaced" not in present
        if waits and datetime.fromisoformat(present["next"]) > now + _CLOCKS_DIFFER:
            await run.cancel_task(present["task_id"])
            present = {}
        run.state = plan | present
        if present:
            # It is due. If it runs or has ended, its end plans the next one, so there is one at a
            # time. If it waits, perhaps for ever for a worker with its type, its cancel does it.
            row = await client.store.get_task(run._tx.conn, present["task_id"])
            if row is not None and row.state is State.QUEUED:
                run.state |= {"next": row.run_at.isoformat(), "replaced": True}
                await run.cancel_task(row.id)
        elif plan:
            await _plan(run, now)


def _zone(name: str) -> zoneinfo.ZoneInfo:
    try:
        return zoneinfo.ZoneInfo(name)
    except (zoneinfo.ZoneInfoNotFoundError, ValueError, TypeError, OSError):
        msg = f"unknown time zone {name!r}; this system may need the package `tzdata`"
        raise InvalidInput(msg) from None
