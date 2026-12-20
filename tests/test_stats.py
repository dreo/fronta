"""`stats()`: what holds the tasks of a type, and what else an operator must see."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fronta import Reason, Waiting, task
from fronta.model import Completion
from tests.test_operators import run_cli
from tests.workers import In, sleep_task

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fronta import Client


@task("a", input=In, limit="l")
async def a(ctx, inp):
    del ctx, inp


@task("b", input=In, limit="l")
async def b(ctx, inp):
    del ctx, inp


class Gate:
    async def on_events(self, run, events) -> None: ...

    async def decide_start(self, run, task) -> None: ...


SLOW = {"rate": 1, "per": timedelta(hours=1)}


@dataclass
class Look:
    """Tasks of `a` are due, and `b` shares its limit. What does `stats()` say about `a`?"""

    waiting: Waiting | None
    limit: dict[str, object] | None
    others: Sequence[str | None] = ()
    """The limit keys of the running tasks of `b`."""
    keys: Sequence[str | None] = (None,)
    """The limit keys of the due tasks of `a`."""
    due_s: int = 300
    started_s: int | None = None
    """A task of `a` started so long ago; `ended`: and ended."""
    ended: bool = False
    gated: bool = False
    """The due tasks need the workflow `Gate`."""


LOOKS = {
    "nobody takes them": Look(Waiting.NO_STARTS, {}),
    "they are new": Look(None, {}, due_s=20),
    "the limit has a free place": Look(Waiting.NO_STARTS, {"running": 2}, [None]),
    "the limit is full": Look(Waiting.PARALLEL_LIMIT, {"running": 1}, [None]),
    "the limit has a free place, but they start": Look(None, {"running": 3}, [None], started_s=20),
    "they start and end": Look(None, {"running": 2}, [None], started_s=20, ended=True),
    "one runs for long, none starts": Look(Waiting.NO_STARTS, {"running": 2}, started_s=200),
    "the last one is long ago": Look(Waiting.NO_STARTS, {}, started_s=200, ended=True),
    "the rate permits one more": Look(Waiting.NO_STARTS, {**SLOW, "burst": 2}, [None]),
    "the rate is used": Look(Waiting.RATE_LIMIT, {**SLOW, "burst": 1}, [None]),
    "their key is full": Look(Waiting.KEY_LIMIT, {"running_per_key": 1}, ["x"], ["x", "x"]),
    "another key is free": Look(Waiting.NO_STARTS, {"running_per_key": 1}, ["x"], ["x", "y"]),
    "no limit is set": Look(Waiting.LIMIT_NOT_SET, None),
    "they need a workflow": Look(Waiting.WORKFLOW, {}, gated=True),
    "they need a workflow, others start": Look(Waiting.WORKFLOW, {}, gated=True, started_s=20),
}


@pytest.mark.parametrize("look", LOOKS.values(), ids=LOOKS)
async def test_stats_says_why_no_task_of_a_type_starts(client, conn, dsn, look):
    if look.gated and dsn.startswith("sqlite"):
        pytest.skip("SQLite has no workflow runs yet")
    store = client.store
    await store.publish_types(conn, [a.spec, b.spec])
    if look.limit is not None:
        await client.set_limit("l", **look.limit)
    if look.started_s is not None:
        await client.enqueue(a, In())
        [row] = (await store.claim(conn, ["a"], "w", 600, 1)).tasks
        if look.ended:
            await store.complete(conn, [Completion(row.id, row.token, "succeed", data="null")])
        await _back(conn, "started_at", look.started_s)
    for key in look.others:
        await client.enqueue(b, In(), limit_key=key)
    claimed = await store.claim(conn, ["b"], "w", 600, 10)
    assert len(claimed.tasks) == len(look.others)
    if look.gated:
        async with client.run(Gate(), "run") as run:
            await run.enqueue(a, In())
    else:
        await client.enqueue_many(a, [In() for _ in look.keys], limit_key=list(look.keys))
    if set(look.keys) == {"x"}:  # a worker that has the type saw that the key is full
        assert not (await store.claim(conn, ["a"], "w", 600, 10)).tasks
    await _back(conn, "run_at", look.due_s)
    [now, _] = (await client.stats()).types
    assert (now.type, now.queued_due, now.waiting) == ("a", len(look.keys), look.waiting)
    assert now.workflow == ("Gate" if look.gated else None)


async def _back(conn, column: str, seconds: int) -> None:
    await conn.execute(
        f"UPDATE fronta.tasks SET {column} = now() - make_interval(secs => %s)"  # noqa: S608
        f" WHERE type = 'a' AND {column} IS NOT NULL",
        (seconds,),
    )


async def test_tasks_of_a_type_that_nobody_has_published_are_visible(client, dsn):
    task_id = await client.enqueue(a, In(), limit_key="x")
    assert (await client.get_task(task_id)).waiting is Waiting.NOT_PUBLISHED
    [now] = (await client.stats()).types
    assert (now.type, now.queued_due, now.waiting) == ("a", 1, Waiting.NOT_PUBLISHED)
    _, text = await run_cli(dsn, "stats")
    assert "not_published" in text


async def test_stats_has_the_last_failures_also_of_old_tasks(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    ids = [await client.enqueue(sleep_task, In()) for _ in range(7)]
    rows = (await client.store.claim(conn, ["sleep"], "w", 600, 7)).tasks
    for row in rows:
        await client.store.complete(conn, [Completion(row.id, row.token, "fail", Reason.TIMEOUT)])
    await conn.execute("UPDATE fronta.tasks SET finished_at = now() - interval '1 hour'")
    now = await client.stats()
    assert (now.recent_failures, [f.id for f in now.last_failures]) == (0, ids[:1:-1])
    await client.requeue(ids[0])
    [row] = (await client.store.claim(conn, ["sleep"], "w", 600, 1)).tasks
    await client.store.complete(conn, [Completion(row.id, row.token, "fail", Reason.TIMEOUT)])
    now = await client.stats()
    assert now.recent_failures == 1
    last = now.last_failures[0]
    assert (last.id, last.type, last.reason, last.attempt) == (ids[0], "sleep", "timeout", 2)
    assert [f.id for f in now.last_failures[1:]] == ids[:2:-1]
    _, text = await run_cli(dsn, "stats")
    assert f"failed in the last 15 minutes: 1; the last one: {ids[0]} sleep, timeout, " in text


async def test_the_cli_shows_how_many_due_tasks_wait_for_their_key(client, conn, dsn):
    await client.store.publish_types(conn, [a.spec])
    await client.set_limit("l", running_per_key=1)
    await client.enqueue_many(a, [In()] * 3, limit_key="x")
    for _ in range(2):
        await client.store.claim(conn, ["a"], "w", 600, 10)
    _, text = await run_cli(dsn, "stats")
    assert "2 (2 parked)" in text


async def test_the_pauses_and_the_reasons_come_from_one_moment(client: Client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    stop = asyncio.Event()

    async def toggle() -> None:
        while not stop.is_set():
            await client.pause(task="sleep")
            await client.resume(task="sleep")

    toggling = asyncio.create_task(toggle())
    seen = set()
    for _ in range(300):
        now = await client.stats()
        seen.add((now.types[0].waiting, len(now.pauses)))
    stop.set()
    await toggling
    assert seen == {(None, 0), (Waiting.PAUSED, 1)}
