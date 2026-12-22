"""Workflow runs on SQLite, where the whole file has one write lock.

Workflow code of a worker takes it only for its first write. So the code can be called again for the
same events, and these tests say when, with which values, and that nobody waits for slow code.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import sqlite3
from collections import Counter

import aiosqlite
import pytest
import pytest_asyncio

from fronta import (
    CancelNeedsFronta,
    Client,
    ConfigurationError,
    Settings,
    TaskNotFound,
    Worker,
    sqlite_runs,
)
from tests.conftest import FAST, running, running_all, wait_until
from tests.workers import In, sleep_task


@pytest_asyncio.fixture
async def client(sqlite_dsn):
    async with Client(settings=Settings(dsn=sqlite_dsn, **FAST)) as client:
        async with client.transaction() as tx:
            await tx.conn.execute("CREATE TABLE ledger (run TEXT, task INTEGER)")
        yield client


async def _ledger(client):
    async with client.transaction() as tx:
        return await (await tx.conn.execute("SELECT run, task FROM ledger")).fetchall()


class Seen:
    """Counts its events in `run.state`, after `work()`."""

    name = "Seen"

    def __init__(self, work=None):
        self.work = work
        self.calls = []

    async def on_events(self, run, events):
        self.calls.append((run.id, dict(run.state), [event.id for event in events]))
        if self.work is not None:
            await self.work(run, len(self.calls))
        run.state["seen"] = run.state.get("seen", 0) + len(events)


async def _add(client, workflow, run, *inputs):
    async with client.run(workflow, run) as opened:
        return [await opened.enqueue(sleep_task, inp) for inp in inputs]


def _seen(client, count, **more):
    async def seen():
        rows = await client.list_runs()
        return all(r.state.items() >= {"seen": count, **more}.items() for r in rows)

    return wait_until(seen, timeout=15)


# ------------------------------------------------------------------ the code is called again


async def test_a_changed_run_calls_the_code_again_with_the_new_values(client, caplog):
    """Nothing of the first call stays, and it is no failure."""
    caplog.set_level(logging.DEBUG, logger="fronta.worker")

    inside, changed = asyncio.Event(), asyncio.Event()

    async def work(run, call):
        run.state["call"] = call
        inside.set()
        await changed.wait()
        await run.conn.execute("INSERT INTO ledger VALUES (?, ?)", (run.id, call))
        if call < 3:
            await run.enqueue(sleep_task, In(n=call))

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        (task_id,) = await _add(client, workflow, "a", In())
        await _approve(client, workflow, inside, changed)
        await _seen(client, 2, approved=True, call=3)
    assert workflow.calls[:2] == [("a", {}, [task_id]), ("a", {"approved": True}, [task_id])]
    assert [call for _, call in await _ledger(client)] == [2, 3]
    assert len(await client.list_tasks()) == 2
    (row,) = await client.list_runs()
    assert (row.failures, row.error) == (0, None)
    again = [r for r in caplog.records if "called again" in r.message]
    assert [r.levelname for r in again] == ["DEBUG"]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def _approve(client, workflow, inside, changed):
    """The application opens the run while workflow code works on it."""
    async with asyncio.timeout(10):
        await inside.wait()
    async with client.run(workflow, "a") as run:
        run.state["approved"] = True
    changed.set()


async def test_until_idle_waits_for_code_that_is_called_again(client):
    """A call in vain is neither the end of the work nor an error."""

    calls: asyncio.Queue[int] = asyncio.Queue()

    async def work(_run, call):
        calls.put_nowait(call)
        await asyncio.sleep(0.5)  # the worker looks meanwhile if it is idle

    async def change():
        while (call := await calls.get()) <= 3:
            async with client.run(workflow, "a") as run:
                run.state["changes"] = call

    workflow = Seen(work)
    await _add(client, workflow, "a", In())
    async with asyncio.timeout(20), asyncio.TaskGroup() as group:
        group.create_task(change())
        assert await Worker(client, [sleep_task], workflows=[workflow]).run(until_idle=True) == 0
    (row,) = await client.list_runs()
    assert (row.state, row.failures, len(workflow.calls)) == ({"changes": 3, "seen": 1}, 0, 4)


@pytest.mark.parametrize("how", ["caught", "in a group"])
async def test_code_cannot_lose_the_news_that_its_run_has_changed(client, how):
    inside, changed = asyncio.Event(), asyncio.Event()

    async def work(run, _call):
        inside.set()
        await changed.wait()
        if how == "caught":
            with contextlib.suppress(Exception):
                await run.enqueue(sleep_task, In())
            with contextlib.suppress(Exception):
                await run.conn.execute("INSERT INTO ledger VALUES ('a', 1)")
        else:
            async with asyncio.TaskGroup() as group:
                for _ in range(3):
                    group.create_task(run.enqueue(sleep_task, In()))
        await run.cancel()

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())
        await _approve(client, workflow, inside, changed)
        await _seen(client, 1, approved=True)
    assert len(workflow.calls) == 2
    assert (await client.list_runs())[0].failures == 0
    assert len(await client.list_tasks()) == (2 if how == "caught" else 4)
    assert len(await _ledger(client)) == (how == "caught")


async def test_one_worker_calls_the_code_once_for_each_event(client):
    """Deliveries and decisions of one run take turns, as on PostgreSQL."""
    inside, most = Counter(), Counter()

    class Slow(Seen):
        async def visit(self, run):
            inside[run.id] += 1
            most[run.id] = max(most[run.id], inside[run.id])
            await asyncio.sleep(0.01)
            inside[run.id] -= 1

        async def on_events(self, run, events):
            await super().on_events(run, events)
            await self.visit(run)

        async def decide_start(self, run, task):
            asked.append(task.id)
            run.state["asked"] = run.state.get("asked", 0) + 1
            await self.visit(run)

    workflow, asked = Slow(), []
    ids = []
    for key in "abc":
        ids += await _add(client, workflow, key, *[In(n=n) for n in range(20)])
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _seen(client, 20, asked=20)
    heard = [task_id for _, _, events in workflow.calls for task_id in events]
    assert sorted(heard) == sorted(asked) == sorted(ids)
    assert set(most.values()) == {1}


async def test_a_run_that_changes_all_the_time_goes_on(client):
    """The application opens it more often than the code can answer."""
    stop = asyncio.Event()
    workflow = Seen(lambda _run, _call: asyncio.sleep(0.2))

    async def change():
        while not stop.is_set():
            async with other.run(workflow, "hot") as run:
                run.state["changes"] = run.state.get("changes", 0) + 1
            await asyncio.sleep(0.02)

    async with Client(settings=client.settings) as other, asyncio.TaskGroup() as group:
        await _add(client, workflow, "hot", In())
        async with running(Worker(client, [sleep_task], workflows=[workflow])):
            group.create_task(change())
            try:
                for n in (1, 2, 3):
                    await _seen(client, n)
                    await _add(other, workflow, "hot", In())
            finally:
                stop.set()
    vain = len(workflow.calls) - 3
    assert 0 < vain <= 3 * sqlite_runs._VAIN_CALLS
    assert (await client.list_runs())[0].failures == 0


# ------------------------------------------------------------------ slow code


async def test_slow_code_holds_up_nobody_before_its_first_write(client):
    """It runs for longer than a lease, and more code than one client can have connections."""

    async def work(run, call):
        await asyncio.sleep(1.5 * FAST["lease_s"])
        await run.enqueue(sleep_task, In(n=-1)) if call <= 4 else None

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        for key in "abcd":
            await _add(client, workflow, key, In())
        await wait_until(lambda: asyncio.sleep(0, len(workflow.calls) == 4))
        clock = asyncio.get_running_loop().time
        long = await client.enqueue(sleep_task, In(sleep_s=1.2 * FAST["lease_s"]), retries=1)
        waits = []
        while len(workflow.calls) == 4 and (await client.get_task(long)).state != "succeeded":
            began = clock()
            await client.enqueue(sleep_task, In())
            waits.append(clock() - began)
            await asyncio.sleep(0.05)
        await _seen(client, 2)
    assert (await client.get_task(long)).attempt == 1
    assert max(waits) < 1


async def test_code_that_keeps_the_write_lock_is_stopped(client):
    """The lease of a running task survives it, and other runs do not fail because they wait."""

    async def work(run, _call):
        await run.enqueue(sleep_task, In())
        if run.id == "bad":
            await asyncio.sleep(60)
        await run.cancel()

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        long = await client.enqueue(sleep_task, In(sleep_s=2 * FAST["lease_s"]), retries=1)
        for key in ("bad", "good 1", "good 2"):
            await _add(client, workflow, key, In())

        async def failed_twice():
            rows = {r.key: r for r in await client.list_runs()}
            return rows["bad"].failures >= 2 and len(rows) == 3

        await wait_until(failed_twice, timeout=20)
        rows = {r.key: r for r in await client.list_runs()}
        assert "had the write lock of SQLite for over 1 s" in rows["bad"].error["message"]
        assert [rows[k].state for k in ("good 1", "good 2")] == [{"seen": 1}] * 2
        assert [rows[k].failures for k in ("good 1", "good 2")] == [0, 0]

        async def ended():
            return (await client.get_task(long)).state == "succeeded"

        await wait_until(ended, timeout=20)
    assert (await client.get_task(long)).attempt == 1


async def test_the_wait_for_the_lock_is_not_the_time_of_the_code(client):
    """A transaction of the application is open for longer than `workflow_timeout_s`."""
    inside, locked = asyncio.Event(), asyncio.Event()

    async def work(_run, _call):
        inside.set()
        await locked.wait()

    workflow = Seen(work)
    quick = Client(settings=client.settings.model_copy(update={"workflow_timeout_s": 1.0}))
    async with running(Worker(quick, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())
        await inside.wait()
        async with client.transaction():
            locked.set()
            await asyncio.sleep(2)
        await _seen(client, 1)
    assert len(workflow.calls) == 1
    assert (await client.list_runs())[0].failures == 0


async def _ended(client):
    return all(t.state == "succeeded" for t in await client.list_tasks())


@pytest.mark.parametrize("first", ["nothing", "a write"])
@pytest.mark.parametrize("call", ["enqueue", "cancel"])
async def test_a_client_call_in_workflow_code_says_what_to_use(client, first, call):
    """It would wait for its own transaction, so it is refused before the first write too."""

    async def work(run, _call):
        if first == "a write":
            await run.enqueue(sleep_task, In())
        await (client.enqueue(sleep_task, In()) if call == "enqueue" else client.cancel(1))

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())

        async def failed():
            return (await client.list_runs())[0].failures > 0

        await wait_until(failed)
        (row,) = await client.list_runs()
    assert "in a workflow: `run.enqueue`, `run.cancel_task`" in row.error["message"]
    assert len(await client.list_tasks()) == 1


# ------------------------------------------------------------------ SQL of the application


async def test_own_sql_commits_with_the_run(client):
    """One row for each event, also after an error behind the write."""

    async def work(run, call):
        await run.conn.execute("INSERT INTO ledger VALUES (?, ?)", (run.id, call))
        more = client.bind(run.conn)  # a library that takes a connection
        await more.enqueue(sleep_task, In(n=call), key="one")
        if call == 1:
            raise RuntimeError("after the write")

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())
        await _seen(client, 1)
        await wait_until(lambda: _ended(client))
    assert await _ledger(client) == [("a", 2)]
    assert len(await client.list_tasks()) == 2
    async with client.transaction() as tx, tx.run(workflow, "b") as run:
        assert run.conn is tx.conn


@contextlib.asynccontextmanager
async def _sqlite3(path, **options):
    with contextlib.closing(sqlite3.connect(path, **options)) as db:
        yield db


BY_ITSELF = [{"isolation_level": None}, {"autocommit": True}]
"""On such a connection, each statement commits by itself."""


@pytest.mark.parametrize("connect", [_sqlite3, aiosqlite.connect])
@pytest.mark.parametrize("options", BY_ITSELF)
async def test_a_bound_run_needs_an_open_transaction(client, connect, options):
    async with connect(client.settings.dsn.removeprefix("sqlite:///"), **options) as conn:
        with pytest.raises(ConfigurationError, match="BEGIN IMMEDIATE"):
            async with client.bind(conn).run(Seen(), "a") as run:
                await run.enqueue(sleep_task, In())
    assert await client.list_runs() == []


@pytest.mark.parametrize("connect", [_sqlite3, aiosqlite.connect])
@pytest.mark.parametrize("options", [{}, {"autocommit": False}, *BY_ITSELF])
async def test_a_run_in_a_transaction_of_the_application(client, connect, options):
    workflow, path = Seen(), client.settings.dsn.removeprefix("sqlite:///")
    (old,) = await _add(client, workflow, "a", In())
    await client.cancel(old)
    async with connect(path, **options) as conn:
        conn.row_factory, conn.text_factory = sqlite3.Row, bytes  # only for the application

        async def end(what):
            by_hand = options in BY_ITSELF
            ending = conn.execute(what) if by_hand else getattr(conn, what)()
            if inspect.isawaitable(ending):
                await ending

        async def begin():
            if options in BY_ITSELF:
                await client.bind(conn).conn.execute("BEGIN IMMEDIATE")

        bound = client.bind(conn)
        await begin()
        with contextlib.suppress(ZeroDivisionError):
            async with bound.run(workflow, "undone") as run:
                await run.enqueue(sleep_task, In())
                _ = 1 / 0
        async with bound.run(workflow, "a") as run:
            assert run.state == {}
            run.state["x"] = "é"
            assert await run.retry(old)
            assert await run.retry(old) is False
            with pytest.raises(TaskNotFound):
                await run.retry(999)
            await run.enqueue_many(sleep_task, [In(), In()], key=["k", None])
        async with bound.run(workflow, "b") as run:
            await run.enqueue(sleep_task, In(n=1))
        assert len(await client.list_runs()) == 1
        await end("rollback")
        assert len(await client.list_tasks()) == 1
        await begin()
        async with bound.run(workflow, "a") as run:
            assert run.state == {}
            run.state["x"] = "é"
            assert await run.retry(old)
            with pytest.raises(CancelNeedsFronta, match=r"client\.transaction"):
                await run.cancel_task(old)
            with pytest.raises(CancelNeedsFronta):
                await run.cancel()
        await end("commit")
    states = {r.key: (r.state, r.cancelled_at is None) for r in await client.list_runs()}
    assert states == {"a": ({"x": "é"}, True)}
    assert (await client.get_task(old)).state == "queued"


# ------------------------------------------------------------------ several clients


async def test_two_clients_with_one_hot_run_lose_no_event(client):
    """Each call that another client makes void comes again with what is left."""
    workflow = Seen(lambda _run, _call: asyncio.sleep(0.005))
    clients = [Client(settings=client.settings) for _ in range(2)]
    async with running_all([Worker(c, [sleep_task], workflows=[workflow]) for c in clients]):
        for _ in range(10):
            await _add(client, workflow, "hot", *[In()] * 10)
        await _seen(client, 100)
    (row,) = await client.list_runs()
    assert (row.state, row.failures) == ({"seen": 100}, 0)


SLOW = """WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5000000)
SELECT max(n) FROM c"""


async def test_a_time_limit_in_the_block_of_a_run_stores_nothing(client):
    """The thread of SQLite goes on with the statement, but the caller gets its `TimeoutError`."""
    workflow = Seen()

    async def change():
        async with client.transaction() as tx, tx.run(workflow, "a") as run:
            run.state["approved"] = True
            await run.enqueue(sleep_task, In())
            await run.conn.execute(SLOW)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(change(), 0.2)
    assert await client.list_runs() == []
    await _add(client, workflow, "a", In())
    assert (await client.list_runs())[0].state == {}


async def test_a_task_that_the_code_has_left_behind_cannot_take_the_lock(client):
    over, late = asyncio.Event(), []

    async def work(run, call):
        conn = run.conn

        async def write():
            await over.wait()
            await conn.execute("DELETE FROM fronta_tasks")

        if call == 1:
            late.append(asyncio.create_task(write()))
            raise LookupError

    async def failed():
        return (await client.list_runs())[0].failures == 1

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())
        await wait_until(failed)
        over.set()
        with pytest.raises(RuntimeError, match="the transaction has ended"):
            await late[0]
        await _seen(client, 1)
    assert len(await client.list_tasks()) == 1


async def test_code_cannot_lose_a_call_that_it_has_cancelled(client):
    async def work(run, call):
        if call == 1:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.2):
                    await run.enqueue(sleep_task, In(n=7))
                    await run.conn.execute(SLOW)

    workflow = Seen(work)
    async with running(Worker(client, [sleep_task], workflows=[workflow])):
        await _add(client, workflow, "a", In())
        await _seen(client, 1)
    assert len(workflow.calls) == 2
    assert len(await client.list_tasks()) == 1


async def test_a_plain_connection_never_gives_control_back_inside_a_transaction(client):
    """Two requests at once in one event loop: the second waits for the lock of the file, and it
    blocks the loop. So the first one must reach its commit without a pause."""
    path, workflow = client.settings.dsn.removeprefix("sqlite:///"), Seen()

    async def request(n):
        with contextlib.closing(sqlite3.connect(path, timeout=0)) as db:
            db.execute("BEGIN IMMEDIATE")
            bound = client.bind(db)
            await bound.enqueue(sleep_task, In(n=n), key=f"one-{n}")
            await bound.enqueue_many(sleep_task, [In(n=n)] * 5_000)
            async with bound.run(workflow, "shared") as run:
                run.state["last"] = n
                await run.enqueue(sleep_task, In(n=n))
                await run.enqueue_many(sleep_task, [In(n=n)] * 2)
            with contextlib.suppress(ZeroDivisionError):
                async with bound.run(workflow, "undone") as run:
                    await run.enqueue(sleep_task, In(n=n))
                    _ = 1 / 0
            db.commit()

    await asyncio.gather(*(request(n) for n in range(3)))
    assert [run.key for run in await client.list_runs()] == ["shared"]
    async with client.transaction() as tx:
        cursor = await tx.conn.execute("SELECT count(*) FROM fronta_tasks")
        assert (await cursor.fetchone())[0] == 3 * (1 + 5_000 + 3)
