"""Hints coalesce, survive failures and leave task correctness to rows and polling."""

import asyncio

import psycopg
import pytest
import pytest_asyncio

from fronta import Client, State, Worker, task
from fronta.hints import Hints
from fronta.model import Hint
from tests.conftest import wait_until
from tests.workers import In, limited_task, sleep_task

pytestmark = pytest.mark.postgres


@pytest_asyncio.fixture
async def hints(dsn):
    sender = Hints(dsn, {"autocommit": True})
    yield sender
    await sender.close(immediate=True)


async def test_thousand_identical_wakes_coalesce_and_connection_is_reused(hints, monkeypatch):
    sent, connections = [], []

    async def send(_hints, conn, notices):
        sent.append(notices)
        connections.append(conn)

    monkeypatch.setattr(Hints, "_send", send)
    for _ in range(1000):
        hints.add([Hint("task", "sleep")])

    async def sent_once():
        return len(sent) == 1

    await wait_until(sent_once)
    assert sent == [[("fronta_wake", "sleep")]]
    hints.add([Hint("cancel", "42"), Hint("cancel", "42"), Hint("feed", "succeeded")])
    hints.add([Hint("feed", "failed")])

    async def sent_twice():
        return len(sent) == 2

    await wait_until(sent_twice)
    assert sorted(sent[1]) == [("fronta_cancel", "42"), ("fronta_feed", "failed,succeeded")]
    assert connections[0] is connections[1]


async def test_failed_flush_keeps_all_hints_for_retry(hints, monkeypatch):
    sent = []

    async def send(_hints, _conn, notices):
        sent.append(notices)
        if len(sent) == 1:
            raise psycopg.OperationalError("outage")

    monkeypatch.setattr(Hints, "_send", send)
    hints.add([Hint("task", "sleep"), Hint("cancel", "42"), Hint("feed", "succeeded")])

    async def retried():
        return len(sent) == 2

    await wait_until(retried)
    assert len(sent[0]) == 3
    assert sorted(sent[0]) == sorted(sent[1])


async def test_immediate_shutdown_cancels_a_stuck_flush(hints, monkeypatch):
    started = asyncio.Event()

    async def send(*_args):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(Hints, "_send", send)
    hints.add([Hint("task", "sleep")])
    await started.wait()
    hints.add([Hint("cancel", "123")])
    await asyncio.wait_for(hints.close(immediate=True), 1)
    assert not hints._pending
    assert hints._task.done()
    hints.add([Hint("task", "sleep")])  # a late commit finds the sender closed
    assert not hints._pending


async def test_feed_hints_only_wake_subscribers_to_the_changed_states(client, dsn):
    async with (
        client.subscribe("terminal"),
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener,
    ):
        await listener.execute("LISTEN fronta_feed")
        await listener.execute("LISTEN fronta_wake")
        client.store.wake(
            [Hint("feed", State.QUEUED), Hint("feed", State.RUNNING), Hint("task", "sleep")]
        )
        notices = [n.channel async for n in listener.notifies(timeout=0.5)]
        assert notices == ["fronta_wake"]
        client.store.wake([Hint("feed", State.SUCCEEDED)])
        notices = [n.channel async for n in listener.notifies(timeout=2, stop_after=1)]
        assert notices == ["fronta_feed"]


async def test_local_child_wake_works_with_hints_broken(client, conn, run_worker, monkeypatch):
    async def send(*_args):
        raise psycopg.OperationalError("hints unavailable")

    monkeypatch.setattr(Hints, "_send", send)
    enqueue_child, child_started, finish_parent, idle = (asyncio.Event() for _ in range(4))

    @task("chain", input=In)
    async def chain(ctx, inp):
        if inp.n == 0:
            await enqueue_child.wait()
            await ctx.client.enqueue(chain, In(n=1))
            await finish_parent.wait()  # parent completion must not be the source of the wake
        else:
            child_started.set()

    await client.enqueue(chain, In(n=0))
    patient = Client(settings=client.settings.model_copy(update={"poll_interval_s": 5}))
    worker = Worker(patient, [chain])
    original_wait = worker._wake.wait
    waits = 0

    async def waiting():
        nonlocal waits
        waits += 1
        if waits == 6:  # the sixth idle wait has backed off to at least 1.28 seconds
            idle.set()
        return await original_wait()

    monkeypatch.setattr(worker._wake, "wait", waiting)
    async with run_worker(worker):
        await asyncio.wait_for(idle.wait(), 5)
        enqueue_child.set()
        try:
            await asyncio.wait_for(child_started.wait(), 1)
        finally:
            finish_parent.set()
    rows = await (
        await conn.execute("SELECT count(*) FROM fronta.tasks WHERE state='succeeded'")
    ).fetchone()
    assert rows[0] == 2


async def test_bind_to_an_autocommit_connection_wakes_at_once(client, conn, dsn):
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener:
        await listener.execute("LISTEN fronta_wake")
        await client.bind(conn).enqueue(sleep_task, In())
        notices = [n.payload async for n in listener.notifies(timeout=2, stop_after=1)]
    assert notices == ["sleep"]


async def test_a_new_limit_and_the_end_of_a_limited_task_wake_the_workers(client, dsn, run_worker):
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener:
        await listener.execute("LISTEN fronta_limit")
        await client.set_limit("service", running=1)
        assert [n.payload async for n in listener.notifies(timeout=2, stop_after=1)] == ["service"]
        async with run_worker(Worker(client, [limited_task])):
            await client.enqueue(limited_task, In())
            notices = [n.payload async for n in listener.notifies(timeout=5, stop_after=1)]
        assert notices == ["service"]
