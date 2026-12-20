"""The feed on SQLite: a batch is marked, not locked, until its first use."""

import asyncio
import contextlib
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from fronta import Client, Settings, State
from fronta.sqlite_file import Connection
from tests.conftest import FAST, REPO, wait_until, worker_env
from tests.sqlite_conn import connect
from tests.stress.backfill import feed_backfill_soak
from tests.test_feed import pull
from tests.workers import In, sleep_task


@pytest.fixture
def settings(sqlite_dsn):
    return Settings(dsn=sqlite_dsn, **{**FAST, "lease_s": 1, "heartbeat_s": 0.2})


def subscribe(client, **options):
    return client.subscribe("orders", states=[State.QUEUED], **options)


async def _ids(feed, timeout=3):
    batch = await asyncio.wait_for(anext(feed), timeout)
    ids = [event.id for event in batch.events]
    await batch.ack()
    return ids


async def _stop_renewal(client, feed):
    """As if the process stood still for longer than a lease."""
    await client.store._stop_renewal(feed.conn)
    await asyncio.sleep(client.settings.lease_s + 0.1)


async def test_others_write_until_the_first_use_of_a_batch(client, sqlite_dsn):
    async with subscribe(client) as feed, Client(sqlite_dsn) as other:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        await asyncio.wait_for(client.enqueue(sleep_task, In()), 1)
        await asyncio.wait_for(other.enqueue(sleep_task, In()), 1)
        child = await batch.enqueue(sleep_task, In())
        with pytest.raises(RuntimeError, match=r"batch\.enqueue"):
            await client.enqueue(sleep_task, In())
        waits = asyncio.create_task(other.enqueue(sleep_task, In()))
        await asyncio.sleep(0.3)
        assert not waits.done()
        assert child not in {task.id for task in await client.list_tasks()}
        await batch.ack()
        assert await asyncio.wait_for(waits, 1)
        assert (await client.get_task(child)).state is State.QUEUED
        await client.enqueue(sleep_task, In())  # the transaction is over


async def test_a_batch_stays_with_its_consumer_for_longer_than_a_lease(client):
    async with subscribe(client) as one, subscribe(client) as two:
        first = await client.enqueue(sleep_task, In())
        batch = await pull(one)
        for _ in range(3):
            second = await client.enqueue(sleep_task, In())
            assert await _ids(two) == [second]  # not those of the open batch
            await asyncio.sleep(client.settings.lease_s / 2)
        assert [event.id for event in batch.events] == [first]
        await batch.ack()
        with pytest.raises(TimeoutError):
            await _ids(two, timeout=0.3)


@pytest.mark.parametrize("use", ["enqueue", "execute", "ack"])
async def test_a_batch_that_another_consumer_has_got_stores_nothing(client, use):
    async with subscribe(client) as one, subscribe(client) as two:
        task_id = await client.enqueue(sleep_task, In())
        batch = await pull(one)
        await _stop_renewal(client, one)
        other = await pull(two)
        assert [event.id for event in other.events] == [task_id]
        uses = {
            "enqueue": lambda: batch.enqueue(sleep_task, In()),
            "execute": lambda: batch.conn.execute("DELETE FROM fronta_tasks"),
            "ack": batch.ack,
        }
        with pytest.raises(RuntimeError, match=r"no longer active.*another consumer.*Nothing"):
            await uses[use]()
        with pytest.raises(RuntimeError, match="no longer active"):
            await batch.ack()
        assert [task.id for task in await client.list_tasks()] == [task_id]
        await other.ack()


async def test_a_late_batch_that_nobody_has_got_is_still_good(client):
    async with subscribe(client) as feed:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        await _stop_renewal(client, feed)
        await batch.ack()
        with pytest.raises(TimeoutError):
            await _ids(feed, timeout=0.3)


@pytest.mark.parametrize("used", [False, True])
@pytest.mark.parametrize("end", ["leave", "error", "cancel", "close"])
async def test_each_normal_end_gives_the_events_back_at_once(client, settings, end, used):
    consumer = Client(settings=settings.model_copy(update={"lease_s": 60, "heartbeat_s": 20}))
    held, go_on = asyncio.Event(), asyncio.Event()

    async def consume():
        async with consumer, subscribe(consumer) as feed:
            events = []
            for _ in range(2):  # the next batch has the events of one without an ack
                batch = await pull(feed)
                assert not events or batch.events == events
                events = batch.events
                if used:
                    await batch.enqueue(sleep_task, In())
            held.set()
            if end == "cancel":
                await asyncio.sleep(60)
            if end == "error":
                raise LookupError
            if end == "close":
                await consumer.close()
                await go_on.wait()
                with pytest.raises(RuntimeError, match="no longer active"):
                    await batch.ack()

    async with subscribe(client) as feed:
        task_id = await client.enqueue(sleep_task, In())
        consuming = asyncio.create_task(consume())
        try:
            await asyncio.wait_for(held.wait(), 3)
            if end == "cancel":
                consuming.cancel()
            assert await _ids(feed) == [task_id]
            go_on.set()
            [outcome] = await asyncio.gather(consuming, return_exceptions=True)
        finally:
            consuming.cancel()
    expected = {"error": LookupError, "cancel": asyncio.CancelledError}.get(end, type(None))
    assert isinstance(outcome, expected), outcome
    assert [task.id for task in await client.list_tasks()] == [task_id]


async def test_close_leaves_no_batch_to_busy_consumers(client, settings):
    """While it gives the batches back, no consumer of this client gets a new one."""

    async def consume(consumer):
        async with subscribe(consumer, batch_size=1) as feed:
            async for _ in feed:  # never an ack
                pass

    async with subscribe(client), client.store.short() as tx:
        await client.enqueue_many(sleep_task, [In()] * 20)
        for _ in range(10):
            consumer = Client(settings=settings)
            await consumer.open()
            consuming = [asyncio.create_task(consume(consumer)) for _ in range(4)]
            await asyncio.sleep(0.05)
            await consumer.close()
            for outcome in await asyncio.gather(*consuming, return_exceptions=True):
                assert isinstance(outcome, RuntimeError), outcome
            held = await tx.execute("SELECT count(*) FROM fronta_events WHERE batch IS NOT NULL")
            assert await held.fetchone() == (0,)


async def test_a_first_use_that_waits_while_the_client_closes_takes_no_lock(client, settings):
    consumer = Client(settings=settings)
    await consumer.open()
    async with subscribe(consumer) as feed:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        async with client.transaction():
            using = asyncio.create_task(batch.enqueue(sleep_task, In()))
            await asyncio.sleep(0.1)
            closing = asyncio.create_task(consumer.close())
            await asyncio.sleep(0.1)
        with pytest.raises(RuntimeError, match=r"no longer active$"):
            await using
        await closing
        await asyncio.wait_for(client.enqueue(sleep_task, In()), 1)


async def test_a_cancelled_look_for_events_keeps_none(client):
    """A consumer with a timeout around `anext()`, at each moment of the delivery."""
    async with subscribe(client) as feed, subscribe(client) as other:
        for step in range(40):
            task_id = await client.enqueue(sleep_task, In())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(anext(feed), step * 0.0002)
            await feed._rollback()
            assert await _ids(other) == [task_id]


async def test_the_events_of_a_killed_consumer_come_after_the_lease(client, settings, monkeypatch):
    monkeypatch.setattr("fronta.client.LOOK_S", 30)  # the end of a lease is no commit
    consumer = """
import asyncio, os, signal
from fronta import Client
from tests.workers import In, sleep_task

async def main():
    async with Client() as client, client.subscribe("orders", states=["queued"]) as feed:
        async for batch in feed:
            await batch.enqueue(sleep_task, In())
            os.kill(os.getpid(), signal.SIGKILL)

asyncio.run(main())
"""
    async with subscribe(client) as feed:
        task_id = await client.enqueue(sleep_task, In())
        killed = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", consumer],
            cwd=REPO,
            env=worker_env(settings),
            timeout=30,
        )
        assert killed.returncode == -signal.SIGKILL
        later = await client.enqueue(sleep_task, In())
        assert await _ids(feed) == [later]
        assert await _ids(feed) == [task_id]
    assert [task.id for task in await client.list_tasks()] == [later, task_id]


async def test_an_enqueue_of_the_application_gives_an_event_with_its_commit(client, sqlite_dsn):
    path = sqlite_dsn.removeprefix("sqlite:///")
    async with subscribe(client) as feed:
        with contextlib.closing(sqlite3.connect(path)) as app:
            await client.bind(app).enqueue(sleep_task, In())
            app.rollback()
            task_id = await client.bind(app).enqueue(sleep_task, In(), key="a")
            assert await client.bind(app).enqueue(sleep_task, In(), key="a") == task_id
            app.commit()
        assert await _ids(feed) == [task_id]


@pytest.mark.parametrize("statement", ["ROLLBACK", "COMMIT"])
async def test_a_batch_that_lost_its_transaction_cannot_be_acknowledged(client, statement):
    async with subscribe(client) as feed:
        task_id = await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        await batch.conn.execute(statement)
        with pytest.raises(sqlite3.OperationalError, match="nothing of this transaction is stored"):
            await batch.enqueue(sleep_task, In())
        with pytest.raises(sqlite3.OperationalError, match="nothing of this transaction is stored"):
            await batch.ack()
        assert [event.id for event in (await pull(feed)).events] == [task_id]
    assert [task.id for task in await client.list_tasks()] == [task_id]


async def test_a_cancelled_call_ends_only_its_batch(client):
    """Nobody knows if its statement has run. But the next batch does not care."""

    def slow(db):
        db.execute("DELETE FROM fronta_tasks")
        time.sleep(0.3)

    async with subscribe(client) as feed:
        task_id = await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        await batch.conn.execute("SELECT 1")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(batch.conn.write(slow), 0.1)
        with pytest.raises(sqlite3.OperationalError, match="a call in it was cancelled"):
            await batch.ack()
        batch = await pull(feed)
        assert [event.id for event in batch.events] == [task_id]
        child = await batch.enqueue(sleep_task, In())
        await batch.ack()
        assert [task.id for task in await client.list_tasks()] == [child, task_id]


async def test_a_first_use_can_be_tried_again_after_a_timeout(client, sqlite_dsn):
    """Another writer holds the lock for longer than the application wants to wait."""
    async with subscribe(client) as feed, Client(sqlite_dsn) as other:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        async with other.transaction():
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(batch.enqueue(sleep_task, In()), 0.2)
        await asyncio.wait_for(other.enqueue(sleep_task, In()), 1)  # the lock is free
        child = await batch.enqueue(sleep_task, In())
        await batch.ack()
        assert (await client.get_task(child)).state is State.QUEUED


async def test_unsubscribe_waits_for_the_open_batches_of_a_busy_subscription(client):
    """Two consumers that overlap: there is always an open batch, if new ones could begin."""
    ended = []

    async def consume(feed):
        async for batch in feed:
            await asyncio.sleep(0.2)
            await batch.enqueue(sleep_task, In())  # the next event
            await batch.ack()
        ended.append(feed)

    async with (
        subscribe(client, batch_size=1) as one,
        subscribe(client, batch_size=1) as two,
        asyncio.TaskGroup() as tg,
    ):
        tg.create_task(consume(one))
        tg.create_task(consume(two))
        for _ in range(3):
            await client.enqueue(sleep_task, In())
            await asyncio.sleep(0.1)
        await asyncio.wait_for(client.unsubscribe("orders"), 2)
        async with asyncio.timeout(2):
            await wait_until(lambda: _is(len(ended) == 2))
    assert (await client.stats()).subscriptions == []


async def _is(value):
    return value


async def test_unsubscribe_gives_up_after_the_statement_timeout(client, settings):
    hasty = Client(settings=settings.model_copy(update={"statement_timeout_s": 0.3}))
    async with subscribe(client) as feed, hasty:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        with pytest.raises(client.store.TEMPORARY_ERRORS, match="still works on a batch"):
            await hasty.unsubscribe("orders")
        await batch.ack()
        task_id = await client.enqueue(sleep_task, In())
        assert await _ids(feed) == [task_id]


async def test_the_purge_leaves_the_events_of_an_open_batch(client):
    async with subscribe(client) as feed:
        await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        async with client.store.short() as tx:
            await tx.execute("UPDATE fronta_events SET created_at = created_at - 3600")
            assert await client.store.purge_events(tx, 60, 100) == {}
        await batch.ack()


async def test_a_backfill_leaves_out_a_task_that_has_just_changed_its_state(client, monkeypatch):
    """The read of a part takes no lock; the trigger has written the event of the change."""
    task_ids = [await client.enqueue(sleep_task, In()) for _ in range(2)]
    read = Connection.read

    async def then_cancel(self, run, limit_s):
        part = await read(self, run, limit_s)
        if isinstance(part, dict) and part["state"] == "queued":
            await client.cancel(task_ids[0])
        return part

    monkeypatch.setattr(Connection, "read", then_cancel)
    async with client.subscribe("all", states=list(State), backfill=True) as feed:
        events = [(event.id, event.state.value) for event in (await pull(feed)).events]
    assert sorted(events) == [(task_ids[0], "cancelled"), (task_ids[1], "queued")]


@pytest.mark.slow
@pytest.mark.parametrize("seed_value", range(3))
async def test_creating_registration_has_no_gap_under_load(settings, sqlite_dsn, seed_value):
    async with connect(sqlite_dsn) as conn:
        await feed_backfill_soak(conn, settings, seed_value)
