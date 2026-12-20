"""Hints make workers look at once. They coalesce, survive failures and never carry the truth."""

import asyncio
import contextlib
import gc
import os
import socket
import threading

import psycopg
import pytest
from psycopg_pool import AsyncConnectionPool

from fronta import Client, State, Worker, task, transactions
from fronta import worker as worker_module
from fronta.hints import Hints
from fronta.model import Hint
from tests.conftest import wait_until
from tests.workers import In, limited_task, sleep_task

pytestmark = pytest.mark.postgres


@contextlib.asynccontextmanager
async def _listening(dsn, *channels):
    """Gives a function that returns what was heard in the given time, or the first `count`."""
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        for channel in channels or ("fronta_wake",):
            await conn.execute(f"LISTEN {channel}")

        async def heard(timeout, count=None):
            return [
                n.payload or n.channel
                async for n in conn.notifies(timeout=timeout, stop_after=count)
            ]

        yield heard


async def _hint_connections(conn):
    cur = await conn.execute(
        "SELECT pid FROM pg_stat_activity"
        " WHERE datname = current_database() AND application_name = 'fronta-hints'"
    )
    return [pid for (pid,) in await cur.fetchall()]


def _without_looks(monkeypatch):
    """Only a hint or a known time can wake a worker."""
    monkeypatch.setattr(worker_module, "_FIRST_LOOK_S", 60)
    monkeypatch.setattr(worker_module, "LOOK_S", 60)


# ---------------------------------------------------------------------- the sender


async def test_a_hint_leaves_before_the_enqueue_returns(client, dsn):
    """Code that blocks the event loop after it, here the listener, does not delay the worker."""
    with psycopg.connect(dsn, autocommit=True) as listener:
        listener.execute("LISTEN fronta_wake")
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as auto:
            await client.enqueue(sleep_task, In())
            for enqueue in (client.enqueue, client.bind(auto).enqueue):
                await asyncio.sleep(0.5)  # the sender has its connection and its last answer
                assert len(list(listener.notifies(timeout=0.1))) == 1
                await enqueue(sleep_task, In())
                assert len(list(listener.notifies(timeout=5, stop_after=1))) == 1
                await client.enqueue(sleep_task, In())


async def test_many_hints_coalesce_on_one_connection(client, conn, dsn):
    async with _listening(dsn) as heard:
        for _ in range(1000):
            client.store.wake([Hint("task", "it's"), Hint("limit", "a:b")])
        assert sorted(await heard(0.5)) == ["limit:a:b", "task:it's"]
        client.store.wake([Hint("cancel", "42")])
        assert await heard(5, 1) == ["cancel:42"]
    assert len(await _hint_connections(conn)) == 1


async def test_thousands_of_different_hints_all_arrive(client, dsn):
    """More than one statement, and more than the socket takes at once."""
    sent = [Hint("cancel", f"{i}-{'x' * 1000}") for i in range(3000)]
    async with _listening(dsn) as heard:
        client.store.wake([Hint("task", "first")])
        assert await heard(5, 1) == ["task:first"]
        with socket.socket(fileno=os.dup(client.store._open.hints._conn.fileno())) as sender:
            sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        client.store.wake(sent)
        assert len(set(await heard(20, len(sent)))) == len(sent)


async def test_the_sender_connects_again(client, conn, dsn):
    async with _listening(dsn) as heard:
        client.store.wake([Hint("task", "one")])
        assert await heard(5, 1) == ["task:one"]
        [pid] = await _hint_connections(conn)
        await conn.execute("SELECT pg_terminate_backend(%s, 5000)", (pid,))  # waits for its end
        client.store.wake([Hint("task", "two")])
        assert await heard(5, 1) == ["task:two"]


async def test_close_sends_what_waits_and_then_nothing(dsn):
    async with _listening(dsn) as heard:
        client = Client(dsn)
        async with client:
            await client.enqueue(sleep_task, In())
            sender = client.store._open.hints
        assert await heard(5, 1) == ["task:sleep"]
        sender.send([Hint("task", "sleep")])  # a late commit
        client.store.wake([Hint("task", "sleep")])
        assert await heard(0.3) == []


async def test_an_immediate_close_does_not_wait_for_a_database_that_is_away(dsn, monkeypatch):
    connecting = asyncio.Event()

    async def connect(*_args, **_kwargs):
        connecting.set()
        await asyncio.Event().wait()

    client = Client(dsn)
    await client.open()
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    client.store.wake([Hint("task", "sleep")])
    await connecting.wait()
    await asyncio.wait_for(client.close(immediate=True), 2)


async def test_feed_hints_only_wake_subscribers_to_the_changed_states(client, dsn):
    async with client.subscribe("terminal"), _listening(dsn, "fronta_feed", "fronta_wake") as heard:
        client.store.wake(
            [Hint("feed", State.QUEUED), Hint("feed", State.RUNNING), Hint("task", "sleep")]
        )
        assert await heard(0.5) == ["task:sleep"]
        client.store.wake([Hint("feed", State.SUCCEEDED)])
        assert await heard(5, 1) == ["fronta_feed"]


async def test_only_the_ack_of_a_batch_wakes_for_the_tasks_of_its_runs(client, dsn):
    class Flow:
        async def on_events(self, run, events): ...

    async with (
        _listening(dsn) as heard,
        client.subscribe("orders", states=["queued"], types=["sleep"]) as feed,
    ):
        await client.enqueue(sleep_task, In())
        assert await heard(5, 1) == ["task:sleep"]
        for _ in range(2):  # the first time without an ack
            batch = await asyncio.wait_for(anext(feed), 3)
            async with batch.run(Flow(), "a") as run:
                await run.enqueue(limited_task, In())
            assert await heard(0.3) == []
        await batch.ack()
        assert await heard(5, 1) == ["task:limited"]


async def test_a_new_limit_and_the_end_of_a_limited_task_wake_the_workers(client, dsn, run_worker):
    async with _listening(dsn) as heard:
        await client.set_limit("service", running=1)
        assert await heard(5, 1) == ["limit:service"]
        async with run_worker(Worker(client, [limited_task])):
            await client.enqueue(limited_task, In())
            assert await heard(5, 2) == [f"task:{limited_task.name}", "limit:service"]


# ---------------------------------------------------------------------- transactions


async def test_bind_wakes_after_each_kind_of_commit_and_not_before(client, dsn, monkeypatch):
    monkeypatch.setattr(transactions, "_WAKE_ANYWAY_S", 60)
    async with (
        _listening(dsn) as heard,
        await psycopg.AsyncConnection.connect(dsn) as conn,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as auto,
    ):

        async def enqueue(caller):
            await client.bind(caller).enqueue(sleep_task, In())
            return await heard(0.1)

        assert await enqueue(conn) == []
        await conn.commit()
        assert await heard(5, 1) == ["task:sleep"]
        assert await enqueue(auto) == ["task:sleep"]
        async with auto.transaction():
            with contextlib.suppress(ZeroDivisionError):
                async with auto.transaction():
                    assert await enqueue(auto) == []
                    raise ZeroDivisionError
            assert await enqueue(auto) == []
        assert await heard(5, 1) == ["task:sleep"]
        async with auto.pipeline():  # it commits at its end
            assert await enqueue(auto) == []
        assert await heard(5, 1) == ["task:sleep"]
    assert len(await client.list_tasks()) == 4


async def test_the_database_hears_nothing_in_the_transaction_of_the_application(
    client, dsn, monkeypatch
):
    """A NOTIFY there would make the commits of all clients wait for one lock."""
    monkeypatch.setattr(Hints, "send", lambda *_: None)
    async with _listening(dsn) as heard, await psycopg.AsyncConnection.connect(dsn) as conn:
        await client.bind(conn).enqueue(sleep_task, In())
        await conn.commit()
        assert await heard(0.5) == []


@pytest.mark.filterwarnings("ignore:.*was deleted while still open:ResourceWarning")
async def test_bind_changes_nothing_on_the_connection_and_does_not_keep_it(client, dsn):
    conn = await psycopg.AsyncConnection.connect(dsn)
    await conn.execute("SELECT 1")
    before = set(vars(conn))
    async with _listening(dsn) as heard:
        await client.bind(conn).enqueue(sleep_task, In())
        assert set(vars(conn)) == before
        await conn.commit()
        await conn.close()
        assert await heard(5, 1) == ["task:sleep"]

        conn = await psycopg.AsyncConnection.connect(dsn)
        await client.bind(conn).enqueue(sleep_task, In())
        del conn  # the driver warns about this
        gc.collect()
        assert await heard(5, 1) == ["task:sleep"]  # no task, so it does no harm
    assert client._bound._open == {}


async def test_a_pool_that_gives_the_connection_away_delays_the_hint_only_a_little(client, dsn):
    """The client never sees the end: the next transaction begins in the same step."""
    async with (
        AsyncConnectionPool(dsn, min_size=1, max_size=1, open=False) as pool,
        _listening(dsn) as heard,
    ):
        waiting = asyncio.Event()

        async def next_user():
            waiting.set()
            async with pool.connection() as conn:
                await conn.execute("SELECT pg_sleep(2)")

        async with pool.connection() as conn:
            following = asyncio.create_task(next_user())
            await waiting.wait()
            await client.bind(conn).enqueue(sleep_task, In())
        started = asyncio.get_running_loop().time()
        assert await heard(1.5, 1) == ["task:sleep"]
        assert asyncio.get_running_loop().time() - started < 1
        await following


async def test_a_long_transaction_wakes_once_before_its_end_and_once_after(client, dsn):
    async with _listening(dsn) as heard, await psycopg.AsyncConnection.connect(dsn) as conn:
        await client.bind(conn).enqueue(sleep_task, In())
        assert await heard(1) == ["task:sleep"]
        await conn.commit()
        assert await heard(5, 1) == ["task:sleep"]


async def test_close_wakes_for_transactions_that_are_still_open(dsn):
    async with _listening(dsn) as heard, await psycopg.AsyncConnection.connect(dsn) as conn:
        async with Client(dsn) as client:
            await client.bind(conn).enqueue(sleep_task, In())
        await conn.commit()
        assert await heard(5, 1) == ["task:sleep"]


async def test_bind_accepts_a_connection_class_without_a_hash(client, dsn):
    class Own(psycopg.AsyncConnection):
        __hash__ = None

    async with _listening(dsn) as heard, await Own.connect(dsn) as conn:
        await client.bind(conn).enqueue(sleep_task, In())
        await conn.commit()
        assert await heard(5, 1) == ["task:sleep"]


async def test_an_enqueue_that_ends_after_close_gives_no_hint_to_the_next_open(conn, dsn):
    other = Client(dsn)
    async with _listening(dsn) as heard, await psycopg.AsyncConnection.connect(dsn) as caller:
        await other.open()
        async with conn.transaction():
            await conn.execute("LOCK TABLE fronta.tasks IN ACCESS EXCLUSIVE MODE")
            adding = asyncio.create_task(other.bind(caller).enqueue(sleep_task, In()))

            async def waits():
                locks = "SELECT FROM pg_locks WHERE pid = %s AND NOT granted"
                return (await conn.execute(locks, (caller.info.backend_pid,))).rowcount == 1

            await wait_until(waits)
            await other.close(immediate=True)
        assert await adding == 1
        async with other:
            await caller.commit()
            assert await heard(0.5) == []


async def test_bind_needs_an_open_client_on_its_own_event_loop(client, conn, dsn):
    late = Client(dsn)
    with pytest.raises(RuntimeError, match="not open"):
        late.bind(conn)
    async with late:
        tx = late.bind(conn)
    with pytest.raises(RuntimeError, match="not open"):
        await tx.enqueue(sleep_task, In())

    raised = []

    async def elsewhere():
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as other:
            try:
                await client.bind(other).enqueue(sleep_task, In())
            except RuntimeError as exc:
                raised.append(str(exc))

    thread = threading.Thread(target=asyncio.run, args=(elsewhere(),))
    thread.start()
    await asyncio.to_thread(thread.join)
    assert raised == ["bind() works only on the event loop that opened the client"]
    assert await client.list_tasks() == []


async def test_the_looks_at_a_transaction_become_rare(client, dsn, monkeypatch):
    looks = []
    is_open = client._bound._is_open
    monkeypatch.setattr(client._bound, "_is_open", lambda conn: looks.append(conn) or is_open(conn))
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        await client.bind(conn).enqueue(sleep_task, In())
        await asyncio.sleep(1)
        assert len(looks) < 65  # 10 in the first 10 ms, then one for each 10% of the age
        del looks[:]
        await conn.rollback()
    assert transactions._NEXT_LOOK == 0.1


# ---------------------------------------------------------------------- the worker


async def test_a_worker_wakes_for_the_tasks_of_its_own_client_without_the_sender(
    client, run_worker, monkeypatch
):
    monkeypatch.setattr(Hints, "send", lambda *_: None)
    _without_looks(monkeypatch)
    enqueue_child, child_started, finish_parent = (asyncio.Event() for _ in range(3))

    @task("chain", input=In)
    async def chain(ctx, inp):
        if inp.n == 0:
            await enqueue_child.wait()
            await ctx.client.enqueue(chain, In(n=1))
            await finish_parent.wait()  # parent completion must not be the source of the wake
        else:
            child_started.set()

    await client.enqueue(chain, In(n=0))
    async with run_worker(Worker(client, [chain])):
        await asyncio.sleep(0.5)  # the worker sleeps
        enqueue_child.set()
        try:
            await asyncio.wait_for(child_started.wait(), 5)
        finally:
            finish_parent.set()


async def test_a_worker_looks_when_its_listener_is_back(client, conn, dsn, run_worker, monkeypatch):
    """The hints of the time without a connection are lost."""
    _without_looks(monkeypatch)
    async with run_worker(Worker(Client(dsn), [sleep_task])):
        await asyncio.sleep(0.5)
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = current_database() AND application_name = 'fronta-listener'"
        )
        await asyncio.sleep(0.1)
        task_id = await client.enqueue(sleep_task, In())

        async def succeeded():
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(succeeded, timeout=10)
