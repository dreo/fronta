"""One client is one database: opening, sharing, closing, and the transactions of both owners."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import re
import secrets
import sqlite3
import weakref

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from fronta import Client, ConfigurationError, Settings, State, TaskNotFound, Worker, task
from tests.conftest import FAST, running, wait_until
from tests.workers import In, sleep_task


@pytest.fixture
def other_dsn(test_dsn):
    """A second, empty database on the same server."""
    name = f"fronta_test_{secrets.token_hex(4)}"
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
        yield make_conninfo(**{**conninfo_to_dict(test_dsn), "dbname": name})
        conn.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


async def names(conn) -> set[str]:
    """The `application_name`s that Fronta has connected to the test database."""
    cur = await conn.execute(
        "SELECT DISTINCT application_name FROM pg_stat_activity "
        "WHERE datname = current_database() AND application_name LIKE 'fronta-%'"
    )
    return {row[0] for row in await cur.fetchall()}


async def _disconnected(conn):
    return not await names(conn)


async def _succeeded(client, task_id):
    return (await client.get_task(task_id)).state is State.SUCCEEDED


# ---------------------------------------------------------------- lifecycle


@pytest.mark.postgres
async def test_two_databases_in_one_process_do_not_affect_each_other(client, other_dsn):
    async with Client(settings=Settings(dsn=other_dsn, **FAST)) as other:
        await other.init()
        here = await client.enqueue(sleep_task, In(n=1))
        there = [await other.enqueue(sleep_task, In(n=n)) for n in (2, 3)]
        assert [t.id for t in await client.list_tasks()] == [here]
        assert [t.id for t in await other.list_tasks()] == there[::-1]
        async with running(Worker(other, [sleep_task])):
            await wait_until(lambda: _succeeded(other, there[1]))
        assert (await client.get_task(here)).state is State.QUEUED  # the worker serves `other` only
    with pytest.raises(RuntimeError, match="not open"):
        await other.stats()
    async with running(Worker(client, [sleep_task])):  # and `client` works on
        await wait_until(lambda: _succeeded(client, here))


@pytest.mark.postgres
async def test_a_client_stays_open_until_its_last_user_has_closed_it(dsn, conn):
    client = Client(settings=Settings(dsn=dsn, **FAST))
    await asyncio.gather(*(client.open() for _ in range(3)))
    async with running(Worker(client, [sleep_task])):
        await client.close()
    await client.close()
    assert "fronta-client" in await names(conn)
    await client.stats()
    await client.close()
    await wait_until(lambda: _disconnected(conn))
    with pytest.raises(RuntimeError, match="not open"):
        await client.stats()
    await client.close()  # one too many does no harm
    async with client:
        await client.stats()


def test_a_client_of_a_module_serves_one_event_loop_after_the_other(dsn):
    client = Client(dsn)

    async def enqueue():
        async with client:
            return await client.enqueue(sleep_task, In())

    async def use():  # several users at once wait for each other
        loops.append(weakref.ref(asyncio.get_running_loop()))
        return await asyncio.gather(*(enqueue() for _ in range(3)))

    loops = []
    assert max(asyncio.run(use())) < min(asyncio.run(use()))
    gc.collect()
    assert [loop() for loop in loops] == [None, None]  # the client keeps no closed loop


@pytest.mark.postgres
async def test_a_cancelled_open_or_close_still_disconnects(dsn, conn):
    """Also when it is cancelled again and again; afterwards the client opens as before."""
    client = Client(settings=Settings(dsn=dsn, **FAST))

    async def cancel(operation):
        running = asyncio.create_task(operation)
        for _ in range(5):
            await asyncio.sleep(0)
            running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        with pytest.raises(RuntimeError, match="not open"):
            await client.stats()
        assert not [t.get_name() for t in asyncio.all_tasks() if "pool" in t.get_name()]
        await wait_until(lambda: _disconnected(conn))

    await cancel(client.open())
    for _ in range(2):
        await client.open()
        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
        await cancel(client.close())
    async with client:
        assert len(await client.list_tasks()) == 2


async def test_an_unreachable_database_fails_open_and_leaves_nothing_behind(dsn):
    settings = Settings(
        dsn="postgresql://nobody@127.0.0.1:1/none", **{**FAST, "connect_timeout_s": 1.0}
    )
    client = Client(settings=settings)
    with pytest.raises(psycopg.OperationalError):
        await client.open()
    with pytest.raises(RuntimeError, match="not open"):
        await client.stats()
    assert not [t for t in asyncio.all_tasks() if "pool" in t.get_name()]
    async with Client(dsn) as reachable:
        await reachable.stats()


@pytest.fixture
def bare_dsn(dsn, tmp_path, request):
    """A database without a schema."""
    if dsn.startswith("sqlite:"):
        return f"sqlite:///{tmp_path}/bare.db"
    return request.getfixturevalue("other_dsn")


class Quiet:
    async def on_events(self, run, events):
        pass


async def _enqueue_in_transaction(client):
    async with client.transaction() as tx:
        await tx.enqueue(sleep_task, In())


async def _open_run(client):
    async with client.run(Quiet(), "r"):
        pass


async def _subscribe(client):
    async with client.subscribe("s"):
        pass


@contextlib.asynccontextmanager
async def _of_the_application(client):
    """`bind()` on an open transaction of the application."""
    if client.settings.dsn.startswith("sqlite:"):
        with contextlib.closing(sqlite3.connect(client.store._file.path)) as conn:
            conn.execute("BEGIN")
            yield client.bind(conn)
        return
    async with await psycopg.AsyncConnection.connect(client.settings.dsn) as conn:
        yield client.bind(conn)


async def _enqueue_bound(client):
    async with _of_the_application(client) as tx:
        await tx.enqueue(sleep_task, In())


async def _enqueue_many_bound(client):
    async with _of_the_application(client) as tx:
        await tx.enqueue_many(sleep_task, [In()])


async def _open_run_bound(client):
    async with _of_the_application(client) as tx, tx.run(Quiet(), "r"):
        pass


CALLS = {
    "enqueue": lambda c: c.enqueue(sleep_task, In()),
    "enqueue_many": lambda c: c.enqueue_many(sleep_task, [In()]),
    "transaction": _enqueue_in_transaction,
    "run": _open_run,
    "bind, enqueue": _enqueue_bound,
    "bind, enqueue_many": _enqueue_many_bound,
    "bind, run": _open_run_bound,
    "subscribe": _subscribe,
    "get_task": lambda c: c.get_task(1),
    "list_tasks": lambda c: c.list_tasks(),
    "cancel": lambda c: c.cancel(1),
    "requeue": lambda c: c.requeue(1),
    "pause": lambda c: c.pause(tag="t"),
    "resume": lambda c: c.resume(task="t"),
    "set_limit": lambda c: c.set_limit("l", rate=1),
    "limits": lambda c: c.limits(),
    "list_runs": lambda c: c.list_runs(),
    "cancel_run": lambda c: c.cancel_run(1),
    "stats": lambda c: c.stats(),
}


async def test_every_call_names_the_missing_schema(bare_dsn):
    async with Client(settings=Settings(dsn=bare_dsn, **FAST)) as client:
        answers = {}
        for name, call in CALLS.items():
            try:
                await call(client)
            except Exception as exc:  # the test shows all wrong ones at once
                answers[name] = f"{type(exc).__name__}: {exc}"
        assert answers.keys() == CALLS.keys()
        advice = re.compile("ConfigurationError: .* has no Fronta schema; run `fronta db init`")
        assert [(name, text) for name, text in answers.items() if not advice.match(text)] == []
        await client.init()
        assert await client.enqueue(sleep_task, In())  # the same client goes on


async def test_a_missing_table_of_the_application_stays_its_own_error(client):
    with pytest.raises(client.store.ERRORS, match="my_orders"):
        async with client.transaction() as tx:
            await tx.conn.execute("SELECT * FROM my_orders")


async def test_settings_come_from_the_environment_on_first_use(monkeypatch, dsn):
    client = Client()
    explicit = Client("postgresql:///explicit")
    monkeypatch.setenv("FRONTA_DSN", dsn)
    monkeypatch.setenv("FRONTA_CONCURRENCY", "3")
    assert (client.settings.dsn, client.settings.concurrency) == (dsn, 3)
    assert (explicit.settings.dsn, explicit.settings.concurrency) == ("postgresql:///explicit", 3)
    monkeypatch.delenv("FRONTA_DSN")
    with pytest.raises(ConfigurationError, match="FRONTA_DSN"):
        await Client().open()


@pytest.mark.postgres
async def test_closing_lets_work_in_flight_end(dsn, conn):
    """An open transaction commits, a statement that runs returns, later calls are refused."""
    client = await Client(settings=Settings(dsn=dsn, **FAST)).open()
    inside, leave = asyncio.Event(), asyncio.Event()

    async def transaction():
        async with client.transaction() as tx:
            inside.set()
            await leave.wait()
            return await tx.enqueue(sleep_task, In())

    async def statement():
        async with client.store.short() as tx:
            await tx.execute("SELECT pg_sleep(0.5)")
            return True

    busy = [asyncio.create_task(transaction()), asyncio.create_task(statement())]
    await inside.wait()
    await asyncio.sleep(0.1)
    await client.close()
    with pytest.raises(RuntimeError, match="not open"):
        await client.enqueue(sleep_task, In())
    leave.set()
    task_id, slept = await asyncio.gather(*busy)
    assert slept
    assert (await (await conn.execute("SELECT id FROM fronta.tasks")).fetchall()) == [(task_id,)]
    await wait_until(lambda: _disconnected(conn))


# ---------------------------------------------------------------- transactions


async def test_a_transaction_commits_tasks_and_own_writes_together(client, conn):
    await conn.execute("CREATE TABLE orders (id int)")
    try:
        async with client.transaction() as tx:
            await tx.conn.execute("INSERT INTO orders VALUES (1)")
            task_id = await tx.enqueue(sleep_task, In(n=1), key="order-1")
            with pytest.raises(TaskNotFound):
                await client.get_task(task_id)  # not committed yet
        with pytest.raises(RuntimeError, match="transaction has ended"):
            await tx.enqueue(sleep_task, In())

        class Declined(Exception):
            pass

        async def decline():
            async with client.transaction() as tx:
                await tx.conn.execute("INSERT INTO orders VALUES (2)")
                await tx.enqueue(sleep_task, In(n=2))
                raise Declined

        with pytest.raises(Declined):
            await decline()
        assert [t.id for t in await client.list_tasks()] == [task_id]
        assert await (await conn.execute("SELECT id FROM orders")).fetchall() == [(1,)]
    finally:
        await conn.execute("DROP TABLE orders")


@pytest.mark.postgres
@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("SELECT 1 / 0", psycopg.errors.InFailedSqlTransaction),
        ("SELECT pg_terminate_backend(pg_backend_pid())", psycopg.OperationalError),
        ("ROLLBACK", psycopg.errors.InFailedSqlTransaction),
    ],
)
async def test_a_transaction_that_cannot_commit_raises_at_its_end(client, dsn, statement, error):
    """Also when the application has caught the error: the driver itself would say nothing."""
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener:
        await listener.execute("LISTEN fronta_wake")

        async def lose():
            async with client.transaction() as tx:
                await tx.enqueue(sleep_task, In())
                with contextlib.suppress(psycopg.Error):
                    await tx.conn.execute(statement)

        with pytest.raises(error, match="did not commit"):
            await lose()
        assert await client.list_tasks() == []
        assert [n async for n in listener.notifies(timeout=0.3)] == []


@pytest.mark.postgres
async def test_a_savepoint_keeps_a_transaction_after_a_failed_statement(client):
    async with client.transaction() as tx:
        task_id = await tx.enqueue(sleep_task, In())
        with pytest.raises(psycopg.errors.DivisionByZero):
            async with tx.conn.transaction():
                await tx.conn.execute("SELECT 1 / 0")
    assert [t.id for t in await client.list_tasks()] == [task_id]


@pytest.mark.postgres
@pytest.mark.parametrize("statement", ["SELECT 1 / 0", "ROLLBACK"])
async def test_a_batch_that_lost_its_transaction_cannot_be_acknowledged(client, statement):
    """The events would go and the reaction to them would be missing."""
    async with client.subscribe("orders", states=["queued"]) as feed:
        task_id = await client.enqueue(sleep_task, In())
        batch = await anext(feed)
        await batch.enqueue(sleep_task, In())
        with contextlib.suppress(psycopg.Error):
            await batch.conn.execute(statement)
        with pytest.raises(psycopg.errors.InFailedSqlTransaction, match="did not commit"):
            await batch.ack()
        assert [e.id for e in (await anext(feed)).events] == [task_id]  # the batch comes again
    assert [t.id for t in await client.list_tasks()] == [task_id]


@pytest.mark.postgres
@pytest.mark.parametrize("fails", [False, True])
async def test_a_commit_waits_for_the_results_of_a_pipeline(client, fails):
    """Both commits after application code; a failed statement may still be on its way."""
    statement = f"SELECT 1 / {0 if fails else 1}"
    outcome = pytest.raises(psycopg.errors.DivisionByZero) if fails else contextlib.nullcontext()
    async with client.subscribe("orders", states=["queued"], types=["sleep"]) as feed:
        with outcome:
            async with contextlib.AsyncExitStack() as stack, client.transaction() as tx:
                await tx.enqueue(sleep_task, In(n=1))
                await stack.enter_async_context(tx.conn.pipeline())  # still open at the commit
                await tx.conn.execute(statement)
        assert len(await client.list_tasks()) == (0 if fails else 1)

        task_id = await client.enqueue(sleep_task, In(n=2))
        async for batch in feed:
            if task_id in [e.id for e in batch.events]:
                break
            await batch.ack()
        with outcome:
            async with batch.conn.pipeline():
                await batch.enqueue(sleep_task, In(n=3))
                await batch.conn.execute(statement)
                await batch.ack()
        reactions = [t.id for t in await client.list_tasks() if t.id > task_id]
        assert len(reactions) == (0 if fails else 1)
        assert [e.id for e in (await anext(feed)).events] == (reactions or [task_id])


async def _cut(conn, name):
    await conn.execute(
        "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity "
        "WHERE application_name = %s AND datname = current_database()",
        (name,),
    )


@pytest.mark.postgres
async def test_no_call_gets_a_connection_that_the_server_has_closed(client, conn):
    """A pool with ten of them would also wait longer after each one that it meets."""
    size = client.settings.pool_size
    for _ in range(2):
        async with contextlib.AsyncExitStack() as users:
            for _ in range(size):
                await users.enter_async_context(client.store.short())
        await _cut(conn, "fronta-client")
        async with asyncio.timeout(1.5):
            await asyncio.gather(*(client.list_tasks() for _ in range(3 * size)))
    async with client.transaction():
        pass
    await _cut(conn, "fronta-transaction")
    async with client.transaction() as tx:
        await tx.conn.execute("SELECT 1")


@pytest.mark.postgres
@pytest.mark.parametrize("noticed", [False, True])
async def test_a_lost_connection_does_not_replace_the_error_of_a_consumer(client, conn, noticed):
    """Nor a cancellation. Without another error, it is reported."""

    class Declined(Exception):
        pass

    async def consume(end):
        async with client.subscribe("orders", states=["queued"]) as feed:
            batch = await anext(feed)
            await _cut(conn, "fronta-feed")
            if noticed:  # else the driver learns of it in the rollback
                with contextlib.suppress(psycopg.Error):
                    await batch.conn.execute("SELECT 1")
            await end()

    async def decline():
        raise Declined

    async def be_cancelled():
        asyncio.current_task().cancel()
        await asyncio.sleep(0)

    async def leave(): ...

    async with client.subscribe("orders", states=["queued"]):
        await client.enqueue(sleep_task, In())
    with pytest.raises(Declined):
        await consume(decline)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(consume(be_cancelled))
    with pytest.raises(client.store.TEMPORARY_ERRORS):
        await consume(leave)


@pytest.mark.postgres
async def test_open_transactions_do_not_take_the_connections_of_the_workers(dsn):
    """With as many open transactions as `pool_size`, claims and completions still go on."""
    async with Client(settings=Settings(dsn=dsn, **{**FAST, "pool_size": 2})) as client:
        release, entered = asyncio.Event(), asyncio.Semaphore(0)

        @task("holder", input=In)
        async def holder(ctx, _inp):
            async with ctx.client.transaction() as tx:
                await tx.conn.execute("SELECT 1")
                entered.release()
                await release.wait()

        held = [await client.enqueue(holder, In()) for _ in range(2)]
        async with running(Worker(client, [holder, sleep_task])):
            for _ in held:
                await asyncio.wait_for(entered.acquire(), 10)
            other = await client.enqueue(sleep_task, In())
            await wait_until(lambda: _succeeded(client, other))
            release.set()
            for task_id in held:
                await wait_until(lambda i=task_id: _succeeded(client, i))


@pytest.mark.postgres
async def test_workers_hear_of_a_task_after_the_commit_of_transaction_and_not_after_a_rollback(
    client, dsn
):
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener:
        await listener.execute("LISTEN fronta_wake")

        async def heard(timeout):
            return [n.payload async for n in listener.notifies(timeout=timeout, stop_after=1)]

        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
            assert await heard(0.3) == []
        assert await heard(5) == ["task:sleep"]
        with contextlib.suppress(ZeroDivisionError):
            async with client.transaction() as tx:
                await tx.enqueue(sleep_task, In())
                raise ZeroDivisionError
        assert await heard(0.3) == []


@pytest.mark.postgres
async def test_bind_names_the_connection_that_it_needs(client, dsn):
    with (
        psycopg.connect(dsn) as sync,
        pytest.raises(TypeError, match=r"psycopg AsyncConnection.*got psycopg\.Connection"),
    ):
        client.bind(sync)


@pytest.mark.postgres
async def test_a_lost_connection_fails_its_transaction_and_the_client_goes_on(client, conn):
    async def lose():
        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
            await _cut(conn, "fronta-transaction")

    with pytest.raises(client.store.TEMPORARY_ERRORS):
        await lose()
    assert await client.list_tasks() == []

    committed = []

    async def commits():  # each other dead connection of the pool may fail one more call
        with contextlib.suppress(*client.store.TEMPORARY_ERRORS):
            async with client.transaction() as tx:
                task_id = await tx.enqueue(sleep_task, In())
            committed.append(task_id)
        return bool(committed)

    await wait_until(commits)
    assert [t.id for t in await client.list_tasks()] == committed


@pytest.mark.postgres
async def test_workers_hear_of_the_tasks_of_a_batch_after_its_ack(client, dsn):
    @task("follow-up", input=In)
    async def follow_up(_ctx, _inp): ...

    async with (
        client.subscribe("chain", states=["queued"], types=["sleep"]) as feed,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener,
    ):
        await client.enqueue(sleep_task, In())
        batch = await anext(feed)
        await asyncio.sleep(0.3)  # the hint for the first task has passed
        await listener.execute("LISTEN fronta_wake")
        await batch.enqueue(follow_up, In())
        assert [n async for n in listener.notifies(timeout=0.3)] == []
        await batch.ack()
        assert [n.payload async for n in listener.notifies(timeout=2, stop_after=1)] == [
            "task:follow-up"
        ]
        with pytest.raises(RuntimeError, match="transaction has ended"):
            await batch.enqueue(follow_up, In())
