"""One client is one database: opening, sharing, closing, and the transactions of both owners."""

from __future__ import annotations

import asyncio
import contextlib
import secrets

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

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


async def _succeeded(client, task_id):
    return (await client.get_task(task_id)).state is State.SUCCEEDED


# ---------------------------------------------------------------- lifecycle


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


async def test_a_client_stays_open_until_its_last_user_has_closed_it(dsn, conn):
    client = Client(settings=Settings(dsn=dsn, **FAST))
    await asyncio.gather(*(client.open() for _ in range(3)))
    async with running(Worker(client, [sleep_task])):
        await client.close()
    await client.close()
    assert "fronta-client" in await names(conn)
    await client.stats()
    await client.close()
    assert not await names(conn)
    with pytest.raises(RuntimeError, match="not open"):
        await client.stats()
    await client.close()  # one too many does no harm
    async with client:
        await client.stats()


def test_a_client_of_a_module_serves_one_event_loop_after_the_other(dsn):
    client = Client(dsn)

    async def use():
        async with client:
            return await client.enqueue(sleep_task, In())

    assert asyncio.run(use()) < asyncio.run(use())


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

    async def disconnected():
        return not await names(conn)

    await wait_until(disconnected)


# ---------------------------------------------------------------- transactions


async def test_a_transaction_commits_tasks_and_own_writes_together(client, conn):
    await conn.execute("CREATE TABLE orders (id int)")
    try:
        async with client.transaction() as tx:
            await tx.conn.execute("INSERT INTO orders VALUES (%s)", (1,))
            task_id = await tx.enqueue(sleep_task, In(n=1), key="order-1")
            with pytest.raises(TaskNotFound):
                await client.get_task(task_id)  # not committed yet
        with pytest.raises(RuntimeError, match="transaction has ended"):
            await tx.enqueue(sleep_task, In())

        class Declined(Exception):
            pass

        async def decline():
            async with client.transaction() as tx:
                await tx.conn.execute("INSERT INTO orders VALUES (%s)", (2,))
                await tx.enqueue(sleep_task, In(n=2))
                raise Declined

        with pytest.raises(Declined):
            await decline()
        assert [t.id for t in await client.list_tasks()] == [task_id]
        assert await (await conn.execute("SELECT id FROM orders")).fetchall() == [(1,)]
    finally:
        await conn.execute("DROP TABLE orders")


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


async def test_workers_hear_of_a_task_after_its_commit_and_not_after_a_rollback(client, dsn):
    """Both owners of a commit: `transaction()` and `bind()`."""
    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener,
        await psycopg.AsyncConnection.connect(dsn, row_factory=dict_row) as caller,
    ):
        await listener.execute("LISTEN fronta_wake")

        async def heard(timeout):
            return [n.payload async for n in listener.notifies(timeout=timeout, stop_after=1)]

        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
            assert await heard(0.3) == []
        assert await heard(2) == ["sleep"]
        await client.bind(caller).enqueue(sleep_task, In())
        assert await heard(0.3) == []
        await caller.commit()
        assert await heard(2) == ["sleep"]
        await client.bind(caller).enqueue(sleep_task, In())
        await caller.rollback()
        assert await heard(0.3) == []
        await caller.set_autocommit(True)
        await client.bind(caller).enqueue(sleep_task, In())  # commits by itself
        assert await heard(2) == ["sleep"]
    assert len(await client.list_tasks()) == 3


async def test_bind_names_the_connection_that_it_needs(client, dsn):
    with (
        psycopg.connect(dsn) as sync,
        pytest.raises(TypeError, match=r"psycopg AsyncConnection.*got psycopg\.Connection"),
    ):
        client.bind(sync)


async def test_a_lost_connection_fails_its_transaction_and_the_client_goes_on(client, conn):
    async def lose():
        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE application_name = 'fronta-transaction' AND datname = current_database()"
            )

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
            "follow-up"
        ]
        with pytest.raises(RuntimeError, match="transaction has ended"):
            await batch.enqueue(follow_up, In())
