"""What only the SQLite store has: addresses, a file, one write lock and connections of users."""

from __future__ import annotations

import asyncio
import contextlib
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from uuid import uuid4

import aiosqlite
import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from fronta import (
    Client,
    ConfigurationError,
    RunNotFound,
    Settings,
    State,
    Worker,
    sqlite,
    sqlite_file,
)
from fronta import worker as worker_module
from fronta.model import TaskFilter
from fronta.server import create_app
from fronta.sqlite_file import File, Unavailable
from fronta.sqlite_queue import claim as claim_tasks
from fronta.worker import EXIT_NOT_STORED
from tests.conftest import FAST, REPO, free_port, running, serve, wait_until
from tests.workers import In, limited_task, sleep_task

PROGRAM = """
import asyncio, sys, time
from fronta import Client, Worker
from tests.workers import In, sleep_task

async def main():
    started = time.perf_counter()
    async with Client("sqlite://") as client:
        await client.init()
        ids = [await client.enqueue(sleep_task, In(n=n)) for n in range(5)]
        await Worker(client, [sleep_task]).run(until_idle=True)
        print([(await client.get_task(i)).result["n"] for i in ids])
    print(time.perf_counter() - started, file=sys.stderr)

asyncio.run(main())
print("psycopg" in sys.modules)
"""


@pytest.fixture
def path(tmp_path) -> Path:
    path = tmp_path / "app.db"
    asyncio.run(Client(f"sqlite:///{path}").init())
    with contextlib.closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE orders (n)")
    return path


@pytest.fixture
def address(path) -> str:
    """The database of an application."""
    return f"sqlite:///{path}"


async def _succeeded(client, task_id):
    return (await client.get_task(task_id)).state is State.SUCCEEDED


async def _is_running(client, task_id):
    return (await client.get_task(task_id)).state is State.RUNNING


# ---------------------------------------------------------------------- addresses and the file


def test_a_small_program_needs_no_server_and_no_driver_of_one():
    run = subprocess.run(  # noqa: S603  # this interpreter, fixed program
        [sys.executable, "-c", PROGRAM], cwd=REPO, capture_output=True, text=True, check=False
    )
    assert run.stdout.splitlines() == ["[0, 1, 2, 3, 4]", "False"], run.stderr


async def test_each_client_without_a_path_has_its_own_database_until_it_is_gone():
    one, other = Client("sqlite://"), Client("sqlite://")
    for client in (one, other):
        await client.init()
        async with client:
            await client.enqueue(sleep_task, In())
    async with one:  # open again: its tasks are still there
        assert len(await one.list_tasks()) == 1
    folder = one.store._file.path.parent
    del client, one
    assert not folder.exists()


async def test_the_address_is_relative_with_three_slashes_and_absolute_with_four(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    await Client("sqlite:///app.db").init()
    async with Client(f"sqlite:///{tmp_path}/app.db") as client:
        await client.enqueue(sleep_task, In())


@pytest.mark.parametrize(
    ("address", "message"),
    [
        ("sqlite:app.db", "not a SQLite address"),
        ("sqlite:///", "not a SQLite address"),
        ("sqlite:///:memory:", "not a SQLite address"),
        ("sqlite:///app.db?mode=ro", "not a SQLite address"),
        ("sqlite:////no/such/directory/app.db", "there is no directory"),
        ("sqlite:////proc/app.db", "must be writable|unable to open"),
    ],
)
async def test_an_address_that_cannot_work_is_refused(address, message):
    with pytest.raises((ConfigurationError, Unavailable), match=message):
        await Client(address).init()


async def test_a_file_of_something_else_is_refused(tmp_path):
    (tmp_path / "app.db").write_text("no database, but the notes of somebody")
    with pytest.raises(ConfigurationError, match=r"cannot open .*app.db: file is not a database"):
        await Client(f"sqlite:///{tmp_path}/app.db").init()


async def test_a_database_without_the_tables_says_how_to_create_them(tmp_path):
    async with Client(f"sqlite:///{tmp_path}/new.db") as client:
        with pytest.raises(ConfigurationError, match="run `fronta db init`"):
            await Worker(client, [sleep_task]).run()


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write everywhere")
async def test_a_read_only_file_or_directory_is_refused(path, address):
    for target, mode in ((path, 0o400), (path.parent, 0o500)):
        before = target.stat().st_mode
        target.chmod(mode)
        try:
            with pytest.raises(ConfigurationError, match="must be writable"):
                await Client(address).open()
        finally:
            target.chmod(before)
    async with Client(address) as client:
        await client.stats()


async def test_subscriptions_name_the_database_that_has_them(address):
    async with Client(address) as client:
        with pytest.raises(ConfigurationError, match="PostgreSQL"):
            async with client.subscribe("orders"):
                pass


class Orders:
    """A workflow."""

    async def on_events(self, run, events):
        raise NotImplementedError


async def test_a_listener_tells_when_it_begins_to_see_the_commits(address, monkeypatch):
    look, broken, heard = sqlite._news, [], []

    def news(seen, db):
        if broken:
            raise broken.pop()
        return look(seen, db)

    async def has(count):
        return len(heard) == count

    monkeypatch.setattr(sqlite, "_news", news)
    monkeypatch.setattr(sqlite, "_LISTEN_RETRY_S", 0.01)
    async with Client(address) as client:
        listening = asyncio.create_task(client.store.listen(heard.append))
        await wait_until(lambda: has(1))
        async with client.store.short() as tx:
            await client.store.publish_types(tx, [sleep_task.spec])
        await wait_until(lambda: has(2))
        broken.append(sqlite3.OperationalError("disk I/O error"))
        await wait_until(lambda: has(3))
        listening.cancel()
    assert [hint.kind for hint in heard] == ["missed", "task", "missed"]


async def test_workflow_runs_name_the_database_that_has_them(address):
    async with Client(address) as client:
        with pytest.raises(ConfigurationError, match="need PostgreSQL"):
            async with client.run(Orders(), "order-1"):
                pass
        async with client.transaction() as tx:
            with pytest.raises(ConfigurationError, match="need PostgreSQL"):
                async with tx.run(Orders(), "order-1"):
                    pass
        with pytest.raises(ConfigurationError, match="need PostgreSQL"):
            await Worker(client, [sleep_task], workflows=[Orders()]).run()
        assert await client.list_runs() == (await client.stats()).workflows == []
        await client.enqueue(sleep_task, In())  # nothing holds the lock
        assert await client.list_tasks(run_id=1) == []  # the task belongs to no run
        with pytest.raises(RunNotFound):
            await client._get_run(1)
        with pytest.raises(ConfigurationError, match="need PostgreSQL"):
            await client.cancel_run(1)


async def test_many_processes_can_create_the_tables_at_the_same_time(tmp_path):
    clients = [Client(f"sqlite:///{tmp_path}/app.db") for _ in range(8)]
    await asyncio.gather(*(client.init() for client in clients))
    async with clients[0] as client:
        await client.enqueue(sleep_task, In())


def _left(path: Path) -> list[str]:
    """The threads of clients and the descriptors of the file."""
    found = [t.name for t in threading.enumerate() if t.name.startswith("fronta-sqlite")]
    for fd in Path("/proc/self/fd").iterdir():
        with contextlib.suppress(FileNotFoundError):  # the one that has listed the others
            found.append(str(fd.readlink()))
    return [name for name in found if name.startswith(("fronta", str(path)))]


async def _nothing_left(path: Path) -> None:
    async def nothing() -> bool:
        return not _left(path)

    await wait_until(nothing)


async def test_a_closed_client_leaves_no_thread_and_no_open_file(address, path, monkeypatch):
    client = Client(address)
    async with client:
        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
        assert _left(path)
    await _nothing_left(path)
    connect = File.connect

    def slowly(self, limit_s):
        time.sleep(0.2)
        return connect(self, limit_s)

    monkeypatch.setattr(File, "connect", slowly)
    opening = asyncio.create_task(client.open())
    for _ in range(3):  # again and again
        await asyncio.sleep(0.02)
        opening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await opening
    await _nothing_left(path)


async def test_close_lets_a_transaction_and_an_operation_end(address, path, monkeypatch):
    monkeypatch.setattr(sqlite, "_OPEN_TRANSACTIONS", 1)
    client = Client(address)
    await client.open()
    async with client.transaction() as tx, client.store.short() as short:
        waits = asyncio.create_task(client.transaction().__aenter__())
        await asyncio.sleep(0.05)
        await client.close()
        with pytest.raises(Unavailable, match="the client was closed"):
            await waits
        with pytest.raises(RuntimeError, match="not open"):
            await client.enqueue(sleep_task, In())
        async with client:  # open again, with other connections
            assert await client.list_tasks() == []
        await tx.enqueue(sleep_task, In(n=1))
        assert await client.store.list_tasks(short, TaskFilter()) == []
    await _nothing_left(path)
    async with client:
        assert len(await client.list_tasks()) == 1


@pytest.mark.parametrize("encoding", ["UTF-16le", "UTF-16be"])
async def test_the_application_can_have_chosen_another_encoding(tmp_path, encoding):
    with contextlib.closing(sqlite3.connect(tmp_path / "app.db")) as db:
        db.execute(f"PRAGMA encoding = '{encoding}'")
        db.execute("CREATE TABLE orders (id INTEGER)")
    async with Client(f"sqlite:///{tmp_path}/app.db") as client:
        await client.init()
        inputs, keys = [In(n=n) for n in range(3)], ["a", "\U0001f6f6é", "a"]
        ids = await client.enqueue_many(sleep_task, inputs, key=keys)
        assert ids == [1, 2, 1]
        async with _aiosqlite(tmp_path / "app.db") as (conn, _execute, _commit):
            conn.text_factory = bytes
            assert await client.bind(conn).enqueue_many(sleep_task, inputs, key=keys) == ids
        await Worker(client, [sleep_task]).run(until_idle=True)
        assert [(await client.get_task(i)).result["n"] for i in ids[:2]] == [0, 1]


@pytest.mark.parametrize("replaced", [False, True])
async def test_nothing_is_stored_in_a_file_that_nobody_can_open_any_more(address, path, replaced):
    gone = pytest.raises(Unavailable, match="deleted or replaced while it was open")
    async with Client(address) as client:
        async with client.transaction() as tx:
            await tx.enqueue(sleep_task, In())
        away = path.rename(path.with_name("away.db"))
        if replaced:
            path.write_bytes(away.read_bytes())
        with gone:
            await client.enqueue(sleep_task, In())
        with gone:
            await client.list_tasks()
        with gone:
            async with client.transaction():
                pass
        away.rename(path)
        await client.enqueue(sleep_task, In())
        assert len(await client.list_tasks()) == 2


async def test_a_claim_takes_not_more_bytes_than_its_limit(address):
    inputs = [In(key="é" * 150_000) for _ in range(4)]  # 300,000 bytes each
    async with Client(address) as client, client.store.short() as tx:
        await client.store.publish_types(tx, [sleep_task.spec])
        await client.enqueue_many(sleep_task, inputs)
        assert len((await client.store.claim(tx, ["sleep"], "w", 30, 10)).tasks) == 1


# ---------------------------------------------------------------------- one answer for each write


async def _stored(client) -> tuple[int, int]:
    """The rows of the application and the tasks."""
    return await _orders(client), len(await client.list_tasks())


@pytest.mark.parametrize("ends", ["limit", "cancelled"])
async def test_a_write_that_ends_too_late_is_not_stored(address, ends):
    def late(db):
        db.execute("INSERT INTO orders VALUES (1)")
        time.sleep(0.4)

    async def write():
        async with asyncio.timeout(None if ends == "limit" else 0.2):
            await writer.write(late, 0.2 if ends == "limit" else 30)

    async with Client(address) as client:
        writer = client.store._connections.writer
        writer._thread.submit(time.sleep, 0.05)  # so that both are in one commit
        task_id, error = await asyncio.gather(
            client.enqueue(sleep_task, In()), write(), return_exceptions=True
        )
        assert isinstance(error, Unavailable if ends == "limit" else TimeoutError)
        assert [t.id for t in await client.list_tasks()] == [task_id]
        await client.enqueue(sleep_task, In())
        assert await _stored(client) == (0, 2)


async def test_a_commit_that_has_begun_gives_its_answer_or_says_that_nobody_knows(
    address, monkeypatch
):
    commit = sqlite_file._commit

    def slowly(db):
        time.sleep(0.6)
        commit(db)

    monkeypatch.setattr(sqlite_file, "_commit", slowly)
    for limit_s, answers in ((0.4, True), (0.2, False)):
        settings = Settings(dsn=address, **{**FAST, "statement_timeout_s": limit_s})
        async with Client(settings=settings) as client:
            unknown = pytest.raises(Unavailable, match="nobody knows")
            with contextlib.nullcontext() if answers else unknown:
                await client.enqueue(sleep_task, In())
    async with Client(address) as client:
        assert await _stored(client) == (0, 2)


async def _end_by_a_conflict(tx):
    with pytest.raises(sqlite3.IntegrityError):
        await tx.conn.execute("INSERT OR ROLLBACK INTO orders VALUES (1)")


async def _end_by_a_cancelled_call(tx):
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await tx.conn.write(lambda _: time.sleep(0.2))


@pytest.mark.parametrize("end", [_end_by_a_conflict, _end_by_a_cancelled_call])
async def test_nothing_follows_the_end_of_a_transaction(address, end):
    async def goes_on(client):
        async with client.transaction() as tx:
            await tx.conn.execute("INSERT INTO orders VALUES (2)")
            await end(tx)
            with pytest.raises(sqlite3.OperationalError, match="Leave the block"):
                await tx.enqueue(sleep_task, In())
            with pytest.raises(sqlite3.OperationalError, match="Leave the block"):
                await tx.conn.execute("INSERT INTO orders VALUES (3)")

    async with Client(address) as client:
        async with client.transaction() as tx:
            await tx.conn.execute("CREATE UNIQUE INDEX one ON orders (n)")
            await tx.conn.execute("INSERT INTO orders VALUES (1)")
        with pytest.raises(sqlite3.OperationalError, match="nothing of this transaction is stored"):
            await goes_on(client)
        assert await _stored(client) == (1, 0)


# ---------------------------------------------------------------------- the write lock


async def test_no_call_of_sqlite_runs_on_the_event_loop(address, monkeypatch):
    threads = set()

    class Watched(sqlite3.Connection):
        def execute(self, *args):
            threads.add(threading.get_ident())
            return super().execute(*args)

    connect = sqlite3.connect
    monkeypatch.setattr(
        sqlite3, "connect", lambda *args, **kwargs: connect(*args, factory=Watched, **kwargs)
    )
    async with Client(address) as client:
        await client.init()
        await client.set_limit("service", running=2, running_per_key=1, rate=1000)
        async with client.transaction() as tx:
            await tx.conn.execute("INSERT INTO orders VALUES (1)")
            await tx.enqueue(limited_task, In(), limit_key="a")
        for n in range(5):
            await client.enqueue(limited_task, In(n=n), limit_key="a")
        await client.enqueue_many(limited_task, [In(), In()], key="b")
        assert await client.cancel(await client.enqueue(sleep_task, In())) is State.CANCELLED
        await Worker(client, [limited_task, sleep_task]).run(until_idle=True)
        await client.stats()
        await client.pause(task="sleep")
    assert len(threads) >= 3
    assert threading.get_ident() not in threads


async def test_leases_stay_while_the_application_writes_most_of_the_time(address, path):
    """Its transactions are shorter than a third of a lease, with short breaks between them."""
    stop = threading.Event()

    def write() -> None:
        with contextlib.closing(sqlite3.connect(path, autocommit=True, timeout=30)) as db:
            while not stop.is_set():
                db.execute("BEGIN IMMEDIATE")
                db.execute("INSERT INTO orders VALUES (1)")
                time.sleep(0.25)
                db.execute("COMMIT")
                time.sleep(0.02)

    settings = Settings(dsn=address, **{**FAST, "lease_s": 2.0, "heartbeat_s": 0.5})
    async with Client(settings=settings) as client:
        async with running(Worker(client, [sleep_task])):
            task_id = await client.enqueue(sleep_task, In(sleep_s=5))
            writing = asyncio.create_task(asyncio.to_thread(write))
            try:
                await wait_until(lambda: _succeeded(client, task_id), timeout=15)
            finally:
                stop.set()
                await writing
        assert (await client.get_task(task_id)).attempt == 1


async def test_a_lock_that_stays_is_an_error_with_a_reason_and_later_all_works(address, path):
    settings = Settings(dsn=address, **{**FAST, "statement_timeout_s": 0.3})
    async with Client(settings=settings) as client:
        with contextlib.closing(sqlite3.connect(path, autocommit=True)) as db:
            db.execute("BEGIN IMMEDIATE")
            with pytest.raises(Unavailable, match=r"app.db: no commit within 0.3 s; another"):
                await client.enqueue(sleep_task, In(n=1))
            with pytest.raises(Unavailable, match="another connection holds the write lock"):
                async with client.transaction():
                    pass
            assert await client.list_tasks() == []  # reads do not wait
            db.execute("COMMIT")
        task_id = await client.enqueue(sleep_task, In(n=2))
        assert [t.id for t in await client.list_tasks()] == [task_id]  # the first was given up


@pytest.mark.parametrize("returns", [False, True])
async def test_a_stopped_worker_does_not_wait_for_ever_for_the_lock(address, path, returns):
    async with Client(settings=Settings(dsn=address, **FAST)) as client:
        worker = Worker(client, [sleep_task])
        run = asyncio.create_task(worker.run())
        task_id = await client.enqueue(sleep_task, In(sleep_s=0.5))
        await wait_until(lambda: _is_running(client, task_id))
        with contextlib.closing(sqlite3.connect(path, autocommit=True)) as db:
            db.execute("BEGIN IMMEDIATE")
            await asyncio.sleep(1)
            worker.request_shutdown()
            if returns:
                await asyncio.sleep(2)
                db.execute("COMMIT")
            assert await asyncio.wait_for(run, 15) == (0 if returns else EXIT_NOT_STORED)
        assert await _succeeded(client, task_id) == returns


async def test_the_server_says_try_again_while_the_file_is_locked(address, path):
    settings = Settings(dsn=address, **{**FAST, "statement_timeout_s": 0.3, "server_token": "t"})
    async with Client(settings=settings) as client, client.store.short() as tx:
        await client.store.publish_types(tx, [sleep_task.spec])
    body, bearer = {"type": "sleep", "input": {}}, {"Authorization": "Bearer t"}
    async for base in serve(create_app(Client(settings=settings)), free_port()):
        async with httpx.AsyncClient(base_url=base, headers=bearer) as http:
            with contextlib.closing(sqlite3.connect(path, autocommit=True)) as db:
                db.execute("BEGIN IMMEDIATE")
                response = await http.post("/api/v1/tasks", json=body)
                assert (response.status_code, response.headers["retry-after"]) == (503, "5")
                assert (await http.get("/api/v1/stats")).status_code == 200
            assert (await http.post("/api/v1/tasks", json=body)).status_code == 201


async def test_a_call_that_would_wait_for_its_own_transaction_is_refused(address):
    async with Client(address) as client:
        async with client.transaction() as tx:
            with pytest.raises(RuntimeError, match="Use the transaction object"):
                await client.enqueue(sleep_task, In())
            with pytest.raises(RuntimeError, match="Use the transaction object"):
                async with client.transaction():
                    pass
            assert await client.list_tasks() == []  # a read sees the state before
            elsewhere = asyncio.create_task(client.enqueue(sleep_task, In()))
            await tx.enqueue(sleep_task, In())
        await elsewhere
        assert len(await client.list_tasks()) == 2


async def test_a_full_disk_fails_only_what_does_not_fit(address, monkeypatch):
    connect = File.connect

    def small(self, limit_s):
        db = connect(self, limit_s)
        db.execute("PRAGMA max_page_count = 100")
        return db

    monkeypatch.setattr(File, "connect", small)
    async with Client(address) as client:
        small_ones = [client.enqueue(sleep_task, In(n=n)) for n in range(10)]
        large = client.enqueue(sleep_task, In(key="x" * 500_000))
        *ids, error = await asyncio.gather(*small_ones, large, return_exceptions=True)
        assert isinstance(error, Unavailable)
        assert "full" in str(error)
        await Worker(client, [sleep_task]).run(until_idle=True)
        for task_id in ids:
            assert await _succeeded(client, task_id)


@pytest.mark.parametrize("shape", ["paused", "full limit", "due later", "full key"])
async def test_a_claim_does_not_read_the_tasks_that_cannot_start(address, shape):
    """Counted in instructions of SQLite: a time would depend on the machine."""

    def claim(db) -> int:
        tens = 0

        def count() -> int:
            nonlocal tens
            tens += 1
            return 0

        db.set_progress_handler(count, 10)
        try:
            rows, _ = claim_tasks(
                db, ["limited", "sleep"], 1, worker="w", lease_s=30, token=uuid4()
            )
        finally:
            db.set_progress_handler(None, 0)
        assert [row[1] for row in rows] == ["sleep"]
        return tens

    insert = """
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
        INSERT INTO fronta_tasks (type, state, priority, input, max_attempts, run_at, limit_key)
        SELECT 'limited', 'queued', 5, '{}', 1, ?, 'k' FROM n
    """
    async with Client(address) as client:
        await client.set_limit("service", running=1 if shape == "full limit" else 9)
        async with client.store.short() as tx:
            await client.store.publish_types(tx, [limited_task.spec, sleep_task.spec])
            if shape in ("full limit", "full key"):
                await client.enqueue(limited_task, In(), limit_key="k")
                await client.store.claim(tx, ["limited"], "w", 30, 1)
            if shape == "full key":
                await client.set_limit("service", running=9, running_per_key=1)
            if shape == "paused":
                await client.pause(task="limited")
            later = 3600 if shape == "due later" else -1
            instructions = []
            for more in (100, 20_000):
                await tx.execute(insert, (more, time.time() + later))
                for _ in range(1 + (more // 500 if shape == "full key" else 0)):
                    await client.enqueue(sleep_task, In())
                    await client.store.claim(tx, ["limited"], "w", 30, 1)  # parks a full key
                await client.enqueue(sleep_task, In())
                instructions.append(await tx.write(claim))
        assert instructions[1] < 1.5 * instructions[0] + 20


# ---------------------------------------------------------------------- bind


@contextlib.asynccontextmanager
async def _sqlite3(path, **options):
    with contextlib.closing(sqlite3.connect(path, **options)) as db:

        async def commit():
            db.commit()

        yield db, db.execute, commit


@contextlib.asynccontextmanager
async def _aiosqlite(path, **options):
    async with aiosqlite.connect(path, **options) as db:
        yield db, db.execute, db.commit


@contextlib.asynccontextmanager
async def _sqlalchemy(path, **options):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}", **options)
    async with AsyncSession(engine) as session:
        raw = await (await session.connection()).get_raw_connection()
        yield raw.driver_connection, lambda sql: session.execute(text(sql)), session.commit
    await engine.dispose()


async def _orders(client):
    async with client.transaction() as tx:
        return (await (await tx.conn.execute("SELECT count(*) FROM orders")).fetchone())[0]


@pytest.fixture
def no_looks(monkeypatch):
    """A worker wakes up only for a hint or for a time that it knows."""
    monkeypatch.setattr(worker_module, "_FIRST_LOOK_S", 60)
    monkeypatch.setattr(worker_module, "LOOK_S", 60)


@pytest.mark.usefixtures("no_looks")
@pytest.mark.parametrize("committed", [True, False])
@pytest.mark.parametrize(
    ("connect", "options"),
    [
        (_sqlite3, {}),
        (_sqlite3, {"isolation_level": "IMMEDIATE"}),
        (_sqlite3, {"autocommit": False}),
        (_aiosqlite, {}),
        (_aiosqlite, {"autocommit": False}),
        (_sqlalchemy, {}),
    ],
)
async def test_a_bound_task_has_the_fate_of_the_transaction_of_the_application(
    address, path, connect, options, committed
):
    settings = Settings(dsn=address, **FAST)
    async with Client(settings=settings) as client, running(Worker(client, [sleep_task])):
        async with connect(path, **options) as (conn, execute, commit):
            task_id = await client.bind(conn).enqueue(sleep_task, In(), key="order-1")
            result = execute("INSERT INTO orders VALUES (1)")
            if not isinstance(result, sqlite3.Cursor):
                await result
            assert await client.bind(conn).enqueue(sleep_task, In(), key="order-1") == task_id
            assert await client.list_tasks() == []
            if committed:
                await commit()
                await wait_until(lambda: _succeeded(client, task_id), timeout=3)  # it heard of it
        assert len(await client.list_tasks()) == await _orders(client) == int(committed)


@pytest.mark.parametrize(
    ("connect", "options"),
    [
        (_sqlite3, {"isolation_level": None}),
        (_sqlite3, {"autocommit": True}),
        (_aiosqlite, {"isolation_level": None}),
        (_aiosqlite, {"autocommit": True}),
        (_sqlalchemy, {"isolation_level": "AUTOCOMMIT"}),
    ],
)
async def test_a_connection_that_commits_by_itself_needs_a_begin(address, path, connect, options):
    async with Client(address) as client, connect(path, **options) as (conn, execute, _commit):
        with pytest.raises(ConfigurationError, match="execute BEGIN IMMEDIATE first"):
            await client.bind(conn).enqueue(sleep_task, In())
        assert await client.list_tasks() == []
        await client.enqueue(sleep_task, In())  # the refused connection holds no lock
        for sql in ("BEGIN IMMEDIATE", "COMMIT"):
            result = execute(sql)
            if not isinstance(result, sqlite3.Cursor):
                await result
            if sql != "COMMIT":
                await client.bind(conn).enqueue(sleep_task, In())
        assert len(await client.list_tasks()) == 2


@pytest.mark.parametrize("connect", [_sqlite3, _aiosqlite])
async def test_a_bound_call_adds_all_its_tasks_or_none(address, path, connect):
    """One task that the file refuses takes the whole call with it, but not the transaction."""
    async with Client(address) as client, connect(path) as (conn, _execute, commit):
        async with client.transaction() as tx:
            await tx.conn.execute(
                "CREATE TRIGGER no BEFORE INSERT ON fronta_tasks WHEN new.limit_key = 'bad'"
                " BEGIN SELECT RAISE(ABORT, 'refused'); END"
            )
        conn.row_factory, conn.text_factory = sqlite3.Row, bytes  # only for the application
        bound = client.bind(conn)
        first = await bound.enqueue(sleep_task, In(), key="b")
        keys, inputs = ["a", "b", None, "a", "é"], [In(n=n) for n in range(5)]
        with pytest.raises(sqlite3.IntegrityError, match="refused"):
            await bound.enqueue_many(sleep_task, inputs, limit_key=["c", "c", "c", "c", "bad"])
        ids = await bound.enqueue_many(sleep_task, inputs, key=keys)
        assert (ids[1], ids[3]) == (first, ids[0])
        assert first < ids[0] < ids[2] < ids[4]
        assert await bound.enqueue_many(sleep_task, inputs[:2], key=["é", "b"]) == [ids[4], first]
        assert await client.list_tasks() == []
        await commit()
        assert [t.id for t in reversed(await client.list_tasks())] == sorted(set(ids))
        assert [(await client.get_task(i)).input["n"] for i in ids] == [0, 0, 2, 0, 4]
        with pytest.raises(sqlite3.IntegrityError, match="refused"):
            await client.enqueue_many(sleep_task, inputs, limit_key=["c", "c", "c", "c", "bad"])
        assert len(await client.list_tasks()) == 4


async def test_bind_names_the_connections_that_it_takes(address):
    async with Client(address) as client:
        with pytest.raises(TypeError, match=r"sqlite3.Connection or aiosqlite.Connection.*got"):
            client.bind(object())
