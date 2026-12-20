"""Test infrastructure.

Each test that uses the database runs on both stores: the fixture `dsn` has two values. A test of
SQL plans, NOTIFY, sockets or row locks has the marker `postgres` and runs only there.

Tests on PostgreSQL need `FRONTA_TEST_DSN`, a maintenance DSN: the session creates its own database
(`fronta_test_<random>`), applies the schema, truncates the tables before every test, and drops the
database at the end. Nothing outside that database is ever touched. Without the DSN these
tests are skipped with a reason; under `CI` they fail instead.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest
import pytest_asyncio
import uvicorn
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from fronta import Client, Reason, Settings, State, Worker, sandbox
from fronta.model import Completion
from tests import sqlite_conn

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

MAINT_DSN = os.environ.get("FRONTA_TEST_DSN")
REPO = Path(__file__).resolve().parent.parent
FAST = {
    "heartbeat_s": 0.2,
    "lease_s": 1.0,
    "reaper_interval_s": 0.5,
    "poll_interval_s": 0.2,
    "grace_s": 1.0,
    "kill_timeout_s": 2.0,
    "concurrency": 5,
    "statement_timeout_s": 10.0,
    "connect_timeout_s": 5.0,
    "purge_interval_s": 3600.0,
    "attempt_timeout_s": 30.0,
    "backoff_s": 0.1,
}


def _require_dsn() -> str:
    if MAINT_DSN:
        return MAINT_DSN
    if os.environ.get("CI"):
        pytest.fail("FRONTA_TEST_DSN must be set in CI: database tests cannot be skipped there")
    pytest.skip("FRONTA_TEST_DSN is not set: database tests skipped")


@pytest.fixture(scope="session")
def test_dsn() -> Iterator[str]:
    maint = _require_dsn()
    name = f"fronta_test_{secrets.token_hex(4)}"
    with psycopg.connect(maint, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    dsn = make_conninfo(**{**conninfo_to_dict(maint), "dbname": name})
    asyncio.run(Client(dsn).init())
    try:
        yield dsn
    finally:
        with psycopg.connect(maint, autocommit=True) as conn:
            conn.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if "dsn" in metafunc.fixturenames:
        only = metafunc.definition.get_closest_marker("postgres")
        stores = ["postgres"] if only else ["postgres", "sqlite"]
        metafunc.parametrize("dsn", stores, indirect=True)


@pytest.fixture
def sqlite_dsn() -> Iterator[str]:
    """A new file in memory if possible: the leases of the tests are shorter than a slow fsync."""
    memory = Path("/dev/shm")  # noqa: S108  # a new private directory in it
    with tempfile.TemporaryDirectory(dir=memory if memory.is_dir() else None) as folder:
        dsn = f"sqlite:///{folder}/fronta.db"
        asyncio.run(Client(dsn).init())
        yield dsn


@pytest.fixture
def dsn(request: pytest.FixtureRequest) -> str:
    """The address of the test database, with empty tables."""
    if request.param == "sqlite":
        return str(request.getfixturevalue("sqlite_dsn"))
    test_dsn: str = request.getfixturevalue("test_dsn")
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        conn.execute(
            "TRUNCATE fronta.tasks, fronta.task_types, fronta.events, "
            "fronta.subscriptions, fronta.limits, fronta.pauses RESTART IDENTITY"
        )
    return test_dsn


@pytest.fixture
def settings(dsn: str) -> Settings:
    return Settings(dsn=dsn, **FAST)


@pytest_asyncio.fixture
async def client(settings: Settings) -> AsyncIterator[Client]:
    """The open client of a test, on an empty database."""
    async with Client(settings=settings) as c:
        yield c


@pytest_asyncio.fixture
async def conn(dsn: str) -> AsyncIterator[Any]:
    """A connection beside the client, to look into the tables and to drive store operations."""
    if dsn.startswith("sqlite:"):
        async with sqlite_conn.connect(dsn) as other:
            yield other
        return
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as c:
        yield c


def completion(row, outcome, data=None) -> Completion:
    """What a worker reports for `row`: `outcome` is "succeed", "release" or a `Reason`."""
    if isinstance(outcome, Reason):
        return Completion(row.id, row.token, "fail", outcome, data)
    return Completion(row.id, row.token, outcome, data=data)


async def settle(client, conn, row, outcome, data=None) -> State | None:
    """End one attempt as its worker would; None: the write came too late."""
    applied = await client.store.complete(conn, [completion(row, outcome, data)])
    return applied[0].state if applied else None


@contextlib.asynccontextmanager
async def running(worker: Worker[Any], *, start_timeout: float = 15) -> AsyncIterator[Worker[Any]]:
    """Run a worker in the background for the duration of the block; graceful shutdown after."""
    task = asyncio.create_task(worker.run())
    started = asyncio.create_task(worker.started.wait())
    done, _ = await asyncio.wait(
        {task, started}, timeout=start_timeout, return_when="FIRST_COMPLETED"
    )
    started.cancel()
    if task in done:
        task.result()  # raises the startup error
        msg = "worker exited before it started serving"
        raise AssertionError(msg)
    if not done:
        task.cancel()
        msg = "worker did not start in time"
        raise AssertionError(msg)
    try:
        yield worker
    finally:
        if not task.done():
            worker.request_shutdown()
        await asyncio.wait_for(task, 60)


@pytest.fixture
def run_worker() -> Callable[..., contextlib.AbstractAsyncContextManager[Worker[Any]]]:
    return running


@contextlib.asynccontextmanager
async def running_all(workers: list[Worker[Any]]) -> AsyncIterator[list[Worker[Any]]]:
    """Run a whole fleet of in-process workers for the duration of the block."""
    async with contextlib.AsyncExitStack() as stack:
        for worker in workers:
            await stack.enter_async_context(running(worker))
        yield workers


def leftover_sandboxes() -> list[int]:
    """Pids of every process still carrying a sandbox marker in its environment."""
    return [pid for pid, environ in sandbox._proc_environs() if b"FRONTA_SANDBOX_ID=" in environ]


async def wait_until(
    predicate: Callable[[], Awaitable[bool]], timeout: float = 10.0, interval: float = 0.05
) -> None:
    """Poll `predicate` until it is true; fail loudly after `timeout` seconds."""
    deadline = time.monotonic() + timeout
    while True:
        if await predicate():
            return
        if time.monotonic() > deadline:
            msg = f"condition not met within {timeout} s"
            raise AssertionError(msg)
        await asyncio.sleep(interval)


def worker_env(settings: Settings, **extra: str) -> dict[str, str]:
    """Environment for a subprocess worker mirroring `settings` (`FRONTA_*`)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("FRONTA_")}
    for key, value in settings.model_dump().items():
        if value is not None:
            env[f"FRONTA_{key.upper()}"] = str(value)
    env["PYTHONUNBUFFERED"] = "1"
    env.update(extra)
    return env


def fronta_cli() -> str:
    return str(Path(sys.executable).parent / "fronta")


def free_port() -> int:
    """An unused local TCP port for a test server."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def serve(app: Any, port: int) -> AsyncIterator[str]:
    """Run an ASGI app under uvicorn and yield its base URL once it is reachable."""
    instance = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    task = asyncio.create_task(instance.serve())
    base = f"http://127.0.0.1:{port}"
    async with httpx.AsyncClient() as client:
        for _ in range(100):
            try:
                await client.get(base + "/")
                break
            except httpx.ConnectError:
                await asyncio.sleep(0.05)
    try:
        yield base
    finally:
        instance.should_exit = True
        await asyncio.wait_for(task, 20)


def max_overlap(intervals: list[Any], key: str | None = None) -> int:
    """Largest number of intervals (optionally of one key) running at the same instant."""
    points = []
    for interval in intervals:
        if key is None or interval.key == key:
            points.append((interval.start, 1))
            points.append((interval.end, -1))
    points.sort(key=lambda point: (point[0], point[1]))
    current = peak = 0
    for _, delta in points:
        current += delta
        peak = max(peak, current)
    return peak


def spawn_worker(
    target: str, env: dict[str, str], stderr: int = subprocess.PIPE
) -> subprocess.Popen[bytes]:
    """Start `fronta worker <target>` from the repository root (so `tests.workers` imports)."""
    return subprocess.Popen(  # noqa: S603  # our own CLI, fixed argv
        [fronta_cli(), "worker", target],
        cwd=REPO,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=stderr,
    )


@pytest.fixture
def subprocess_worker(settings: Settings) -> Iterator[Callable[..., subprocess.Popen[bytes]]]:
    """Start subprocess workers and ensure that every one is reaped after the test."""
    procs: list[subprocess.Popen[bytes]] = []

    def start(target: str = "tests.subworkers:crash_worker", **env: str) -> subprocess.Popen[bytes]:
        proc = spawn_worker(target, worker_env(settings, **env))
        procs.append(proc)
        return proc

    yield start
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
