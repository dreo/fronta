"""Each connection loop pauses between its tries, and an outage leaves no long wait behind."""

import asyncio
import contextlib
import struct
from collections import Counter

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from fronta import Client, State, Worker
from fronta import worker as worker_module
from fronta.model import Hint
from tests.conftest import running, wait_until
from tests.workers import In, sleep_task

pytestmark = pytest.mark.postgres

_FULL = b"SFATAL\0VFATAL\0C53300\0Msorry, too many clients already\0\0"
_READY = b"Z\0\0\0\5"


class _Relay:
    """A server in front of PostgreSQL that can fail in four ways."""

    def __init__(self, dsn):
        self._dsn, self._to = dsn, conninfo_to_dict(dsn)
        self._open = set()
        self._port = 0
        self.mode = "works"

    async def start(self):
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", self._port)
        self._port = self._server.sockets[0].getsockname()[1]

    def stop(self):
        self._server.close()

    def client(self):
        dsn = make_conninfo(self._dsn, host="127.0.0.1", port=self._port, sslmode="disable")
        return Client(dsn)

    def cut(self):
        for writer in self._open:
            writer.transport.abort()

    async def _serve(self, reader, writer):
        if self.mode == "full":
            await reader.read(1000)
            writer.write(b"E" + struct.pack("!i", len(_FULL) + 4) + _FULL)
            writer.close()
            return
        queries = {"closes after the login": 0, "closes after one query": 1}.get(self.mode, 1e9)
        host, port = self._to["host"], self._to["port"]
        up_reader, up_writer = await (
            asyncio.open_unix_connection(f"{host}/.s.PGSQL.{port}")
            if host.startswith("/")
            else asyncio.open_connection(host, port)
        )
        pair = {writer, up_writer}
        self._open |= pair

        async def copy(source, to, ready):
            while data := await source.read(65536):
                to.write(data)
                await to.drain()
                ready -= data.count(_READY)
                if ready < 0:
                    break

        copies = [
            asyncio.create_task(copy(reader, up_writer, 1e9)),
            asyncio.create_task(copy(up_reader, writer, queries)),
        ]
        await asyncio.wait(copies, return_when=asyncio.FIRST_COMPLETED)
        for each in copies:
            each.cancel()
        await asyncio.gather(*copies, return_exceptions=True)
        self._open -= pair
        for each in pair:
            each.close()


@pytest.fixture
async def relay(dsn):
    relay = _Relay(dsn)
    await relay.start()
    yield relay
    relay.stop()
    relay.cut()


@pytest.fixture
def tries(monkeypatch):
    """How often each kind of connection was tried."""
    counted = Counter()
    connect = psycopg.AsyncConnection.connect.__func__

    async def count(cls, conninfo="", **kwargs):
        counted[kwargs.get("application_name")] += 1
        return await connect(cls, conninfo, **kwargs)

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", classmethod(count))
    return counted


@pytest.mark.parametrize(
    "mode", ["refuses", "full", "closes after the login", "closes after one query"]
)
async def test_the_tries_of_each_loop_become_rare(client, relay, tries, mode):
    behind = relay.client()

    async def use():
        while True:
            with contextlib.suppress(psycopg.Error, OSError):
                await behind.list_tasks()
            await asyncio.sleep(0.005)

    async def wake():  # not in `use()`, which waits for the pool
        while True:
            behind.store.wake([Hint("task", "sleep")])
            await asyncio.sleep(0.005)

    async with running(Worker(behind, [sleep_task])):
        using = [asyncio.create_task(each) for each in (wake(), *(use() for _ in range(5)))]
        await asyncio.sleep(0.5)
        relay.mode = mode
        if mode == "refuses":
            relay.stop()
        relay.cut()
        tries.clear()
        await asyncio.sleep(3)
        seen = {name: tries[f"fronta-{name}"] for name in ("client", "hints", "listener")}
        assert all(3 <= count <= 9 for count in seen.values()), seen  # 0.1 s, doubled up to 1 s

        for each in using:
            each.cancel()
        relay.mode = "works"
        if mode == "refuses":
            await relay.start()
        task_id = await client.enqueue(sleep_task, In())

        async def succeeded():
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(succeeded, timeout=4)


async def test_a_listener_that_is_back_ends_the_wait_for_a_lost_claim(
    client, conn, dsn, monkeypatch
):
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 60)
    worker = Worker(Client(dsn), [sleep_task])
    store = worker.client.store
    claim, release, failed = store.claim, store.release_claim, asyncio.Event()

    async def lost(*args, **kwargs):
        if not (await claim(*args, **kwargs)).tasks:
            return worker_module.Claim([])
        monkeypatch.setattr(store, "claim", claim)
        raise psycopg.OperationalError

    async def fail_once(*_args):
        monkeypatch.setattr(store, "release_claim", release)
        failed.set()
        raise psycopg.OperationalError

    monkeypatch.setattr(store, "claim", lost)
    monkeypatch.setattr(store, "release_claim", fail_once)
    task_id = await client.enqueue(sleep_task, In())
    async with running(worker):
        await asyncio.wait_for(failed.wait(), 10)
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = current_database() AND application_name = 'fronta-listener'"
        )

        async def succeeded():
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(succeeded, timeout=10)


async def test_the_pause_between_two_looks_is_at_most_one_second(client, monkeypatch):
    """A task whose hint got lost starts within this time."""
    wait_for, pauses = asyncio.wait_for, []

    async def record(awaitable, timeout):
        if asyncio.current_task() is run and awaitable.__qualname__ == "Event.wait":
            pauses.append(timeout)
        return await wait_for(awaitable, timeout)

    monkeypatch.setattr(worker_module.random, "uniform", lambda _low, high: high)
    monkeypatch.setattr(asyncio, "wait_for", record)
    worker = Worker(client, [sleep_task])
    run = asyncio.create_task(worker.run())
    await asyncio.sleep(3)
    worker.request_shutdown()
    await run
    assert max(pauses) == worker_module.LOOK_S == 1
