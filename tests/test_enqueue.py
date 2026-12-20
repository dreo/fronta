"""Enqueue: ids, caps, run_at, retries, caller transactions, dedupe, notifications."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row, namedtuple_row

from fronta import (
    Client,
    ConfigurationError,
    InvalidInput,
    PayloadTooLarge,
    Settings,
    State,
    TaskNotFound,
    Worker,
    task,
)
from fronta.model import NewTask
from tests.conftest import FAST, settle, wait_until
from tests.workers import In, sleep_task


async def publish(client, conn, *definitions):
    for definition in definitions:
        await client.store.publish_types(conn, [definition.spec])


async def test_ids_are_monotonic(client, conn):
    await publish(client, conn, sleep_task)
    ids = [await client.enqueue(sleep_task, In(n=i)) for i in range(5)]
    assert ids == sorted(ids)
    assert len(set(ids)) == 5


async def test_enqueue_stores_the_json_input_and_the_options(client, conn):
    await publish(client, conn, sleep_task)
    task_id = await client.enqueue(
        sleep_task, In(n=7, key="k"), priority=3, limit_key="ck", retries=4
    )
    row = await client.get_task(task_id)
    assert row is not None
    assert row.state is State.QUEUED
    assert row.input == {"n": 7, "sleep_s": 0.0, "key": "k"}
    assert row.priority == 3
    assert row.limit_key == "ck"
    assert (row.attempt, row.max_attempts, row.reason) == (0, 5, None)
    assert row.token is None


async def test_a_task_has_no_retries_unless_the_caller_asks(client, conn):
    await publish(client, conn, sleep_task)
    assert (await client.get_task(await client.enqueue(sleep_task, In()))).max_attempts == 1
    async with client.transaction() as tx:
        bound = await tx.enqueue(sleep_task, In(), retries=2)
    assert (await client.get_task(bound)).max_attempts == 3


async def test_dict_input_is_validated_against_the_model(client, conn):
    await publish(client, conn, sleep_task)
    task_id = await client.enqueue(sleep_task, {"n": 1})
    assert (await client.get_task(task_id)).input["n"] == 1
    with pytest.raises(ValueError, match="validation error"):
        await client.enqueue(sleep_task, {"n": "not a number"})


async def test_over_cap_payload_is_rejected_at_enqueue(client, conn):
    await publish(client, conn, sleep_task)
    with pytest.raises(PayloadTooLarge, match="payload is"):
        await client.enqueue(sleep_task, In(key="x" * (client.settings.payload_cap + 1)))


async def test_nul_in_the_input_is_rejected_as_unstorable(client, conn):
    await publish(client, conn, sleep_task)
    with pytest.raises(ValueError, match="NUL"):
        await client.enqueue(sleep_task, In(key="a\x00b"))


async def test_naive_run_at_is_rejected(client, conn):
    await publish(client, conn, sleep_task)
    with pytest.raises(ValueError, match="timezone"):
        await client.enqueue(sleep_task, In(), run_at=datetime(2030, 1, 1))  # noqa: DTZ001


@pytest.mark.parametrize(
    "run_at",
    [
        datetime(9999, 12, 31, 23, tzinfo=timezone(timedelta(hours=-5))),  # 10000 in UTC
        datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=14))),  # before the year 1 in UTC
        datetime.max.replace(tzinfo=UTC),
        datetime.min.replace(tzinfo=UTC),
    ],
)
async def test_a_run_at_that_no_list_could_read_again_is_refused(client, conn, run_at):
    await publish(client, conn, sleep_task)
    with pytest.raises(InvalidInput, match="run_at must be between"):
        await client.enqueue(sleep_task, In(), run_at=run_at)
    with pytest.raises(InvalidInput, match="run_at must be between"):
        await client.enqueue_many(sleep_task, [In()], run_at=run_at)
    async with client.transaction() as tx:
        with pytest.raises(InvalidInput, match="run_at must be between"):
            await tx.enqueue(sleep_task, In(), run_at=run_at)
    assert await client.list_tasks() == []


FIRST_AND_LAST = [datetime(1, 1, 2, tzinfo=UTC), datetime(9999, 12, 31, tzinfo=UTC)]


async def test_the_first_and_the_last_run_at_can_be_read_again(client, conn):
    await publish(client, conn, sleep_task)
    for end in FIRST_AND_LAST:
        await client.enqueue(sleep_task, In(), run_at=end)
    assert [t.run_at for t in reversed(await client.list_tasks())] == FIRST_AND_LAST


@pytest.mark.postgres
@pytest.mark.parametrize("zone", ["Pacific/Kiritimati", "Pacific/Midway"])
async def test_they_can_be_read_in_each_time_zone_of_a_session(client, conn, dsn, zone):
    await publish(client, conn, sleep_task)
    async with Client(make_conninfo(dsn, options=f"-c timezone={zone}")) as there:
        for end in FIRST_AND_LAST:
            await there.enqueue(sleep_task, In(), run_at=end)
        assert [t.run_at for t in reversed(await there.list_tasks())] == FIRST_AND_LAST


async def test_oversized_key_and_type_are_rejected_before_the_insert(client, conn):
    await publish(client, conn, sleep_task)
    with pytest.raises(ValueError, match="key must be"):
        await client.enqueue(sleep_task, In(), key="k" * 1025)
    with pytest.raises(ValueError, match="limit_key must be"):
        await client.enqueue(sleep_task, In(), limit_key="")
    with pytest.raises(ValueError, match="name must be"):
        await client.store.enqueue(conn, NewTask("t" * 256, "{}"), notify=False)


async def test_future_run_at_is_not_claimed_before_it_is_due(client, settings, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        soon = datetime.now(UTC) + timedelta(seconds=1.5)
        task_id = await client.enqueue(sleep_task, In(n=1), run_at=soon)
        await asyncio.sleep(0.8)
        assert (await client.get_task(task_id)).state is State.QUEUED
        await wait_until(
            lambda: _is(client, task_id, State.SUCCEEDED),
            timeout=settings.poll_interval_s + 5,
        )
    row = await client.get_task(task_id)
    assert row.started_at >= soon - timedelta(milliseconds=50)


@pytest.mark.postgres
async def test_bind_joins_the_callers_transaction_and_never_commits_it(client, conn, dsn):
    await publish(client, conn, sleep_task)
    async with await psycopg.AsyncConnection.connect(dsn) as caller:
        task_id = await client.bind(caller).enqueue(sleep_task, In(n=1))
        # Not visible to others while the caller's transaction is open...
        with pytest.raises(TaskNotFound):
            await client.get_task(task_id)
        await caller.rollback()
    with pytest.raises(TaskNotFound):
        await client.get_task(task_id)
    async with await psycopg.AsyncConnection.connect(dsn) as caller:
        task_id = await client.bind(caller).enqueue(sleep_task, In(n=2))
        await caller.commit()
    assert (await client.get_task(task_id)).state is State.QUEUED


@pytest.mark.postgres
async def test_wake_notification_fires_at_the_callers_commit_with_the_type(client, conn, dsn):
    await publish(client, conn, sleep_task)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener:
        await listener.execute("LISTEN fronta_wake")
        async with await psycopg.AsyncConnection.connect(dsn) as caller:
            await client.bind(caller).enqueue(sleep_task, In())
            notices = [n async for n in listener.notifies(timeout=0.5)]
            assert notices == []  # nothing before the commit
            await caller.commit()
        notices = [n async for n in listener.notifies(timeout=2, stop_after=1)]
    assert [n.payload for n in notices] == ["sleep"]


async def test_dedupe_twenty_concurrent_enqueues_with_one_key_make_one_row(client, conn):
    await publish(client, conn, sleep_task)
    ids = await asyncio.gather(
        *(client.enqueue(sleep_task, In(n=i), key="same") for i in range(20))
    )
    assert len(set(ids)) == 1
    cur = await conn.execute("SELECT count(*) FROM fronta.tasks")
    assert (await cur.fetchone())[0] == 1
    stored = (await client.get_task(ids[0])).input
    # A later duplicate returns the same id and never mutates the existing task.
    assert await client.enqueue(sleep_task, In(n=999), key="same", priority=7) == ids[0]
    row = await client.get_task(ids[0])
    assert row.input == stored
    assert row.priority == 0


async def test_dedupe_returns_the_existing_id_while_active_and_a_new_one_after_terminal(
    client, conn
):
    await publish(client, conn, sleep_task)
    first = await client.enqueue(sleep_task, In(n=1), key="k")
    assert await client.enqueue(sleep_task, In(n=2), key="k") == first
    row = (
        (await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=1)).tasks
        or [None]
    )[0]
    assert row is not None
    assert await client.enqueue(sleep_task, In(n=3), key="k") == first  # running still dedupes
    assert await settle(client, conn, row, "succeed", "null")
    second = await client.enqueue(sleep_task, In(n=4), key="k")
    assert second != first


async def test_keys_are_scoped_per_task_type(client, conn):
    await publish(client, conn, sleep_task)
    other = await client.store.enqueue(conn, NewTask("other", "{}", key="k"), notify=False)
    mine = await client.enqueue(sleep_task, In(), key="k")
    assert mine != other
    assert await client.enqueue(sleep_task, In(), key="k") == mine


async def test_enqueue_without_key_never_dedupes(client, conn):
    await publish(client, conn, sleep_task)
    ids = {await client.enqueue(sleep_task, In(n=1)) for _ in range(3)}
    assert len(ids) == 3


async def _is(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def test_priority_and_key_bounds_are_enforced_before_the_insert(client, conn):
    await publish(client, conn, sleep_task)
    ids = [
        await client.enqueue(sleep_task, In(), priority=-(2**31)),
        await client.enqueue(sleep_task, In(), priority=2**31 - 1),
        await client.enqueue(sleep_task, In(), key="é" * 512),  # exactly 1024 bytes
    ]
    assert len(set(ids)) == 3
    for kwargs, message in [
        ({"priority": 2**31}, "priority"),
        ({"priority": -(2**31) - 1}, "priority"),
        ({"retries": -1}, "retries"),
        ({"retries": 2**31 - 1}, "retries"),
        ({"retries": True}, "retries"),
        ({"retries": 1.5}, "retries"),
        ({"key": "é" * 513}, "key must be"),
        ({"key": "a\x00b"}, "NUL"),
        ({"limit_key": "\udcff"}, "Unicode"),
    ]:
        with pytest.raises(InvalidInput, match=message):
            await client.enqueue(sleep_task, In(), **kwargs)
    with pytest.raises(InvalidInput, match="surrogate"):
        await client.enqueue(sleep_task, In(key="\udcff"))
    cur = await conn.execute("SELECT count(*) FROM fronta.tasks")
    assert (await cur.fetchone())[0] == 3


@pytest.mark.postgres
async def test_bind_needs_no_dsn_and_no_open_client(client, conn, monkeypatch):
    monkeypatch.delenv("FRONTA_DSN", raising=False)
    await publish(client, conn, sleep_task)
    bare = Client()
    task_id = await bare.bind(conn).enqueue(sleep_task, In(n=1))
    assert (await client.get_task(task_id)).input["n"] == 1
    with pytest.raises(RuntimeError, match="not open"):
        await bare.enqueue(sleep_task, In(n=2))
    with pytest.raises(ConfigurationError, match="FRONTA_DSN"):
        await bare.open()  # only connections of its own need a DSN


async def test_the_client_of_a_handler_uses_the_workers_own_caps(client, dsn, run_worker):
    small = Settings(dsn=dsn, **{**FAST, "payload_cap": 2048})

    @task("parent", input=In)
    async def parent(ctx: Any, inp: In) -> str:
        del inp
        try:
            await ctx.client.enqueue(sleep_task, In(key="x" * 3000))
        except PayloadTooLarge:
            return "capped"
        return "not capped"

    async with run_worker(Worker(Client(settings=small), [parent, sleep_task])):
        big = await client.enqueue(sleep_task, In(key="x" * 3000))  # another client, another cap
        parent_id = await client.enqueue(parent, In())
        await wait_until(lambda: _is(client, parent_id, State.SUCCEEDED))
    assert (await client.get_task(parent_id)).result == "capped"
    assert (await client.get_task(big)).state is not State.FAILED


@pytest.mark.postgres
@pytest.mark.parametrize("factory", [dict_row, namedtuple_row])
@pytest.mark.parametrize("autocommit", [True, False])
async def test_enqueue_accepts_any_row_factory_of_the_caller(
    client, conn, dsn, autocommit, factory
):
    await publish(client, conn, sleep_task)
    async with await psycopg.AsyncConnection.connect(
        dsn, autocommit=autocommit, row_factory=factory
    ) as caller:
        task_id = await client.bind(caller).enqueue(sleep_task, In(), key="k")
        assert await client.bind(caller).enqueue(sleep_task, In(), key="k") == task_id
    assert (await (await conn.execute("SELECT id FROM fronta.tasks")).fetchall()) == [(task_id,)]
