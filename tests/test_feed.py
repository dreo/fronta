"""Transactional feed delivery, rollback, filtering and competing consumers."""

import asyncio
import contextlib
import json
import signal
import sqlite3
import subprocess
import sys
from datetime import timedelta
from uuid import UUID

import psycopg
import pytest

from fronta import (
    Client,
    ConfigurationError,
    Reason,
    State,
    TaskNotFound,
    Worker,
    postgres,
    sqlite_feed,
)
from fronta.model import NewTask
from tests.conftest import CLAIM_TOKEN, REPO, settle, wait_until, worker_env
from tests.stress.backfill import feed_backfill_soak
from tests.workers import In, sleep_task


async def pull(feed, timeout=3):
    return await asyncio.wait_for(anext(feed), timeout)


@pytest.mark.postgres
async def test_buffered_hints_coalesce_before_querying_empty_backlog(client, conn, monkeypatch):
    queries = []
    execute = psycopg.AsyncConnection.execute
    async with client.subscribe("hints") as feed:
        await conn.execute("SELECT pg_notify('fronta_feed', g::text) FROM generate_series(1,100) g")
        # Receive the notices while notifies() is inactive, as happens while processing a batch.
        await feed.conn.execute("SELECT 1")
        await feed.conn.rollback()

        async def counted(self, query, *args, **kwargs):
            if self is feed.conn and isinstance(query, str) and query.startswith("SELECT seq,"):
                queries.append(query)
            return await execute(self, query, *args, **kwargs)

        monkeypatch.setattr(psycopg.AsyncConnection, "execute", counted)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(feed), 0.1)
        assert 1 <= len(queries) <= 2


async def claim(client, conn):
    return (
        (
            await client.store.claim(
                conn, types=["sleep"], worker="feed-test", lease_s=30, count=1, token=CLAIM_TOKEN
            )
        ).tasks
        or [None]
    )[0]


async def seed(client, conn, retries=0):
    await client.store.publish_types(conn, [sleep_task.spec])
    return await client.store.enqueue(conn, NewTask("sleep", "{}", retries))


async def backlog(conn, name="workflow"):
    return await (
        await conn.execute(
            "SELECT task_id, state, attempt FROM fronta.events WHERE subscription=%s ORDER BY seq",
            (name,),
        )
    ).fetchall()


async def test_every_transition_is_durable_and_ack_deletes(client, conn):
    async with client.subscribe("workflow", states=list(State)) as feed:
        task_id = await seed(client, conn)
        row = await claim(client, conn)
        assert await settle(client, conn, row, "succeed", "42")
        assert not await settle(client, conn, row, "succeed", "43")
        batch = await pull(feed)
        assert [(e.id, e.state, e.attempt) for e in batch.events] == [
            (task_id, State.QUEUED, 0),
            (task_id, State.RUNNING, 1),
            (task_id, State.SUCCEEDED, 1),
        ]
        assert [e.seq for e in batch.events] == sorted(e.seq for e in batch.events)
        await batch.ack()
        assert await backlog(conn) == []
        with pytest.raises(RuntimeError, match="no longer active"):
            await batch.ack()


async def test_ack_also_deletes_the_events_that_were_taken_out_of_the_list(client, conn):
    async with client.subscribe("workflow", states=[State.QUEUED]) as feed:
        ids = [await seed(client, conn) for _ in range(2)]
        batch = await pull(feed)
        assert [batch.events.pop().id for _ in ids] == ids[::-1]
        await batch.ack()
        assert await backlog(conn) == []


async def test_no_ack_and_early_exit_redeliver(client, conn):
    async with client.subscribe("workflow", states=[State.QUEUED]) as feed:
        task_id = await seed(client, conn)
        first = await pull(feed)
        second = await pull(feed)
        assert first.events == second.events
        with pytest.raises(RuntimeError, match="no longer active"):
            await first.ack()
    async with client.subscribe("workflow", states=[State.QUEUED]) as feed:
        batch = await pull(feed)
        assert [e.id for e in batch.events] == [task_id]
        await batch.ack()


async def test_concurrent_consumers_never_hold_the_same_row(client, conn):
    async with (
        client.subscribe("workflow", states=[State.QUEUED], batch_size=1) as one,
        client.subscribe("workflow", states=[State.QUEUED], batch_size=1) as two,
    ):
        ids = [await seed(client, conn) for _ in range(2)]
        a, b = await asyncio.gather(pull(one), pull(two))
        assert {a.events[0].id, b.events[0].id} == set(ids)
        await a.ack()
        await b.ack()
        assert await backlog(conn) == []


async def test_filters_and_registration_start_with_later_transitions(client, conn):
    old_id = await seed(client, conn)
    async with (
        client.subscribe("workflow", states=[State.QUEUED], types=["sleep"]) as feed,
        client.subscribe("terminal"),
    ):
        new_id = await seed(client, conn)
        await client.store.enqueue(conn, NewTask("other", "{}"))
        row = await claim(client, conn)
        assert row.id == old_id
        await settle(client, conn, row, "succeed", "null")
        batch = await pull(feed)
        assert [e.id for e in batch.events] == [new_id]
        await batch.ack()
        assert await backlog(conn, "terminal") == [(old_id, "succeeded", 1)]


async def test_reaction_enqueue_and_ack_share_a_transaction(client, conn):
    async with client.subscribe("workflow", states=[State.QUEUED], types=["source"]) as feed:
        source_id = await client.store.enqueue(conn, NewTask("source", "{}"))
        batch = await pull(feed)
        child = await batch.enqueue(sleep_task, In())
        with pytest.raises(TaskNotFound):
            await client.get_task(child)
        # Losing the delivery rolls back its reaction as well.
        late = batch
        batch = await pull(feed)
        assert [e.id for e in batch.events] == [source_id]
        with pytest.raises(TaskNotFound):
            await client.get_task(child)
        with pytest.raises(RuntimeError, match="ended"):
            await late.enqueue(sleep_task, In())
        child = await batch.enqueue(sleep_task, In())
        await batch.ack()
        assert (await client.get_task(child)).state is State.QUEUED
        assert await backlog(conn) == []


class Document:
    """Counts the tasks of one document that others started."""

    async def on_events(self, run, events): ...


async def _documents(client):
    return {run.key: run.state for run in await client.list_runs()}


async def test_a_run_in_a_batch_commits_with_the_ack(client, conn):
    async with client.subscribe("workflow", states=[State.QUEUED], types=["source"]) as feed:
        await client.store.enqueue(conn, NewTask("source", "{}"))
        for _ in range(2):  # the first time without an ack
            batch = await pull(feed)
            assert await _documents(client) == {}
            assert await client.list_tasks(type="sleep") == []
            async with batch.run(Document(), "a") as run:
                run.state["seen"] = run.state.get("seen", 0) + len(batch.events)
                children = await run.enqueue_many(sleep_task, [In(), In()])
        assert await _documents(client) == {}
        await batch.ack()
        assert await _documents(client) == {"a": {"seen": 1}}
        assert sorted(t.id for t in await client.list_tasks(type="sleep")) == children
        assert await backlog(conn) == []
        with pytest.raises(RuntimeError, match=r"ended|no longer active"):
            async with batch.run(Document(), "a"):
                pytest.fail("the batch is over")


async def test_an_error_in_a_run_of_a_batch_undoes_only_that_run(client, conn):
    async with client.subscribe("workflow", states=[State.QUEUED], types=["source"]) as feed:
        await client.store.enqueue(conn, NewTask("source", "{}"))
        batch = await pull(feed)

        async def fail():
            async with batch.run(Document(), "bad") as run:
                run.state["seen"] = 1
                await run.enqueue(sleep_task, In())
                raise LookupError

        with pytest.raises(LookupError):
            await fail()
        async with batch.run(Document(), "good") as run:
            run.state["seen"] = 1
        await batch.ack()
    assert await _documents(client) == {"good": {"seen": 1}}
    assert await client.list_tasks(type="sleep") == []
    assert await backlog(conn) == []


async def test_an_ack_in_the_block_of_a_run_is_refused(client):
    """The run saves its state at the end of the block: the commit would be too early."""
    async with client.subscribe("workflow", states=[State.QUEUED]) as feed:
        task_id = await client.enqueue(sleep_task, In())
        batch = await pull(feed)
        async with batch.run(Document(), "a") as run:
            run.state["seen"] = 1
            with pytest.raises(RuntimeError, match="after the block"):
                await batch.ack()
        await batch.ack()
    assert await _documents(client) == {"a": {"seen": 1}}
    assert [t.id for t in await client.list_tasks()] == [task_id]


async def test_a_consumer_killed_before_the_ack_leaves_nothing_of_its_run(client, conn, settings):
    consumer = """
import asyncio, os, signal
from fronta import Client
from tests.test_feed import Document
from tests.workers import In, sleep_task

async def main():
    async with Client() as client, client.subscribe("workflow", types=["source"]) as feed:
        async for batch in feed:
            async with batch.run(Document(), "a") as run:
                run.state["seen"] = 1
                await run.enqueue(sleep_task, In())
            os.kill(os.getpid(), signal.SIGKILL)

asyncio.run(main())
"""
    async with client.subscribe("workflow", states=[State.QUEUED], types=["source"]):
        await client.store.enqueue(conn, NewTask("source", "{}"))
    killed = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", consumer],
        cwd=REPO,
        env=worker_env(settings),
        timeout=30,
    )
    assert killed.returncode == -signal.SIGKILL
    async with client.subscribe("workflow", states=[State.QUEUED], types=["source"]) as feed:
        batch = await pull(feed, timeout=10)  # on SQLite after the lease of the killed consumer
        assert len(batch.events) == 1
        async with batch.run(Document(), "a") as run:
            assert run.state == {}
            run.state["seen"] = 1
        await batch.ack()
    assert await _documents(client) == {"a": {"seen": 1}}
    assert await client.list_tasks(type="sleep") == []


@pytest.mark.postgres
async def test_rollback_savepoints_and_dedupe_publish_nothing_extra(client, conn, dsn):
    async with client.subscribe("workflow", states=list(State)):
        async with await psycopg.AsyncConnection.connect(dsn) as caller:
            first = await client.bind(caller).enqueue(sleep_task, In(), key="same")
            async with caller.transaction(force_rollback=True):
                await client.bind(caller).enqueue(sleep_task, In(), key="rolled-back")
            assert await client.bind(caller).enqueue(sleep_task, In(), key="same") == first
            assert await backlog(conn) == []
            await caller.commit()
            assert await backlog(conn) == [(first, "queued", 0)]
            await client.store.publish_types(caller, [sleep_task.spec])
            row = await claim(client, caller)
            await settle(client, caller, row, "succeed", "42")
            await caller.rollback()
        assert await backlog(conn) == [(first, "queued", 0)]


@pytest.mark.postgres
async def test_delayed_commit_with_lower_sequence_is_never_skipped(client, conn, dsn):
    async with (
        client.subscribe("workflow", states=[State.QUEUED]) as feed,
        await psycopg.AsyncConnection.connect(dsn) as caller,
    ):
        late = await client.store.enqueue(caller, NewTask("sleep", "{}"))
        early = await seed(client, conn)
        batch = await pull(feed)
        assert [e.id for e in batch.events] == [early]
        high_seq = batch.events[0].seq
        await batch.ack()
        await caller.commit()
        batch = await pull(feed)
        assert [e.id for e in batch.events] == [late]
        assert batch.events[0].seq < high_seq
        await batch.ack()


@pytest.mark.parametrize("outcome", ["retry", "fail", "queued_cancel", "running_cancel", "reap"])
async def test_terminal_paths_and_retry_sequences(client, conn, outcome):
    async with client.subscribe("workflow", states=list(State)) as feed:
        task_id = await seed(client, conn, retries=1)
        if outcome == "queued_cancel":
            await client.store.request_cancel(conn, task_id)
            expected = [("queued", 0, None), ("cancelled", 0, "cancelled")]
        else:
            row = await claim(client, conn)
            if outcome == "running_cancel":
                await client.store.request_cancel(conn, task_id)
                await client.store.request_cancel(conn, task_id)
                await settle(client, conn, row, Reason.CANCELLED)
                expected = [
                    ("queued", 0, None),
                    ("running", 1, None),
                    ("cancelled", 1, "cancelled"),
                ]
            elif outcome == "fail":
                await settle(client, conn, row, Reason.NON_RETRYABLE, "{}")
                expected = [
                    ("queued", 0, None),
                    ("running", 1, None),
                    ("failed", 1, "non_retryable"),
                ]
            else:
                if outcome == "reap":
                    await conn.execute("UPDATE fronta.tasks SET lease_until=now()-interval '1 s'")
                    await client.store.reap(conn)
                else:
                    await settle(client, conn, row, Reason.ERROR, "{}")
                await conn.execute("UPDATE fronta.tasks SET run_at=now()")
                row = await claim(client, conn)
                await settle(client, conn, row, "succeed", "null")
                expected = [
                    ("queued", 0, None),
                    ("running", 1, None),
                    ("queued", 1, "worker_lost" if outcome == "reap" else "error"),
                    ("running", 2, None),
                    ("succeeded", 2, None),
                ]
        batch = await pull(feed)
        assert [(e.state.value, e.attempt, e.reason) for e in batch.events] == expected
        await batch.ack()


async def test_unsubscribe_removes_backlog(client, conn):
    async with client.subscribe("workflow", states=list(State)):
        await seed(client, conn)
    await client.unsubscribe("workflow")
    assert await backlog(conn) == []


@pytest.mark.postgres
async def test_unsubscribe_waits_for_its_batch_without_blocking_other_subscriptions(client, conn):
    async with (
        client.subscribe("workflow", states=[State.QUEUED], types=["sleep"]) as feed,
        client.subscribe("other", states=[State.QUEUED], types=["other"]) as other,
    ):
        await seed(client, conn)
        batch = await pull(feed)
        removing = asyncio.create_task(client.unsubscribe("workflow"))
        try:

            async def waiting():
                row = await (
                    await conn.execute(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
                        " WHERE datname=current_database()"
                        " AND wait_event_type='Lock'"
                        " AND query LIKE 'DELETE FROM fronta.subscriptions%')"
                    )
                ).fetchone()
                return row[0]

            await wait_until(waiting)
            unrelated = await asyncio.wait_for(
                client.store.enqueue(conn, NewTask("other", "{}")), 1
            )
            other_batch = await pull(other)
            assert [event.id for event in other_batch.events] == [unrelated]
            await other_batch.ack()
            # A reaction can still acquire compatible key-share locks while DELETE waits.
            await asyncio.wait_for(batch.enqueue(sleep_task, In()), 1)
        finally:
            await batch.ack()
            await asyncio.wait_for(removing, 5)
        assert await backlog(conn) == []
        with pytest.raises(StopAsyncIteration):
            await anext(feed)


@pytest.mark.postgres
async def test_old_snapshot_cannot_publish_after_subscription_deletion(client, conn, dsn):
    async with client.subscribe("workflow", states=[State.QUEUED]):
        async with await psycopg.AsyncConnection.connect(dsn) as deleting:
            await deleting.execute("DELETE FROM fronta.subscriptions WHERE name='workflow'")
            publishing = asyncio.create_task(client.store.enqueue(conn, NewTask("sleep", "{}")))
            try:

                async def waiting():
                    row = await (
                        await deleting.execute(
                            "SELECT wait_event_type='Lock' FROM pg_stat_activity WHERE pid=%s",
                            (conn.info.backend_pid,),
                        )
                    ).fetchone()
                    return row[0]

                await wait_until(waiting)
            finally:
                await deleting.commit()
                task_id = await asyncio.wait_for(publishing, 5)
        assert (await client.get_task(task_id)).state is State.QUEUED
        assert await backlog(conn) == []
    await seed(client, conn)
    assert await backlog(conn) == []


async def test_purge_warns_for_stale_unacknowledged_events(
    client, conn, settings, run_worker, caplog
):
    async with client.subscribe("workflow", states=[State.QUEUED]):
        await seed(client, conn)
        await conn.execute("UPDATE fronta.events SET created_at = now()-interval '8 day'")
        tidy = Client(settings=settings.model_copy(update={"purge_interval_s": 0.05}))
        async with run_worker(Worker(tidy, [sleep_task])):

            async def empty():
                return not await backlog(conn)

            await wait_until(empty)
    assert "workflow" in caplog.text
    assert "unacknowledged events" in caplog.text


async def test_get_task_unknown_raises(client):
    with pytest.raises(TaskNotFound):
        await client.get_task(999)


def feeds(client):
    """The module with the feed of the store."""
    return postgres if isinstance(client.store, postgres.PostgresStore) else sqlite_feed


async def retained(conn, count=20, *, states=("succeeded",), types=("sleep",)):
    """Bulk snapshots with every state/type combination and nontrivial attempt numbers."""
    insert = (
        "INSERT INTO fronta.tasks (type, state, input, attempt, max_attempts, finished_at)"
        " VALUES (%s, %s, '{}', %s, 3, now()) RETURNING id, type, state, attempt"
    )
    rows = []
    for i in range(count):
        typ, state = types[i // len(states) % len(types)], states[i % len(states)]
        rows.append(await (await conn.execute(insert, (typ, state, (i + 1) % 3))).fetchone())
    return rows


def snapshots(rows):
    return {(task_id, state, attempt) for task_id, _typ, state, attempt in rows}


async def register(client, name="workflow", **kwargs):
    async with client.subscribe(name, **kwargs):
        pass


@contextlib.asynccontextmanager
async def paused_backfill(client, monkeypatch, *, after=1):
    """Pause a consumer after a committed chunk, leaving other consumers free to resume."""
    entered, release = asyncio.Event(), asyncio.Event()
    results = []
    original = client.store._backfill_chunk

    async def chunk(*args):
        result = await original(*args)
        results.append(result)
        if len(results) == after:
            entered.set()
            await release.wait()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(feeds(client), "_BACKFILL_CHUNK", 7)
        patch.setattr(client.store, "_backfill_chunk", chunk)
        try:
            yield entered, release, results
        finally:
            release.set()


async def pending_marker(conn, name="workflow"):
    row = await (
        await conn.execute("SELECT backfill FROM fronta.subscriptions WHERE name=%s", (name,))
    ).fetchone()
    assert row is not None
    return json.loads(row[0]) if isinstance(row[0], str) else row[0]


async def subscription_generation(conn, name="workflow"):
    row = await (
        await conn.execute("SELECT generation FROM fronta.subscriptions WHERE name=%s", (name,))
    ).fetchone()
    assert row is not None
    return UUID(str(row[0]))


@pytest.mark.postgres
@pytest.mark.parametrize("backfill", [None, False])
async def test_backfill_off_matches_release_semantics(client, conn, dsn, monkeypatch, backfill):
    await retained(conn, 1)
    original = client.store._register

    async def inspected(c, *args):
        locks = await (
            await conn.execute(
                "SELECT mode FROM pg_locks WHERE pid=%s "
                "AND relation='fronta.subscriptions'::regclass",
                (c.info.backend_pid,),
            )
        ).fetchall()
        assert ("ExclusiveLock",) not in locks
        return await original(c, *args)

    monkeypatch.setattr(client.store, "_register", inspected)
    # Ordinary registration neither locks the table nor waits for older transactions.
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute("SELECT * FROM fronta.subscriptions FOR KEY SHARE")
        await asyncio.wait_for(register(client, backfill=backfill), 1)
    assert await backlog(conn) == []


async def test_backfill_true_projects_matching_rows(client, conn):
    rows = await retained(conn, 10, states=list(State), types=("sleep", "other"))
    await register(client, "all", states=list(State), backfill=True)
    await register(client, "some", states=[State.SUCCEEDED], types=["sleep"], backfill=True)
    assert set(await backlog(conn, "all")) == snapshots(rows)
    expected = [row for row in rows if row[1:3] == ("sleep", "succeeded")]
    assert set(await backlog(conn, "some")) == snapshots(expected)


@pytest.mark.parametrize("window", [3600, 3600.0, timedelta(hours=1)])
async def test_backfill_window_bounds_terminal_rows(client, conn, window):
    rows = await retained(conn, 10, states=list(State))
    await conn.execute(
        "UPDATE fronta.tasks SET created_at=now()-interval '3 hour', "
        "finished_at=now()-CASE WHEN id <= 5 THEN interval '3 hour' ELSE interval '1800 s' END"
    )
    await register(client, states=list(State), backfill=window)
    expected = [r for r in rows if r[0] > 5 or r[2] in ("queued", "running")]
    assert set(await backlog(conn)) == snapshots(expected)


async def test_zero_window_is_enabled_and_empty_states_clear_marker(client, conn):
    rows = await retained(conn, 5, states=list(State))
    await register(client, states=list(State), backfill=0)
    assert set(await backlog(conn)) == snapshots([r for r in rows if r[2] in ("queued", "running")])
    await register(client, "empty", states=[], backfill=True)
    assert await backlog(conn, "empty") == []
    assert await pending_marker(conn, "empty") is None


async def test_existing_name_never_backfills(client, conn):
    await retained(conn, 3)
    async with client.subscribe("workflow", backfill=True) as feed:
        await (await pull(feed)).ack()
    task_id = await seed(client, conn)
    row = await claim(client, conn)
    await settle(client, conn, row, "succeed", "null")
    expected = await backlog(conn)
    assert expected == [(task_id, "succeeded", 1)]
    for backfill in (None, False, True, 3600):
        await register(client, backfill=backfill)
        assert await backlog(conn) == expected
    await register(client, states=list(State), types=["other"], backfill=True)
    assert await backlog(conn) == expected
    await client.unsubscribe("workflow")
    await register(client, backfill=True)
    assert len(await backlog(conn)) == 4


async def test_backfill_chunks_and_marker_lifecycle(client, conn, monkeypatch):
    rows = await retained(conn)
    async with (
        paused_backfill(client, monkeypatch) as (entered, release, results),
        asyncio.TaskGroup() as tg,
    ):
        creating = tg.create_task(register(client, states=[State.SUCCEEDED], backfill=True))
        await asyncio.wait_for(entered.wait(), 3)
        assert not creating.done()
        marker = await pending_marker(conn)
        generation = await subscription_generation(conn)
        assert marker["since"] is None
        assert marker["pending"] == {"succeeded": 7}
        assert (await client.store.stats(conn))["subscriptions"][0]["backfill_pending"] is True
        assert len(await backlog(conn)) == 7
        release.set()
    assert results == [(7, True), (7, True), (6, False)]
    assert set(await backlog(conn)) == snapshots(rows)
    assert len(await backlog(conn)) == len(rows)
    assert await pending_marker(conn) is None
    assert (await client.store.stats(conn))["subscriptions"][0]["backfill_pending"] is False
    assert await subscription_generation(conn) == generation


@pytest.mark.parametrize("resume", [None, False, True, 0])
async def test_backfill_resumes_after_connection_loss(client, conn, monkeypatch, resume):
    rows = await retained(conn)
    original = client.store._backfill_chunk
    monkeypatch.setattr(feeds(client), "_BACKFILL_CHUNK", 7)

    async def disconnect(c, *args):
        result = await original(c, *args)
        if feeds(client) is sqlite_feed:
            raise sqlite3.OperationalError
        await c.close()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(client.store, "_backfill_chunk", disconnect)
        with pytest.raises((psycopg.OperationalError, sqlite3.OperationalError)):
            await register(client, states=[State.SUCCEEDED], backfill=3600)
    marker = await pending_marker(conn)
    assert marker["pending"] == {"succeeded": 7}
    assert marker["since"] is not None
    # Make a remaining row older than the persisted boundary: a resume with True must still
    # apply the original window; a resume with zero must not move that boundary to now.
    await conn.execute(
        "UPDATE fronta.tasks SET finished_at=%s::timestamptz-interval '1 s' WHERE id=20",
        (marker["since"],),
    )
    await register(client, backfill=resume)
    assert set(await backlog(conn)) == snapshots(rows[:-1])
    assert len(await backlog(conn)) == 19
    assert await pending_marker(conn) is None


async def test_concurrent_creators_backfill_once(client, conn, monkeypatch):
    rows = await retained(conn, 50)
    original = client.store._register
    both_read, reads = asyncio.Event(), 0

    async def read(*args):
        nonlocal reads
        if reads < 2:
            reads += 1
            if reads == 2:
                both_read.set()
            await both_read.wait()
        return await original(*args)

    monkeypatch.setattr(client.store, "_register", read)
    async with contextlib.AsyncExitStack() as stack:
        one, two = await asyncio.gather(
            *(
                stack.enter_async_context(
                    client.subscribe("workflow", backfill=True, batch_size=25)
                )
                for _ in range(2)
            )
        )
        assert set(await backlog(conn)) == snapshots(rows)
        assert len(await backlog(conn)) == 50
        first, second = await asyncio.gather(pull(one), pull(two))
        assert {e.id for e in first.events}.isdisjoint(e.id for e in second.events)
        await first.ack()
        await second.ack()
        assert await backlog(conn) == []


async def test_concurrent_resumers_do_not_duplicate(client, conn, monkeypatch):
    rows = await retained(conn)
    async with (
        paused_backfill(client, monkeypatch) as (entered, release, _),
        asyncio.TaskGroup() as tg,
    ):
        tg.create_task(register(client, states=[State.SUCCEEDED], backfill=True))
        await asyncio.wait_for(entered.wait(), 3)
        await asyncio.gather(register(client), register(client))
        release.set()
    assert set(await backlog(conn)) == snapshots(rows)
    assert len(await backlog(conn)) == len(rows)
    assert await pending_marker(conn) is None


@pytest.mark.postgres
async def test_unsubscribe_during_backfill_leaves_no_orphans(client, conn, monkeypatch, caplog):
    caplog.set_level("INFO", logger="fronta.postgres")
    await retained(conn)
    entered, release = asyncio.Event(), asyncio.Event()
    execute = psycopg.AsyncConnection.execute
    monkeypatch.setattr(postgres, "_BACKFILL_CHUNK", 7)

    async def paused(c, query, *args, **kwargs):
        if isinstance(query, str) and query.startswith("UPDATE fronta.subscriptions SET backfill"):
            entered.set()
            await release.wait()
        return await execute(c, query, *args, **kwargs)

    monkeypatch.setattr(psycopg.AsyncConnection, "execute", paused)

    async def consumer():
        async with client.subscribe("workflow", states=[State.SUCCEEDED], backfill=True) as feed:
            with pytest.raises(StopAsyncIteration):
                await pull(feed)

    async with asyncio.TaskGroup() as tg:
        tg.create_task(consumer())
        await asyncio.wait_for(entered.wait(), 3)
        removing = tg.create_task(client.unsubscribe("workflow"))

        async def waiting():
            return (
                await (
                    await conn.execute(
                        "SELECT EXISTS (SELECT FROM pg_stat_activity "
                        "WHERE datname=current_database() AND wait_event_type='Lock' "
                        "AND query LIKE 'DELETE FROM fronta.subscriptions%')"
                    )
                ).fetchone()
            )[0]

        try:
            await wait_until(waiting)
            assert not removing.done()
        finally:
            release.set()
    assert await (await conn.execute("SELECT name FROM fronta.subscriptions")).fetchall() == []
    assert await backlog(conn) == []
    assert "backfill stopped name=workflow: registration removed" in caplog.text
    assert "backfill finished name=workflow" not in caplog.text


async def test_backfilled_events_get_fresh_retention(client, conn):
    await retained(conn, 3)
    await conn.execute("UPDATE fronta.tasks SET finished_at=now()-interval '2 hour'")
    await register(client, backfill=True)
    assert await client.store.purge_events(conn, 3600, 1000) == {}
    assert len(await backlog(conn)) == 3
    await conn.execute("UPDATE fronta.events SET created_at=now()-interval '2 hour'")
    assert await client.store.purge_events(conn, 3600, 1000) == {"workflow": 3}
    assert await backlog(conn) == []


@pytest.mark.parametrize("backfill", [None, False, True, 0])
async def test_another_schema_version_is_refused_before_registration(client, conn, backfill):
    update = "UPDATE fronta.meta SET value=%s WHERE key='schema_version'"
    await conn.execute(update, ("1",))
    try:
        with pytest.raises(ConfigurationError, match=r"version 1.*fronta db init"):
            await register(client, backfill=backfill)
        assert await (await conn.execute("SELECT name FROM fronta.subscriptions")).fetchall() == []
    finally:
        await conn.execute(update, (str(postgres.SCHEMA_VERSION),))
    await register(client, states=[State.QUEUED], backfill=backfill)
    task_id = await seed(client, conn)
    assert await backlog(conn) == [(task_id, "queued", 0)]
    assert (await client.store.stats(conn))["subscriptions"][0]["backfill_pending"] is False


@pytest.mark.parametrize(
    "backfill",
    [
        -1,
        float("nan"),
        float("inf"),
        -float("inf"),
        timedelta(days=-1),
        "1",
        [],
        object(),
        pytest.param(-(10**1000), id="large-negative"),
        pytest.param(10**1000, id="large-positive"),
    ],
)
@pytest.mark.postgres
async def test_backfill_argument_validation(client, monkeypatch, backfill):
    async def unexpected_connect(*_args, **_kwargs):
        pytest.fail("invalid backfill opened a connection")

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", unexpected_connect)
    with pytest.raises(ValueError, match="backfill"):
        async with client.subscribe("invalid", backfill=backfill):
            pytest.fail("invalid backfill accepted")


@pytest.mark.parametrize("types", [[], None, ["a"]])
async def test_backfill_type_filters(client, conn, types):
    rows = await retained(conn, types=("a", "b"))
    await register(client, types=types, backfill=True)
    assert set(await backlog(conn)) == snapshots(
        [r for r in rows if types is None or r[1] in types]
    )


async def test_backfill_reads_current_types_between_chunks(client, conn, monkeypatch):
    rows = await retained(conn, types=("a", "b"))
    async with (
        paused_backfill(client, monkeypatch) as (entered, release, _),
        asyncio.TaskGroup() as tg,
    ):
        tg.create_task(register(client, states=[State.SUCCEEDED], backfill=True))
        await asyncio.wait_for(entered.wait(), 3)
        await register(client, types=["b"])
        release.set()
    assert set(await backlog(conn)) == snapshots([r for r in rows if r[0] <= 7 or r[1] == "b"])


@pytest.mark.postgres
async def test_backfill_statement_timeout_rolls_back_events_and_marker(
    client, conn, settings, monkeypatch
):
    rows = await retained(conn)
    monkeypatch.setattr(postgres, "_BACKFILL_CHUNK", 7)
    execute, updates = psycopg.AsyncConnection.execute, 0

    async def timeout(c, query, *args, **kwargs):
        nonlocal updates
        if isinstance(query, str) and query.startswith("UPDATE fronta.subscriptions SET backfill"):
            updates += 1
            if updates == 2:
                await execute(c, "SELECT pg_sleep(0.5)")
        return await execute(c, query, *args, **kwargs)

    hasty = Client(settings=settings.model_copy(update={"statement_timeout_s": 0.1}))
    with monkeypatch.context() as patch:
        await hasty.open()
        patch.setattr(psycopg.AsyncConnection, "execute", timeout)
        with pytest.raises(psycopg.errors.QueryCanceled):
            await register(hasty, states=[State.SUCCEEDED], backfill=True)
    marker = await pending_marker(conn)
    assert marker["since"] is None
    assert marker["pending"] == {"succeeded": 7}
    assert set(await backlog(conn)) == snapshots(rows[:7])
    await register(client)
    assert set(await backlog(conn)) == snapshots(rows)
    assert len(await backlog(conn)) == len(rows)


async def test_live_backfill_duplicates_have_distinct_sequences(client, conn, monkeypatch):
    old = await retained(conn, 1)
    live_id = await seed(client, conn)
    running = await claim(client, conn)
    original = client.store._backfill_chunk
    entered, release = asyncio.Event(), asyncio.Event()

    async def paused(*args):
        entered.set()
        await release.wait()
        return await original(*args)

    monkeypatch.setattr(client.store, "_backfill_chunk", paused)
    async with asyncio.TaskGroup() as tg:
        tg.create_task(register(client, states=[State.SUCCEEDED], backfill=True))
        await asyncio.wait_for(entered.wait(), 3)
        await settle(client, conn, running, "succeed", "null")
        release.set()
    events = await (
        await conn.execute("SELECT task_id, state, attempt, seq FROM fronta.events ORDER BY seq")
    ).fetchall()
    assert len([e for e in events if e[0] == old[0][0]]) == 1
    duplicate = [e for e in events if e[0] == live_id]
    assert len(duplicate) == 2
    assert {e[:3] for e in duplicate} == {(live_id, "succeeded", 1)}
    assert duplicate[0][3] != duplicate[1][3]


@pytest.mark.postgres
async def test_chunk_lock_allows_publishers_and_pullers(client, conn, monkeypatch):
    await retained(conn, 20)
    live_id = await seed(client, conn)
    running = await claim(client, conn)
    entered, release = asyncio.Event(), asyncio.Event()
    execute = psycopg.AsyncConnection.execute
    updates = 0
    monkeypatch.setattr(postgres, "_BACKFILL_CHUNK", 7)

    async def paused(c, query, *args, **kwargs):
        nonlocal updates
        if isinstance(query, str) and query.startswith("UPDATE fronta.subscriptions SET backfill"):
            updates += 1
            if updates == 2:
                entered.set()
                await release.wait()
        return await execute(c, query, *args, **kwargs)

    async with client.subscribe("workflow", states=[State.SUCCEEDED]) as feed:
        # Simulate a previously interrupted consumer while another feed is already open.
        await conn.execute(
            "UPDATE fronta.subscriptions SET backfill="
            '\'{"since":null,"pending":{"succeeded":0}}\'::jsonb'
        )
        monkeypatch.setattr(psycopg.AsyncConnection, "execute", paused)
        async with asyncio.TaskGroup() as tg:
            tg.create_task(register(client))
            await asyncio.wait_for(entered.wait(), 3)
            try:
                assert await asyncio.wait_for(settle(client, conn, running, "succeed", "null"), 1)
                batch = await asyncio.wait_for(anext(feed), 1)
                assert len(batch.events) == 8  # seven committed snapshots plus the live event
                assert live_id in {e.id for e in batch.events}
                await asyncio.wait_for(batch.ack(), 1)
            finally:
                release.set()
    assert len(await backlog(conn)) == 14  # remaining snapshots, including the concurrent live row


@pytest.mark.postgres  # on SQLite: three seeds in test_sqlite_feed.py
@pytest.mark.slow
@pytest.mark.parametrize("seed_value", range(50 if sys.platform == "linux" else 10))
async def test_creating_registration_has_no_gap_under_load(
    conn, settings, seed_value, record_property
):
    result = await feed_backfill_soak(conn, settings, seed_value)
    record_property("backfill_duplicates", result["duplicates"])
