"""Crash recovery: reaping, fencing, lost leases, listener reconnection."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import subprocess
import sys
import time
from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from fronta import Client, Reason, Settings, State, Worker, hints, postgres, task
from fronta.model import Applied, NewTask
from fronta.worker import EXIT_NOT_STORED
from tests.conftest import FAST, REPO, lease_renewed, request_cancel, wait_until, worker_env
from tests.workers import In, sleep_task


async def running_on(client, task_id, worker_prefix):
    row = await client.get_task(task_id)
    return row.state is State.RUNNING and (row.worker or "").startswith(worker_prefix)


async def test_sigkilled_worker_is_reaped_and_its_task_rerun(
    client, conn, settings, run_worker, subprocess_worker
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=3, sleep_s=3), retries=1)
    victim = subprocess_worker()
    await wait_until(lambda: running_on(client, task_id, ""), timeout=20)
    claimed = await client.get_task(task_id)
    assert claimed.attempt == 1
    killed_at = time.monotonic()
    victim.kill()
    victim.wait(timeout=10)
    async with run_worker(Worker(client, [sleep_task])):
        await wait_until(
            lambda: _reaped(client, task_id),
            timeout=settings.lease_s + settings.reaper_interval_s + 5,
        )
        reaped = await client.get_task(task_id)
        assert time.monotonic() - killed_at <= settings.lease_s + settings.reaper_interval_s + 3
        assert reaped.reason is Reason.WORKER_LOST
        assert claimed.worker in reaped.error["message"]
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=30)
    final = await client.get_task(task_id)
    assert final.attempt == 2
    assert final.result["n"] == 3
    assert final.worker != claimed.worker


async def test_fencing_rejects_the_stale_completion_of_a_stopped_worker(
    client, conn, settings, run_worker, subprocess_worker
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=1, sleep_s=3), retries=1)
    stale = subprocess_worker()
    await wait_until(lambda: running_on(client, task_id, ""), timeout=20)
    await lease_renewed(conn, task_id)
    first = await client.get_task(task_id)
    stale.send_signal(signal.SIGSTOP)
    async with run_worker(Worker(client, [sleep_task])) as fresh:
        await wait_until(
            lambda: _reaped(client, task_id),
            timeout=settings.lease_s + settings.reaper_interval_s + 5,
        )
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=30)
        second = await client.get_task(task_id)
        assert second.attempt == 2
        assert second.worker == fresh.worker_id
        stale.send_signal(signal.SIGCONT)
        await asyncio.sleep(2.0)  # the stale worker wakes up and tries to complete attempt 1
        stale.send_signal(signal.SIGTERM)
        await asyncio.to_thread(stale.wait, 15)  # `fresh` runs in this event loop
    final = await client.get_task(task_id)
    assert final.state is State.SUCCEEDED
    assert final.attempt == 2
    assert final.worker == fresh.worker_id
    assert final.result["started"] == second.result["started"]  # the second worker's result stands
    stderr = stale.stderr.read().decode()
    assert "token no longer valid" in stderr or "lease lost" in stderr
    assert first.worker != fresh.worker_id


async def test_worker_whose_heartbeat_is_rejected_stops_its_task(
    client, conn, settings, run_worker
):
    async with run_worker(Worker(client, [sleep_task])) as worker:
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _held(worker, task_id))
        assert not await _gone(worker, task_id)
        # Someone else owns the row now (a new token): this worker's writes must all fail.
        await conn.execute(
            "UPDATE fronta.tasks SET token = gen_random_uuid() WHERE id = %s", (task_id,)
        )
        await wait_until(
            lambda: _gone(worker, task_id), timeout=settings.heartbeat_s + settings.grace_s + 5
        )
    row = await client.get_task(task_id)
    assert row.state is State.RUNNING  # untouched: the outcome was discarded, not written
    assert row.attempt == 1


@pytest.mark.parametrize("lost", [False, True])
async def test_a_renewal_during_the_outcome_write_hides_no_loss_and_reports_no_false_one(
    conn, dsn, run_worker, caplog, lost
):
    """It finds no lease, either because the outcome ended it or because another worker has it."""
    own = Client(settings=Settings(dsn=dsn, **FAST))
    renew, complete = own.store.renew, own.store.complete
    storing, renewed = asyncio.Event(), []

    async def late_renew(*args):
        await storing.wait()
        renewed.append(await renew(*args))
        return renewed[-1]

    async def complete_with_a_renewal(tx, completions):
        if lost:
            await conn.execute("UPDATE fronta.tasks SET token = gen_random_uuid()")
        applied = await complete(tx, completions)
        storing.set()  # the renewal waits for the row until this transaction commits
        await asyncio.sleep(0.1)
        return applied

    own.store.renew, own.store.complete = late_renew, complete_with_a_renewal
    async with run_worker(Worker(own, [sleep_task])) as worker:
        task_id = await own.enqueue(sleep_task, In(sleep_s=own.settings.heartbeat_s * 1.2))

        async def over():
            return renewed and await _gone(worker, task_id)

        await wait_until(over)
        await asyncio.sleep(0.1)
    assert renewed[0] == {}
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    rejected = f"[task={task_id} attempt=1 type=sleep] succeed rejected: token no longer valid"
    assert warnings == ([rejected] if lost else [])


@pytest.mark.postgres
async def test_listener_reconnects_after_its_backend_is_terminated(client, conn, dsn, run_worker):
    slow_beats = Settings(dsn=dsn, **{**FAST, "heartbeat_s": 30.0, "lease_s": 60.0})
    async with run_worker(Worker(Client(settings=slow_beats), [sleep_task])):
        await wait_until(lambda: _listening(conn), timeout=10)
        old = await _listener_pids(conn)
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = current_database() AND query LIKE 'LISTEN%'"
        )
        # A terminated backend can linger in pg_stat_activity: wait for a *new* listener.
        await wait_until(lambda: _fresh_listener(conn, old), timeout=10)
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _state(client, task_id, State.RUNNING), timeout=10)
        assert await client.cancel(task_id) is State.RUNNING
        # Only NOTIFY can deliver this in time (heartbeats are 30 s apart).
        await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=5)


async def _listener_pids(conn) -> set[int]:
    cur = await conn.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
        " AND query LIKE 'LISTEN%' AND state = 'idle'"
    )
    return {row[0] for row in await cur.fetchall()}


async def _listening(conn):
    return bool(await _listener_pids(conn))


async def _fresh_listener(conn, old: set[int]):
    return bool(await _listener_pids(conn) - old)


async def _reaped(client, task_id):
    return (await client.get_task(task_id)).reason is Reason.WORKER_LOST


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def _gone(worker, task_id):
    return task_id not in [a.row.id for a in worker.attempts.values()]


async def _held(worker, task_id):
    """The worker has the row, not only its claim: a claim reads the rows in a second statement."""
    return not await _gone(worker, task_id)


async def test_heartbeats_end_when_the_attempt_settles_even_if_a_cancellation_is_lost(
    client, dsn, run_worker, monkeypatch
):
    """psycopg-pool < 3.2.8 could swallow the controller's cancellation inside `connection()`;
    the heartbeat loop must still end by itself, or a finished attempt keeps beating (and the
    worker cannot stop) until the pool closes."""
    quick = Client(settings=Settings(dsn=dsn, **{**FAST, "heartbeat_s": 0.05, "lease_s": 60.0}))
    real_heartbeat = quick.store.renew

    async def heartbeat_that_loses_cancellation(conn, renewals, lease_s):
        with contextlib.suppress(asyncio.CancelledError):  # the controller's cancel lands
            await asyncio.sleep(30)  # here and is lost, as in the buggy library
        return await real_heartbeat(conn, renewals, lease_s)

    monkeypatch.setattr(quick.store, "renew", heartbeat_that_loses_cancellation)
    started = time.monotonic()
    async with run_worker(Worker(quick, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=0.2))
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=10)
    assert time.monotonic() - started < 10, "the worker could not stop: heartbeats kept running"


@task("slow_to_stop", input=In)
async def slow_to_stop_task(_ctx, inp):
    """Winds down for half a second after cancellation, well within the grace period."""
    try:
        await asyncio.sleep(inp.sleep_s)
    except asyncio.CancelledError:
        await asyncio.sleep(0.5)
        raise


async def test_a_lost_lease_stops_the_heartbeats(client, dsn, run_worker, monkeypatch):
    """After the store reports the lease lost, the attempt is stopped and never beaten again,
    however long its handler takes to wind down."""
    beats = []  # under load, the first can come before the handler: then the task is claimed again

    async def heartbeat_lost(_tx, leases, _lease_s):
        beats.extend(leases)
        return {}

    quick = Client(settings=Settings(dsn=dsn, **{**FAST, "heartbeat_s": 0.05, "lease_s": 60.0}))
    monkeypatch.setattr(quick.store, "renew", heartbeat_lost)
    async with run_worker(Worker(quick, [slow_to_stop_task])):
        task_id = await client.enqueue(slow_to_stop_task, In(sleep_s=30))
        await wait_until(lambda: _state(client, task_id, State.RUNNING), timeout=10)
        await wait_until(lambda: _beats_at_least(lambda: len(beats), 1), timeout=10)
        await asyncio.sleep(1.0)  # the handler winds down; twenty intervals pass
    assert len(beats) == len(set(beats))


async def _beats_at_least(count, n):
    return count() >= n


async def test_lost_claim_response_releases_orphans_without_using_an_attempt(
    client, conn, run_worker, monkeypatch
):

    await client.store.publish_types(conn, [sleep_task.spec])
    ids = [await client.store.enqueue(conn, NewTask("sleep", "{}")) for _ in range(5)]
    original_claim, original_release = client.store.claim, client.store.release_claim
    lost, released = [], []

    async def lose_response(c, *args, **kwargs):
        rows = await original_claim(c, *args, **kwargs)
        if rows.tasks and not lost:
            lost.extend(r.id for r in rows.tasks)
            if isinstance(c, psycopg.AsyncConnection):
                await c.close()
            raise client.store.TEMPORARY_ERRORS[0]("committed claim response lost")
        return rows

    async def release(c, token):
        rows = await original_release(c, token)
        released.extend(row.id for row in rows)
        return rows

    monkeypatch.setattr(client.store, "claim", lose_response)
    monkeypatch.setattr(client.store, "release_claim", release)
    async with run_worker(Worker(client, [sleep_task])):

        async def done():
            return all([(await client.get_task(i)).state is State.SUCCEEDED for i in ids])

        await wait_until(done)
    assert sorted(lost) == sorted(released) == ids
    for i in ids:
        assert (await client.get_task(i)).attempt == 1


async def test_the_release_of_a_claim_takes_only_its_own_tasks(client, conn):

    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(3):
        await client.store.enqueue(conn, NewTask("sleep", "{}"))

    async def claim(count, token):
        return (await client.store.claim(conn, ["sleep"], "one", 30, count, token=token)).tasks

    token = uuid4()
    (known,) = await claim(1, uuid4())
    lost = await claim(2, token)
    await request_cancel(client, conn, lost[1].id)
    assert await client.store.release_claim(conn, token) == [
        Applied(lost[0].id, "sleep", State.QUEUED, None, None),
        Applied(lost[1].id, "sleep", State.CANCELLED, None, None),
    ]
    assert await client.store.release_claim(conn, token) == []
    assert (await client.get_task(known.id)).state is State.RUNNING
    assert (await client.get_task(lost[0].id)).attempt == 0


@pytest.mark.postgres
@pytest.mark.parametrize("clock", ["now() - interval '2 s' * NEW.id", "date_trunc('hour', now())"])
async def test_a_lost_claim_gives_back_exactly_its_own_tasks_with_any_clock(
    client, conn, run_worker, monkeypatch, clock
):
    """Claims get times that go back, or that are all equal."""
    starts = []

    @task("any_clock", input=In)
    async def handler(ctx, inp):
        starts.append(ctx.task_id)
        await asyncio.sleep(inp.sleep_s)

    original, lost = client.store.claim, []

    async def lose_the_third(c, *args, **kwargs):
        rows = await original(c, *args, **kwargs)
        if rows.tasks and rows.tasks[0].id == 3 and not lost:
            lost.append(rows)
            if isinstance(c, psycopg.AsyncConnection):
                await c.close()
            raise client.store.TEMPORARY_ERRORS[0]("committed claim response lost")
        return rows

    monkeypatch.setattr(client.store, "claim", lose_the_third)
    await conn.execute(
        "CREATE FUNCTION fronta.other_clock() RETURNS trigger LANGUAGE plpgsql AS"
        f" $$ BEGIN NEW.started_at := {clock}; RETURN NEW; END $$;"
        " CREATE TRIGGER other_clock BEFORE UPDATE ON fronta.tasks FOR EACH ROW"
        " WHEN (OLD.state = 'queued' AND NEW.state = 'running')"
        " EXECUTE FUNCTION fronta.other_clock()"
    )
    try:
        async with run_worker(Worker(client, [handler])):
            ids = []
            for sleep_s in (1.5, 0, 0):
                ids.append(await client.enqueue(handler, In(sleep_s=sleep_s)))
                await wait_until(lambda: _started(starts, ids[-1]))
            for i in ids:
                await wait_until(lambda i=i: _state(client, i, State.SUCCEEDED))
    finally:
        await conn.execute("DROP FUNCTION fronta.other_clock() CASCADE")
    assert lost
    assert starts == ids
    assert [(await client.get_task(i)).attempt for i in ids] == [1, 1, 1]


async def _started(starts, task_id):
    return task_id in starts


@pytest.mark.postgres
async def test_a_claim_that_commits_after_its_connection_was_lost_goes_back(
    client, conn, dsn, run_worker, monkeypatch
):
    original, claimed, background = client.store.claim, asyncio.Event(), []

    async def commit_later(*args, **kwargs):
        async with await psycopg.AsyncConnection.connect(dsn) as other:
            assert [r.id for r in (await original(other, *args, **kwargs)).tasks] == [task_id]
            claimed.set()
            await asyncio.sleep(0.5)  # the block commits at its end

    async def claim(c, *args, **kwargs):
        if not background:
            background.append(asyncio.create_task(commit_later(*args, **kwargs)))
            await claimed.wait()
            raise client.store.TEMPORARY_ERRORS[0]("connection lost during the claim")
        return await original(c, *args, **kwargs)

    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    monkeypatch.setattr(client.store, "claim", claim)
    async with run_worker(Worker(client, [sleep_task])):
        await asyncio.gather(*background)
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED))
    assert (await client.get_task(task_id)).attempt == 1


@contextlib.asynccontextmanager
async def _relay(dsn, hold=None, outage=()):
    """A TCP relay before PostgreSQL. An open connection can fall silent without an end.

    `hold(request, answer)` runs before an answer passes. With "refused" or "silent" in `outage`,
    a new connection does not reach the database.
    """
    target = conninfo_to_dict(dsn)
    links = {}  # the task of each connection -> whether its data passes

    async def pump(reader, writer, passing, seen):
        while data := await reader.read(65536):
            await passing.wait()
            await seen(data)
            writer.write(data)

    async def link(reader, writer):
        passing = links[asyncio.current_task()] = asyncio.Event()
        if outage:
            try:
                if "silent" in outage:
                    await passing.wait()
            finally:
                writer.close()
            return
        request = b""

        async def asked(data):
            nonlocal request
            request = data

        async def answered(data):
            if hold is not None:
                await hold(request, data)

        passing.set()
        upstream, server = await asyncio.open_connection(target["host"], target["port"])
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(pump(reader, server, passing, asked)).add_done_callback(
                    lambda _: server.close()
                )
                await pump(upstream, writer, passing, answered)
                writer.close()  # the server ends a connection that brought a cancel request
        finally:
            writer.close()
            server.close()

    async with await asyncio.start_server(link, "127.0.0.1", 0) as listener:
        port = listener.sockets[0].getsockname()[1]
        try:
            yield make_conninfo(dsn, host="127.0.0.1", port=port), links
        finally:
            for connection in links:
                connection.cancel()


@pytest.mark.postgres
async def test_a_worker_gives_up_connections_that_fall_silent(client, dsn, run_worker):
    async with _relay(dsn) as (relayed, links):
        limits = {"statement_timeout_s": 0.5, "connect_timeout_s": 1.0, "pool_size": 1}
        async with run_worker(
            Worker(Client(settings=Settings(dsn=relayed, **{**FAST, **limits})), [sleep_task])
        ):
            first = await client.enqueue(sleep_task, In())
            await wait_until(lambda: _state(client, first, State.SUCCEEDED))
            for passing in links.values():
                passing.clear()
            second = await client.enqueue(sleep_task, In())
            await wait_until(lambda: _state(client, second, State.SUCCEEDED), timeout=20)
    assert (await client.get_task(second)).attempt == 1


@contextlib.asynccontextmanager
async def _worker_behind_a_relay(dsn, *args, **limits):
    """A running worker, and `cut()`, which takes its database away."""
    outage = []
    async with _relay(dsn, outage=outage) as (relayed, links):
        settings = Settings(dsn=relayed, **{**FAST, **limits})
        worker = Worker(Client(settings=settings), *args[:1], workflows=args[1:])
        run = asyncio.create_task(worker.run())
        await asyncio.wait_for(worker.started.wait(), 15)

        def cut(kind):
            outage.append(kind)
            for connection, passing in links.items():
                if kind == "refused":
                    connection.cancel()
                passing.clear()

        yield worker, run, cut, outage
        run.cancel()
        await asyncio.wait({run})


def _not_stored(caplog):
    return [r.getMessage() for r in caplog.records if "did not confirm" in r.getMessage()]


@pytest.mark.postgres
@pytest.mark.parametrize("signals", [1, 2])
@pytest.mark.parametrize("kind", ["refused", "silent"])
async def test_a_shutdown_without_a_database_ends(client, dsn, caplog, kind, signals):
    """With a result that is not stored, and with a claim whose answer got lost."""
    async with _worker_behind_a_relay(dsn, [sleep_task]) as (worker, run, cut, _):
        task_id = await client.enqueue(sleep_task, In(sleep_s=0.5))
        await wait_until(lambda: _held(worker, task_id))
        store, down = worker.client.store, asyncio.Event()
        original = store.claim

        async def claim(*args, **kwargs):
            cut(kind)
            down.set()
            return await original(*args, **kwargs)

        store.claim = claim  # only this worker uses it
        worker._wake.set()
        await asyncio.wait_for(down.wait(), 5)
        await asyncio.sleep(1)
        for _ in range(signals):
            worker.request_shutdown()
        assert await asyncio.wait_for(run, 15) == EXIT_NOT_STORED
    (line,) = _not_stored(caplog)
    assert f"the outcome of task(s) {task_id}" in line
    assert "a claim whose answer got lost" in line
    assert (await client.get_task(task_id)).state is State.RUNNING  # until a reaper finds it


@pytest.mark.postgres
@pytest.mark.parametrize("signals", [1, 2])
@pytest.mark.parametrize("kind", ["refused", "silent"])
async def test_a_database_that_returns_in_a_shutdown_gets_the_result(
    client, dsn, caplog, kind, signals
):
    """The connections from before the outage stay dead."""
    async with _worker_behind_a_relay(dsn, [sleep_task]) as (worker, run, cut, outage):
        task_id = await client.enqueue(sleep_task, In(sleep_s=0.5))
        await wait_until(lambda: _held(worker, task_id))
        cut(kind)
        await asyncio.sleep(1)
        for _ in range(signals):
            worker.request_shutdown()
        await asyncio.sleep(1)
        outage.clear()
        assert await asyncio.wait_for(run, 15) == 0
    assert _not_stored(caplog) == []
    assert (await client.get_task(task_id)).state is State.SUCCEEDED


@pytest.mark.postgres
async def test_a_handler_that_loses_its_lease_in_a_shutdown_is_reported(client, dsn, caplog):
    async with _worker_behind_a_relay(dsn, [sleep_task], grace_s=6.0) as (worker, run, cut, _):
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _held(worker, task_id))
        cut("refused")
        worker.request_shutdown()
        # 13 s if the outage also hit a claim, else 4 s. REFERENCE.md promises `grace_s` + 15 s.
        assert await asyncio.wait_for(run, 6 + 15) == EXIT_NOT_STORED
    (line,) = _not_stored(caplog)
    assert f"the outcome of task(s) {task_id}, whose lease is lost" in line


@pytest.mark.postgres
async def test_an_idle_worker_ends_while_its_question_for_the_next_task_gets_no_answer(dsn):
    """Nothing is lost then, so this is a clean end."""
    asked = asyncio.Event()

    async def hold(request, _answer):
        if b"fronta.next_wake(" in request:
            asked.set()
            await asyncio.sleep(60)

    async with _relay(dsn, hold) as (relayed, _):
        limits = {"statement_timeout_s": 60.0}
        worker = Worker(Client(settings=Settings(dsn=relayed, **{**FAST, **limits})), [sleep_task])
        run = asyncio.create_task(worker.run())
        await asyncio.wait_for(asked.wait(), 15)
        worker.request_shutdown()
        assert await asyncio.wait_for(run, 12) == 0


@pytest.mark.postgres
async def test_workflow_code_does_not_hold_up_a_shutdown_without_a_database(client, dsn):
    """The rollback of its transaction gets no answer."""
    entered = asyncio.Event()

    class Slow:
        name = "slow"

        async def on_events(self, _run, _events):
            entered.set()
            await asyncio.sleep(60)

    limits = {"statement_timeout_s": 60.0}
    async with _worker_behind_a_relay(dsn, [sleep_task], Slow(), **limits) as (worker, run, cut, _):
        async with client.run(Slow(), "one") as opened:
            await opened.enqueue(sleep_task, In())
        await asyncio.wait_for(entered.wait(), 15)
        cut("silent")
        worker.request_shutdown()
        await asyncio.wait_for(run, 15)


@pytest.mark.postgres
async def test_a_cancelled_worker_ends_although_a_rollback_gets_no_answer(client, conn, dsn):
    """The claim is given back with one try: its first answer comes too late, then none comes."""
    claimed, released = asyncio.Event(), asyncio.Event()

    async def hold(request, answer):
        if b"fronta.claim(" in request and b"SELECT 1\0" in answer:
            claimed.set()
            await asyncio.sleep(0.05)
        elif b"pg_advisory_xact_lock" in request:
            released.set()
            await asyncio.sleep(1.5)
        elif b"ROLLBACK\0" in answer:
            await asyncio.sleep(60)

    await client.store.publish_types(conn, [sleep_task.spec])
    await client.enqueue(sleep_task, In())
    limits = {"statement_timeout_s": 0.3, "connect_timeout_s": 1.0, "pool_size": 1}
    async with _relay(dsn, hold) as (relayed, _links):
        worker = Worker(Client(settings=Settings(dsn=relayed, **{**FAST, **limits})), [sleep_task])
        run = asyncio.create_task(worker.run())
        await asyncio.wait_for(claimed.wait(), 10)
        run.cancel()
        done, _ = await asyncio.wait({run}, timeout=10)
        assert done
        assert run.cancelled()
        assert released.is_set()


async def _hold_a_transaction(client, entered):
    async with client.transaction() as tx:
        await tx.enqueue(sleep_task, In())
        entered.set()
        await asyncio.sleep(60)


async def _hold_a_batch(client, entered):
    async with client.subscribe("feed", states=[State.QUEUED], backfill=True) as feed:
        async for _batch in feed:
            entered.set()
            await asyncio.sleep(60)


@pytest.mark.postgres
@pytest.mark.parametrize("application", [_hold_a_transaction, _hold_a_batch])
async def test_a_cancelled_application_leaves_a_silent_connection(client, conn, dsn, application):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.enqueue(sleep_task, In())
    limits = {"statement_timeout_s": 0.5, "connect_timeout_s": 1.0, "pool_size": 1}
    async with (
        _relay(dsn) as (relayed, links),
        Client(settings=Settings(dsn=relayed, **limits)) as remote,
    ):
        for _ in range(2):  # the second time on a new connection, after the end of the first one
            entered = asyncio.Event()
            work = asyncio.create_task(application(remote, entered))
            await asyncio.wait_for(entered.wait(), 10)
            for passing in links.values():
                passing.clear()
            work.cancel()
            done, _ = await asyncio.wait({work}, timeout=5)
            assert done
            assert work.cancelled()
            for passing in links.values():
                passing.set()


@pytest.mark.postgres
async def test_a_feed_reports_a_silent_connection(client):
    limits = {"statement_timeout_s": 0.5, "connect_timeout_s": 1.0}

    async def consume(remote, links):
        async with remote.subscribe("feed") as feed:
            for passing in links.values():
                passing.clear()
            await anext(feed)

    async with (
        _relay(client.settings.dsn) as (relayed, links),
        Client(settings=Settings(dsn=relayed, **limits)) as remote,
    ):
        with pytest.raises(psycopg.OperationalError, match="no answer"):
            await asyncio.wait_for(consume(remote, links), 10)


@pytest.mark.postgres
async def test_a_registration_without_an_answer_fails(client):
    async def hold(request, _answer):
        if b"INSERT INTO fronta.subscriptions" in request:
            await asyncio.sleep(60)

    async def subscribe(remote):
        async with remote.subscribe("feed"):
            pass

    limits = {"statement_timeout_s": 0.5, "connect_timeout_s": 1.0}
    async with (
        _relay(client.settings.dsn, hold) as (relayed, _links),
        Client(settings=Settings(dsn=relayed, **limits)) as remote,
    ):
        with pytest.raises(psycopg.OperationalError, match="no answer"):
            await asyncio.wait_for(subscribe(remote), 10)


@pytest.mark.postgres
async def test_many_slow_answers_are_not_one_silent_connection(client):
    """The limit is for one answer, 1.5 s: this needs four, and all of them together take longer."""
    slow, answers = False, 0

    async def hold(_request, _answer):
        nonlocal answers
        if slow:
            answers += 1
            await asyncio.sleep(0.5)

    limits = {"statement_timeout_s": 0.5, "connect_timeout_s": 1.0}
    async with (
        _relay(client.settings.dsn, hold) as (relayed, _links),
        Client(settings=Settings(dsn=relayed, **limits)) as remote,
        remote.store.short() as conn,
    ):
        slow = True
        for _ in range(4):
            await conn.execute("SELECT 1")
        slow = False
    assert answers >= 4


@pytest.mark.postgres
async def test_a_client_connects_again_soon_after_an_outage(client, maint_dsn):
    """The pause between two tries must not grow with the outage."""
    dsn = client.settings.dsn
    name = conninfo_to_dict(dsn)["dbname"]

    async def works():
        with contextlib.suppress(psycopg.OperationalError):
            await remote.list_tasks()
            return True

    async with (
        Client(settings=Settings(dsn=dsn, connect_timeout_s=1.0)) as remote,
        await psycopg.AsyncConnection.connect(maint_dsn, autocommit=True) as server,
    ):
        await server.execute(f'ALTER DATABASE "{name}" ALLOW_CONNECTIONS false')
        await server.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s", (name,)
        )
        ends = time.monotonic() + 8
        while time.monotonic() < ends:
            assert not await works()
        await server.execute(f'ALTER DATABASE "{name}" ALLOW_CONNECTIONS true')
        await wait_until(works, timeout=4)


@pytest.mark.postgres
async def test_all_types_are_published_in_two_round_trips(client):
    """With round trips for each type, the start of a worker depends on their number."""
    answers = []

    async def hold(_request, answer):
        if b"fingerprint\0" in answer or b"publish_types\0" in answer:  # names of columns
            answers.append(answer)

    async def handler(_ctx, _inp):
        pass

    definitions = [task(f"type{i}", input=In)(handler) for i in range(20)]
    async with _relay(client.settings.dsn, hold) as (relayed, _links):
        worker = Worker(Client(relayed), definitions)
        worker.request_shutdown()  # after the checks of the start
        assert await worker.run() == 0
    assert len(answers) == 2
    async with client.store.short() as conn:
        assert len(await client.store.get_task_types(conn)) == 20


@pytest.mark.postgres
async def test_hints_come_again_after_their_connection_fell_silent(client, conn, monkeypatch):
    """The hint on the silent connection is lost, the next one finds that out."""
    monkeypatch.setattr(hints, "_ANSWER_LIMIT_S", 0.5)
    await conn.execute("LISTEN fronta_wake")
    async with _relay(client.settings.dsn) as (relayed, links), Client(relayed) as remote:
        await remote.enqueue(sleep_task, In())
        assert [n.payload async for n in conn.notifies(timeout=10, stop_after=1)] == ["task:sleep"]
        list(links.values())[-1].clear()  # it connected last
        for _ in range(2):
            await remote.enqueue(sleep_task, In())
            await asyncio.sleep(0.02)
        assert [n.payload async for n in conn.notifies(timeout=10, stop_after=1)] == ["task:sleep"]


@pytest.mark.postgres
async def test_a_listener_finds_out_that_its_connection_fell_silent(client, monkeypatch):
    monkeypatch.setattr(postgres, "_LISTEN_CHECK_S", 0.2)
    heard = []

    async def times(count):
        return len(heard) == count

    async with _relay(client.settings.dsn) as (relayed, links):
        settings = client.settings.model_copy(update={"dsn": relayed, "connect_timeout_s": 1.0})
        async with Client(settings=settings) as remote:
            listening = asyncio.create_task(remote.store.listen(heard.append))
            await wait_until(lambda: times(1))
            for passes in links.values():
                passes.clear()
            await client.enqueue(sleep_task, In())  # this hint gets lost
            await wait_until(lambda: times(2))
            assert [hint.kind for hint in heard] == ["missed", "missed"]
            listening.cancel()


async def test_workers_forked_from_one_application_have_their_own_identity(client, conn, settings):
    application = """
import asyncio, os
from tests.workers import sleep_task
from fronta import Client, Worker
worker = Worker(Client(), [sleep_task])
child = os.fork()
asyncio.run(worker.run())
if child:
    os.waitpid(child, 0)
"""
    await client.store.publish_types(conn, [sleep_task.spec])
    ids = [await client.enqueue(sleep_task, In(sleep_s=0.5)) for _ in range(8)]
    env = worker_env(settings, FRONTA_CONCURRENCY="4")
    processes = subprocess.Popen(  # noqa: S603  # our own code, fixed argv
        [sys.executable, "-c", application], cwd=REPO, env=env, start_new_session=True
    )
    try:
        for i in ids:
            await wait_until(lambda i=i: _state(client, i, State.SUCCEEDED), timeout=20)
    finally:
        os.killpg(processes.pid, signal.SIGTERM)
        await asyncio.to_thread(processes.wait, 20)
    workers = {(await client.get_task(i)).worker for i in ids}
    assert len(workers) == len({w.split(":")[1] for w in workers}) == 2


async def test_an_outage_longer_than_the_lease_never_starts_a_task_without_retries_again(
    client, conn, settings, run_worker, monkeypatch
):
    """The worker forgets a started task when its lease ends, but the row still names the worker."""
    starts = []

    @task("once", input=In)
    async def once(ctx, _inp):
        starts.append(ctx.task_id)
        await asyncio.sleep(60)

    outage = asyncio.Event()

    def cut(name):
        real = getattr(client.store, name)

        async def call(*args, **kwargs):
            if outage.is_set():
                raise client.store.TEMPORARY_ERRORS[0]("simulated outage")
            return await real(*args, **kwargs)

        monkeypatch.setattr(client.store, name, call)

    for name in ("claim", "release_claim", "renew", "reap"):
        cut(name)
    async with run_worker(Worker(client, [once])) as worker:
        task_id = await client.enqueue(once, In())
        await wait_until(lambda: _held(worker, task_id))
        outage.set()
        await wait_until(lambda: _gone(worker, task_id), timeout=settings.lease_s + 5)
        outage.clear()
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=10)
    row = await client.store.get_task(conn, task_id)
    assert (row.attempt, row.reason) == (1, Reason.WORKER_LOST)
    assert starts == [task_id]


async def test_a_reclaimed_task_is_renewed_while_its_lost_attempt_cleans_up(
    client, conn, settings, run_worker
):
    """One worker can own two attempts of one task; the end of the first must not orphan the other.

    The second attempt outlives several leases, so it succeeds only if its renewals continue.
    """
    ended = []

    @task("reclaimed", input=In)
    async def handler(ctx, _inp):
        if ctx.attempt > 1:
            await asyncio.sleep(4 * settings.lease_s)
            ended.append(ctx.attempt)
            return
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(1.5 * settings.lease_s)  # cleanup within the grace period
            ended.append(ctx.attempt)

    patient = settings.model_copy(update={"grace_s": 5.0})
    async with run_worker(Worker(Client(settings=patient), [handler])) as worker:
        task_id = await client.enqueue(handler, In(), retries=1)
        await wait_until(lambda: _held(worker, task_id))
        async with conn.transaction():  # no renewal may slip in between
            await conn.execute("UPDATE fronta.tasks SET lease_until = now() - interval '1 s'")
            await client.store.reap(conn)

        async def two_attempts():
            return [a.row.attempt for a in worker.attempts.values()] == [1, 2]

        await wait_until(two_attempts)
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=15)
    assert ended == [1, 2]
