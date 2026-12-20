"""Shutdown: graceful signals, immediate second signal, fatal handler, blocked event loop."""

from __future__ import annotations

import asyncio
import signal
import sys
import threading
import time
from collections import Counter
from typing import Any

import pytest

from fronta import Reason, Sandbox, State, Worker, process_task, sandbox, task
from fronta import worker as worker_module
from fronta.model import NewTask
from fronta.worker import EXIT_FATAL
from tests.conftest import leftover_sandboxes, wait_until
from tests.workers import In, blocker_task, long_proc, sleep_task, stubborn_task

requires_linux = pytest.mark.skipif(
    sys.platform != "linux", reason="sandbox process management requires Linux"
)


async def is_running(client, task_id):
    return (await client.get_task(task_id)).state is State.RUNNING


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
async def test_graceful_signal_finishes_quick_attempts_and_stops_the_rest(
    client, conn, settings, subprocess_worker, sig
):
    await client.store.publish_types(conn, [sleep_task.spec])
    quick = await client.enqueue(sleep_task, In(n=1, sleep_s=0.5))
    slow = await client.enqueue(sleep_task, In(n=2, sleep_s=60), retries=1)
    once = await client.enqueue(sleep_task, In(n=3, sleep_s=60))
    proc = subprocess_worker("tests.subworkers:crash_worker")
    await wait_until(lambda: is_running(client, slow), timeout=20)
    await wait_until(lambda: is_running(client, once), timeout=20)
    proc.send_signal(sig)
    assert proc.wait(timeout=settings.grace_s + 20) == 0
    finished = await client.get_task(quick)
    assert finished.state is State.SUCCEEDED
    stopped = await client.get_task(slow)
    assert (stopped.state, stopped.reason, stopped.attempt) == (State.QUEUED, Reason.SHUTDOWN, 1)
    assert stopped.token is None
    failed = await client.get_task(once)  # its handler ran: without retries it never starts again
    assert (failed.state, failed.reason, failed.attempt) == (State.FAILED, Reason.SHUTDOWN, 1)
    cur = await conn.execute("SELECT run_at <= now() FROM fronta.tasks WHERE id = %s", (slow,))
    assert (await cur.fetchone())[0]
    # Nothing was claimed after the signal: the task stays queued.
    time.sleep(1.0)
    assert (await client.get_task(slow)).state is State.QUEUED


async def test_second_signal_skips_the_grace_wait(client, conn, subprocess_worker):
    await client.store.publish_types(conn, [sleep_task.spec])
    slow = await client.enqueue(sleep_task, In(sleep_s=60), retries=1)
    proc = subprocess_worker("tests.subworkers:crash_worker", FRONTA_GRACE_S="30")
    await wait_until(lambda: is_running(client, slow), timeout=20)
    started = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    time.sleep(0.5)  # back-to-back signals of the same number coalesce in the kernel
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=20) == 0
    assert time.monotonic() - started < 15
    assert (await client.get_task(slow)).reason is Reason.SHUTDOWN


async def test_in_process_shutdown_stops_running_attempts(client, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        slow = await client.enqueue(sleep_task, In(sleep_s=60), retries=1)
        await wait_until(lambda: is_running(client, slow))
    stopped = await client.get_task(slow)
    assert (stopped.state, stopped.reason) == (State.QUEUED, Reason.SHUTDOWN)


async def test_handler_ignoring_cancellation_is_fatal_after_every_outcome_is_stored(
    client, conn, subprocess_worker
):
    await client.store.publish_types(conn, [stubborn_task.spec])
    await client.store.publish_types(conn, [sleep_task.spec])
    stubborn = await client.enqueue(stubborn_task, In())
    env = {"FRONTA_ATTEMPT_TIMEOUT_S": "4", "FRONTA_KILL_TIMEOUT_S": "0.5"}
    proc = subprocess_worker("tests.subworkers:fatal_worker", **env)
    await wait_until(lambda: is_running(client, stubborn), timeout=20)
    await asyncio.sleep(3)  # the worker must exit before the bystander reaches its own timeout
    bystander = await client.enqueue(sleep_task, In(sleep_s=60), retries=1)
    await wait_until(lambda: is_running(client, bystander), timeout=20)
    # attempt timeout 4 s + grace 1 s + kill timeout 0.5 s, then the worker must exit 70.
    assert proc.wait(timeout=60) == EXIT_FATAL
    fenced = await client.get_task(stubborn)
    assert (fenced.state, fenced.reason) == (State.FAILED, Reason.TIMEOUT)
    stopped = await client.get_task(bystander)
    assert (stopped.state, stopped.reason, stopped.attempt) == (State.QUEUED, Reason.SHUTDOWN, 1)
    stderr = proc.stderr.read().decode()
    assert "ignored cancellation" in stderr


async def test_blocked_event_loop_trips_the_watchdog(client, conn, settings, subprocess_worker):
    await client.store.publish_types(conn, [blocker_task.spec])
    blocker = await client.enqueue(blocker_task, In())
    proc = subprocess_worker("tests.subworkers:blocker_worker")
    await wait_until(lambda: is_running(client, blocker), timeout=20)
    started = time.monotonic()
    assert proc.wait(timeout=settings.lease_s + 15) == EXIT_FATAL
    assert time.monotonic() - started < settings.lease_s + 10
    stderr = proc.stderr.read().decode()
    assert "event loop blocked" in stderr
    # The attempt is left to the reaper of the next worker: nothing heartbeats it anymore.
    row = await client.get_task(blocker)
    assert row.state is State.RUNNING
    cur = await conn.execute(
        "SELECT lease_until < now() + interval '2 s' FROM fronta.tasks WHERE id = %s", (blocker,)
    )
    assert (await cur.fetchone())[0]


async def test_a_claim_that_lands_after_the_shutdown_signal_is_released_not_started(
    client, run_worker, monkeypatch
):
    entered: list[int] = []

    @task("entering", input=In)
    async def entering(ctx: Any, inp: In) -> None:
        del inp
        entered.append(ctx.task_id)
        await asyncio.sleep(60)

    original = client.store.claim
    holder: dict[str, Worker] = {}

    async def claim_then_stop(*args, **kwargs):
        row = await original(*args, **kwargs)
        if row.tasks:
            holder["worker"].request_shutdown()  # the signal lands while the claim is in flight
        return row

    monkeypatch.setattr(client.store, "claim", claim_then_stop)
    worker = Worker(client, [entering])
    holder["worker"] = worker
    async with run_worker(worker):
        task_id = await client.enqueue(entering, In())
        await wait_until(lambda: _released(client, task_id), timeout=10)
    row = await client.get_task(task_id)
    assert row.state is State.QUEUED
    assert row.attempt == 0  # given back: the handler never ran, so no attempt was used
    assert row.token is None
    assert entered == []


async def test_graceful_shutdown_waits_for_an_unresolved_final_transition(
    client, settings, monkeypatch
):
    """The worker does not exit while a fenced transition still lacks a definitive answer."""
    original = client.store.complete
    gate = {"open": False, "calls": 0}

    async def gated(*args, **kwargs):
        gate["calls"] += 1
        if not gate["open"]:
            msg = "simulated outage"
            raise client.store.TEMPORARY_ERRORS[0](msg)
        return await original(*args, **kwargs)

    monkeypatch.setattr(client.store, "complete", gated)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    worker = Worker(client, [sleep_task])
    run = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 15)
    task_id = await client.enqueue(sleep_task, In(n=1, sleep_s=0.2))
    await wait_until(lambda: _calls_at_least(gate, 3), timeout=10)  # retrying against the outage
    worker.request_shutdown()
    await asyncio.sleep(settings.grace_s + 2 * settings.kill_timeout_s + 1)
    assert not run.done()  # still waiting for the database, not exited
    assert (await client.get_task(task_id)).state is State.RUNNING
    gate["open"] = True
    assert await asyncio.wait_for(run, 20) == 0
    row = await client.get_task(task_id)
    assert row.state is State.SUCCEEDED
    assert row.result["n"] == 1


async def test_a_second_signal_abandons_an_unresolved_transition(client, monkeypatch, caplog):
    async def down(*_args, **_kwargs):
        msg = "simulated outage"
        raise client.store.TEMPORARY_ERRORS[0](msg)

    monkeypatch.setattr(client.store, "complete", down)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    worker = Worker(client, [sleep_task])
    run = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 15)
    task_id = await client.enqueue(sleep_task, In(sleep_s=0.2))
    await wait_until(lambda: _state_is(client, task_id, State.RUNNING), timeout=10)
    await asyncio.sleep(1.0)
    with caplog.at_level("ERROR", logger="fronta.worker"):
        worker.request_shutdown()
        worker.request_shutdown()
        assert await asyncio.wait_for(run, 20) == 0
    assert any("abandoned unsettled attempt" in r.message for r in caplog.records)
    assert (await client.get_task(task_id)).state is State.RUNNING  # left to the reaper


async def _calls_at_least(gate, n):
    return gate["calls"] >= n


async def _state_is(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def test_the_watchdog_thread_ends_with_the_worker(client, run_worker):
    before = threading.active_count()
    async with run_worker(Worker(client, [sleep_task])):
        assert threading.active_count() == before + 1
    await wait_until(lambda: _threads_back_to(before), timeout=5)


@requires_linux
async def test_a_failing_scavenger_does_not_stop_the_reaper(
    client, conn, run_worker, monkeypatch, caplog
):
    def broken() -> int:
        msg = "simulated /proc failure"
        raise OSError(msg)

    monkeypatch.setattr(sandbox, "scavenge_orphans", broken)
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.store.enqueue(conn, NewTask("sleep", "{}", retries=1), notify=False)
    stale = (
        (
            await client.store.claim(conn, types=["sleep"], worker="ghost", lease_s=0.1, count=1)
        ).tasks
        or [None]
    )[0]
    assert stale is not None
    with caplog.at_level("WARNING", logger="fronta.worker"):
        async with run_worker(Worker(client, [long_proc, sleep_task])):
            await wait_until(lambda: _reaped_and_rerun(client, task_id), timeout=20)
    assert any("scavenger failed" in record.message for record in caplog.records)


async def _released(client, task_id):
    row = await client.get_task(task_id)
    return row.state is State.QUEUED and row.worker is not None


async def _threads_back_to(count):
    return threading.active_count() <= count


async def _reaped_and_rerun(client, task_id):
    row = await client.get_task(task_id)
    return row.attempt == 2 and row.state is State.SUCCEEDED


async def test_a_second_signal_during_phase_two_settles_every_controller_before_exit(
    client, settings, monkeypatch, caplog
):
    """The release is stuck on an outage; the second signal must still end every controller."""

    async def down(*_args, **_kwargs):
        msg = "simulated outage"
        raise client.store.TEMPORARY_ERRORS[0](msg)

    monkeypatch.setattr(client.store, "complete", down)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    worker = Worker(client, [sleep_task])
    run = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 15)
    task_id = await client.enqueue(sleep_task, In(sleep_s=60))
    await wait_until(lambda: _state_is(client, task_id, State.RUNNING), timeout=10)
    with caplog.at_level("ERROR", logger="fronta.worker"):
        worker.request_shutdown()  # phase 1: grace; phase 2: stop -> release retries forever
        await asyncio.sleep(settings.grace_s + 1.5)
        assert not run.done()
        started = time.monotonic()
        worker.request_shutdown()  # the second signal lands during phase 2
        assert await asyncio.wait_for(run, 60) == 0
    assert time.monotonic() - started < worker._stop_budget_s() * 2 + 5
    assert worker.attempts == {}
    live = [
        t.get_name()
        for t in asyncio.all_tasks()
        if t.get_name().startswith(("attempt-", "renewals", "run-"))
    ]
    assert live == []
    assert any("abandoned unsettled attempt" in r.message for r in caplog.records)


async def test_the_release_of_an_unstarted_claim_retries_through_an_outage(
    client, run_worker, monkeypatch
):
    original_claim = client.store.claim
    original_release = client.store.complete
    holder: dict[str, Worker] = {}
    outage = {"left": 3}

    async def claim_then_stop(*args, **kwargs):
        row = await original_claim(*args, **kwargs)
        if row.tasks:
            holder["worker"].request_shutdown()
        return row

    async def flaky_release(*args, **kwargs):
        if outage["left"] > 0:
            outage["left"] -= 1
            msg = "simulated outage"
            raise client.store.TEMPORARY_ERRORS[0](msg)
        return await original_release(*args, **kwargs)

    monkeypatch.setattr(client.store, "claim", claim_then_stop)
    monkeypatch.setattr(client.store, "complete", flaky_release)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    worker = Worker(client, [sleep_task])
    holder["worker"] = worker
    async with run_worker(worker):
        task_id = await client.enqueue(sleep_task, In(sleep_s=60))
        await wait_until(lambda: _released(client, task_id), timeout=15)
    assert outage["left"] == 0
    row = await client.get_task(task_id)
    assert (row.state, row.attempt) == (State.QUEUED, 0)


async def test_a_worker_cancelled_during_a_claim_gives_the_tasks_back(client, monkeypatch):
    original, claimed = client.store.claim, asyncio.Event()

    async def claim(*args, **kwargs):
        rows = await original(*args, **kwargs)
        if rows.tasks:
            claimed.set()
            await asyncio.sleep(60)  # the answer is on its way
        return rows

    task_id = await client.enqueue(sleep_task, In())
    monkeypatch.setattr(client.store, "claim", claim)
    run = asyncio.create_task(Worker(client, [sleep_task]).run())
    await asyncio.wait_for(claimed.wait(), 10)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, 10)
    row = await client.get_task(task_id)
    assert (row.state, row.attempt) == (State.QUEUED, 0)


@requires_linux
async def test_a_second_signal_during_phase_two_settles_a_process_runner_and_its_sandbox(
    client, conn, settings, monkeypatch, caplog
):
    """A hostile sandbox plus a release stuck on an outage: the second signal must end it all."""

    async def down(*_args, **_kwargs):
        msg = "simulated outage"
        raise client.store.TEMPORARY_ERRORS[0](msg)

    monkeypatch.setattr(client.store, "complete", down)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    hostile = process_task(
        "hostile_shutdown",
        ["/bin/sh", "-c", "trap '' TERM; setsid sleep 600 & sleep 600"],
        input=In,
        sandbox=Sandbox(max_pids=20),
    )
    worker = Worker(client, [hostile])
    run = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 15)
    task_id = await client.store.enqueue(conn, NewTask("hostile_shutdown", "{}"), notify=False)
    await wait_until(lambda: _state_is(client, task_id, State.RUNNING), timeout=10)
    await wait_until(lambda: _has_task_marker(task_id), timeout=10)
    with caplog.at_level("ERROR", logger="fronta.worker"):
        worker.request_shutdown()
        await asyncio.sleep(settings.grace_s + 0.5)  # phase 1 over, phase 2 stops the sandbox
        started = time.monotonic()
        worker.request_shutdown()
        assert await asyncio.wait_for(run, 90) == 0
    assert time.monotonic() - started < worker._stop_budget_s() * 2 + 5
    assert worker.attempts == {}
    live = [
        t.get_name()
        for t in asyncio.all_tasks()
        if t.get_name().startswith(("attempt-", "renewals", "run-"))
    ]
    assert live == []
    assert sandbox.find_marked("FRONTA_TASK_ID", str(task_id)) == []
    assert leftover_sandboxes() == []
    assert any("abandoned unsettled attempt" in r.message for r in caplog.records)


async def test_an_immediate_shutdown_cuts_a_stuck_unstarted_release_short(
    client, monkeypatch, caplog
):
    original_claim = client.store.claim
    holder: dict[str, Worker] = {}

    async def claim_then_stop_twice(*args, **kwargs):
        row = await original_claim(*args, **kwargs)
        if row.tasks:
            holder["worker"].request_shutdown()
            holder["worker"].request_shutdown()
        return row

    async def down(*_args, **_kwargs):
        msg = "simulated outage"
        raise client.store.TEMPORARY_ERRORS[0](msg)

    monkeypatch.setattr(client.store, "claim", claim_then_stop_twice)
    monkeypatch.setattr(client.store, "complete", down)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 5.0)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 5.0)
    worker = Worker(client, [sleep_task])
    holder["worker"] = worker
    run = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 15)
    started = time.monotonic()
    task_id = await client.enqueue(sleep_task, In(sleep_s=60))
    with caplog.at_level("ERROR", logger="fronta.worker"):
        assert await asyncio.wait_for(run, 30) == 0
    assert time.monotonic() - started < 10  # no 5 s retry sleep, no second connection timeout
    assert any("abandoned by an immediate shutdown" in r.message for r in caplog.records)
    assert (await client.get_task(task_id)).state is State.RUNNING  # left to the reaper


async def _has_task_marker(task_id):
    return bool(sandbox.find_marked("FRONTA_TASK_ID", str(task_id)))


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None):
    return (
        await client.store.claim(
            conn, types=types or ["sleep"], worker="batch", lease_s=30, count=count
        )
    ).tasks


async def batch_seed(client, conn, definition=sleep_task, count=16):
    await client.store.publish_types(conn, [definition.spec])
    return [
        await client.store.enqueue(conn, NewTask(definition.name, "{}", retries=1), notify=False)
        for _ in range(count)
    ]


async def batch_all_done(conn, ids):
    rows = await (
        await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE id=ANY(%s) AND state='succeeded'", (ids,)
        )
    ).fetchone()
    return rows[0] == len(ids)


@pytest.mark.skipif(sys.platform != "linux", reason="bubblewrap process sandboxes require Linux")
async def test_process_batch_settles_sandboxes_before_acknowledging_outcomes(
    client, conn, monkeypatch, run_worker
):
    definition = process_task("process_batch", ["/bin/sh", "-c", "sleep 1; cat"], input=In)
    ids = await batch_seed(client, conn, definition, 12)
    original = client.store.complete
    written = []

    async def checked_write(c, batch):
        for outcome in batch:
            assert not await asyncio.to_thread(
                sandbox.find_marked, "FRONTA_TASK_ID", str(outcome.id)
            )
        written.extend(batch)
        return await original(c, batch)

    monkeypatch.setattr(client.store, "complete", checked_write)

    async def started():
        return (await client.get_task(ids[0])).state is State.RUNNING

    async def terminal():
        row = await (
            await conn.execute(
                "SELECT count(*) FROM fronta.tasks WHERE id=ANY(%s)"
                " AND state IN ('succeeded','cancelled')",
                (ids,),
            )
        ).fetchone()
        return row[0] == len(ids)

    async with run_worker(Worker(client, [definition])):
        await wait_until(started)
        await client.store.request_cancel(conn, ids[0])
        await wait_until(terminal, timeout=30)
    assert Counter(c.reason for c in written) == {None: 11, Reason.CANCELLED: 1}
    assert (await client.get_task(ids[0])).state is State.CANCELLED
    assert [(await client.get_task(i)).attempt for i in ids] == [1] * len(ids)


async def test_shutdown_releases_every_unstarted_batch_row(client, conn, monkeypatch):
    ids = await batch_seed(client, conn, count=5)
    worker = Worker(client, [sleep_task])
    original = client.store.claim

    async def stop_after_claim(*args, **kwargs):
        rows = await original(*args, **kwargs)
        worker.request_shutdown()
        return rows

    monkeypatch.setattr(client.store, "claim", stop_after_claim)
    assert await worker.run() == 0
    for i in ids:
        row = await client.get_task(i)
        assert (row.state, row.attempt) == (State.QUEUED, 0)
        assert row.result is None
