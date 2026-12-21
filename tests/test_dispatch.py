"""Claims never start with a consumed lease: lease timestamps come from the moment the row is
written, lock waits are bounded, every claimed row is dispatched as soon as its own claim returns,
and a claim that reached the worker late renews or steps aside before anything runs."""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from dataclasses import replace
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from fronta import Client, Reason, Settings, State, Worker, task
from fronta import worker as worker_module
from fronta.model import Claim, Completion, NewTask
from fronta.worker import _Completions
from tests.conftest import CLAIM_TOKEN, FAST, completion, request_cancel, settle, wait_until
from tests.workers import In, limited_task, sleep_task

STOP_CLAIMS = "SELECT fronta.stop_claims()"  # as a pause or a deployment that is not finished


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def _finished(client, task_id):
    return (await client.get_task(task_id)).finished_at is not None


async def _remaining_lease(conn, task_id) -> float:
    cur = await conn.execute(
        "SELECT extract(epoch FROM lease_until - clock_timestamp())"
        " FROM fronta.tasks WHERE id = %s",
        (task_id,),
    )
    return float((await cur.fetchone())[0])


@pytest.mark.postgres
async def test_a_claim_that_waits_for_a_change_returns_a_full_lease(client, conn, dsn):
    await client.set_limit("service", running=2)
    await client.store.publish_types(conn, [limited_task.spec])
    await client.store.enqueue(conn, NewTask("limited", "{}"))
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute(STOP_CLAIMS)
        claiming = asyncio.create_task(
            client.store.claim(conn, types=["limited"], worker="w", lease_s=2, count=16)
        )
        await asyncio.sleep(1)
        assert not claiming.done()
    rows = (await asyncio.wait_for(claiming, 1)).tasks
    assert len(rows) == 1
    assert await _remaining_lease(conn, rows[0].id) > 1.5


@pytest.mark.postgres
async def test_a_renewal_does_not_wait_for_a_locked_row(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.store.enqueue(conn, NewTask("sleep", "{}"))
    row = (
        (
            await client.store.claim(
                conn, types=["sleep"], worker="w", lease_s=2.0, count=1, token=CLAIM_TOKEN
            )
        ).tasks
        or [None]
    )[0]
    assert row is not None
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute("SELECT 1 FROM fronta.tasks WHERE id = %s FOR UPDATE", (task_id,))
        lease, lost = (task_id, CLAIM_TOKEN), (task_id, uuid4())
        async with asyncio.timeout(1):
            assert await client.store.renew(conn, [lease, lost], 60) == {lease: None}
        assert await _remaining_lease(conn, task_id) < 2
        await holder.rollback()
        assert await client.store.renew(conn, [lease], 60) == {lease: False}
    assert await _remaining_lease(conn, task_id) > 58


@pytest.mark.postgres
@pytest.mark.parametrize("operation", ["complete", "release_claim"])
async def test_a_completion_settles_the_row_of_a_renewal_after_its_commit(
    client, conn, dsn, operation
):
    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(2):
        await client.store.enqueue(conn, NewTask("sleep", "{}"))
    rows = sorted(
        (
            await client.store.claim(
                conn, types=["sleep"], worker="w", lease_s=30, count=2, token=CLAIM_TOKEN
            )
        ).tasks,
        key=lambda row: row.id,
    )
    low, high = rows
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        # The renewal holds low until its commit, with a new row version. The write does not wait
        # for it: it settles high now, and low after the commit.
        lease = (low.id, CLAIM_TOKEN)
        assert await client.store.renew(holder, [lease], 30) == {lease: False}
        write = asyncio.create_task(
            client.store.complete(conn, [completion(r, "succeed", "null") for r in rows[::-1]])
            if operation == "complete"
            else client.store.release_claim(conn, CLAIM_TOKEN)
        )
        try:

            async def high_settled():
                row = await (
                    await holder.execute("SELECT token FROM fronta.tasks WHERE id = %s", (high.id,))
                ).fetchone()
                return row[0] is None

            await wait_until(high_settled)
            assert not write.done()
        finally:
            await holder.commit()
            await asyncio.wait_for(write, 5)
    expected = State.SUCCEEDED if operation == "complete" else State.QUEUED
    for row in rows:
        assert (await client.get_task(row.id)).state is expected


@pytest.mark.postgres
async def test_a_worker_behind_a_long_type_lock_runs_the_task_once_with_a_fresh_lease(
    client, dsn, settings, run_worker
):
    """The lock outlives the lease (1 s): claims give up at half a lease and retry; the eventual
    claim runs the task exactly once while the worker's own reaper keeps running."""
    await client.set_limit("service", running=2)
    async with run_worker(Worker(client, [limited_task])):
        async with await psycopg.AsyncConnection.connect(dsn) as holder:
            await holder.execute(STOP_CLAIMS)
            task_id = await client.enqueue(limited_task, In(n=1, sleep_s=0.3))
            await asyncio.sleep(2.5 * settings.lease_s)
            assert (await client.get_task(task_id)).state is State.QUEUED  # nothing started stale
            await holder.rollback()
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=15)
    row = await client.get_task(task_id)
    assert row.attempt == 1
    assert row.result["n"] == 1


async def test_a_claimed_row_starts_before_slower_sibling_claims_return(
    client, conn, dsn, run_worker, monkeypatch
):
    """Two parallel claims: the second stalls longer than a lease; the first's row must not wait."""
    tuned = Client(settings=Settings(dsn=dsn, **{**FAST, "pool_size": 3}))  # two claims in parallel
    original = tuned.store.claim
    calls = {"n": 0}

    async def claim(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            await asyncio.sleep(3.0)
            return Claim([])
        return await original(*args, **kwargs)

    monkeypatch.setattr(tuned.store, "claim", claim)
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=2, sleep_s=0.3))
    async with run_worker(Worker(tuned, [sleep_task])):
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=10)
    row = await client.get_task(task_id)
    assert row.attempt == 1  # never reaped: its attempt ran while the sibling was still stalled


async def test_a_claim_returned_after_its_lease_expired_does_not_run(
    client, dsn, run_worker, monkeypatch
):
    """The row reaches the worker after the reaper requeued it: the stale attempt renews first,
    learns the lease is gone and never runs the handler; the requeued row runs once."""
    runs: list[int] = []

    @task("late_dispatch", input=In)
    async def late(ctx: Any, inp: In) -> int:
        runs.append(ctx.attempt)
        return inp.n

    tuned = Client(settings=Settings(dsn=dsn, **{**FAST, "pool_size": 2}))  # one claim at a time
    original = tuned.store.claim
    delayed = {"done": False}

    async def claim(*args, **kwargs):
        row = await original(*args, **kwargs)
        if row.tasks and not delayed["done"]:
            delayed["done"] = True
            await asyncio.sleep(tuned.settings.lease_s + 2)  # the reaper acts meanwhile
        return row

    monkeypatch.setattr(tuned.store, "claim", claim)
    async with run_worker(Worker(tuned, [late])):
        task_id = await client.enqueue(late, In(n=5), retries=1)
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=20)
    row = await client.get_task(task_id)
    assert row.attempt == 2  # the stale claim was reaped and the row claimed again
    assert runs == [2]  # only the fresh attempt ever ran the handler
    assert row.result == 5


def _late_claims(store, monkeypatch, seconds):
    """The first claim reaches the database late: the worker must take its lease for an old one."""
    original = store.claim
    late = []

    async def claim(*args, **kwargs):
        if not late:
            late.append(True)
            await asyncio.sleep(seconds)
        return await original(*args, **kwargs)

    monkeypatch.setattr(store, "claim", claim)


async def test_a_claim_that_took_longer_than_a_lease_runs_its_tasks(
    client, settings, run_worker, monkeypatch
):
    ids = [await client.enqueue(sleep_task, In()) for _ in range(3)]
    _late_claims(client.store, monkeypatch, 1.2 * settings.lease_s)
    async with run_worker(Worker(client, [sleep_task])):
        for task_id in ids:
            await wait_until(lambda i=task_id: _finished(client, i))
    rows = [await client.get_task(i) for i in ids]
    assert [(r.state, r.attempt) for r in rows] == [(State.SUCCEEDED, 1)] * 3


@pytest.mark.parametrize("event", ["signal", "outage"])
async def test_a_late_claim_goes_back_when_its_handler_must_not_start(
    client, settings, run_worker, monkeypatch, event
):
    """The shutdown signal or an outage comes while the worker renews the leases of the claim."""
    starts = []

    @task("not_started", input=In)
    async def handler(ctx, _inp):
        starts.append(ctx.attempt)

    original = client.store.renew
    worker = Worker(client, [handler])
    renewing = asyncio.Event()

    async def renew(*args):
        first = not renewing.is_set()
        renewing.set()
        if event == "signal":
            worker.request_shutdown()
        elif first:
            raise client.store.TEMPORARY_ERRORS[0]("simulated outage")
        return await original(*args)

    task_id = await client.enqueue(handler, In())
    _late_claims(client.store, monkeypatch, 1.2 * settings.lease_s)
    monkeypatch.setattr(client.store, "renew", renew)
    async with run_worker(worker):
        await asyncio.wait_for(renewing.wait(), 10)
        if event == "outage":
            await wait_until(lambda: _finished(client, task_id))
    row = await client.get_task(task_id)
    if event == "signal":
        assert (row.state, row.attempt, starts) == (State.QUEUED, 0, [])
    else:  # it went back without a charge, and the next claim started it
        assert (row.state, row.attempt, starts) == (State.SUCCEEDED, 1, [1])


async def test_a_handler_never_starts_with_an_old_lease_after_the_loop_was_blocked(
    client, settings, run_worker
):
    """The first handler of the batch blocks the event loop before the second one starts."""
    slow = Client(settings=settings.model_copy(update={"lease_s": 2.0, "heartbeat_s": 0.4}))
    started = {}

    @task("blocks_loop", input=In)
    async def blocks(_ctx, inp):
        time.sleep(inp.sleep_s)  # the fault under test

    @task("started_late", input=In)
    async def second(ctx, _inp):
        started[ctx.task_id] = time.time()
        await asyncio.sleep(0)

    blocker = await client.enqueue(blocks, In(sleep_s=1.5), priority=1)
    ids = [await client.enqueue(second, In()) for _ in range(2)]
    async with run_worker(Worker(slow, [blocks, second])):
        for task_id in ids:
            await wait_until(lambda i=task_id: _finished(client, i))
    assert (await client.get_task(blocker)).state is State.SUCCEEDED
    for task_id in ids:
        row = await client.get_task(task_id)
        assert (row.state, row.attempt) == (State.SUCCEEDED, 1)
        assert started[task_id] - row.started_at.timestamp() < 1.0


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None):
    return (
        await client.store.claim(conn, types or ["sleep"], "batch", 30, count, token=CLAIM_TOKEN)
    ).tasks


async def batch_seed(client, conn, definition=sleep_task, count=16):
    await client.store.publish_types(conn, [definition.spec])
    return [
        await client.store.enqueue(conn, NewTask(definition.name, "{}", retries=1))
        for _ in range(count)
    ]


async def batch_all_done(conn, ids):
    rows = await (
        await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE id=ANY(%s) AND state='succeeded'", (ids,)
        )
    ).fetchone()
    return rows[0] == len(ids)


async def test_mixed_completions_fence_every_row_and_retry_idempotently(client, conn):
    ids = await batch_seed(client, conn, count=9)
    rows = await batch_claims(client, conn)
    for i in (3, 5, 6):
        await request_cancel(client, conn, ids[i])
    await settle(client, conn, rows[8], "succeed", '"already"')
    ends = [
        "succeed",
        Reason.ERROR,
        Reason.NON_RETRYABLE,
        Reason.CANCELLED,
        "release",
        "release",
        Reason.TIMEOUT,
        "succeed",
        "succeed",
    ]
    outcomes = [completion(r, e, '{"value":1}') for r, e in zip(rows, ends, strict=False)]
    outcomes[7] = replace(outcomes[7], token=uuid4())
    applied = await client.store.complete(conn, outcomes)
    assert {task.id: task.state for task in applied} == dict(
        zip(
            ids[:7],
            [
                State.SUCCEEDED,
                State.QUEUED,
                State.FAILED,
                State.CANCELLED,
                State.QUEUED,
                State.CANCELLED,
                State.CANCELLED,
            ],
            strict=True,
        )
    )
    assert await client.store.complete(conn, outcomes) == []
    fresh = [await client.get_task(i) for i in ids]
    assert [(r.attempt, r.reason) for r in fresh[:7]] == [
        (1, None),
        (1, Reason.ERROR),
        (1, Reason.NON_RETRYABLE),
        (1, Reason.CANCELLED),
        (0, None),
        (0, Reason.CANCELLED),
        (1, Reason.CANCELLED),
    ]
    assert fresh[0].result == {"value": 1}
    assert fresh[8].result == "already"
    assert fresh[7].state is State.RUNNING


@pytest.mark.postgres
async def test_batch_obeys_caller_rollback(client, conn, dsn):
    ids = await batch_seed(client, conn, count=4)
    rows = await batch_claims(client, conn)
    async with await psycopg.AsyncConnection.connect(dsn) as caller, caller.transaction():
        assert (
            len(await client.store.complete(caller, [completion(r, "succeed", "1") for r in rows]))
            == 4
        )
        raise psycopg.Rollback
    assert all([(await client.get_task(i)).state is State.RUNNING for i in ids])


@pytest.mark.parametrize("response_lost", [False, True])
async def test_worker_batch_retries_outage_and_uncertain_commit(
    client, conn, monkeypatch, run_worker, response_lost
):
    original = client.store.complete
    attempted = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def flaky(c, batch):
        nonlocal calls
        calls += 1
        if calls == 1:
            if response_lost:
                await original(c, batch)
            attempted.set()
            await release.wait()
            raise client.store.TEMPORARY_ERRORS[0]("injected lost connection")
        return await original(c, batch)

    monkeypatch.setattr(client.store, "complete", flaky)
    ids = await batch_seed(client, conn, count=5)
    worker = Worker(client, [sleep_task])
    async with run_worker(worker):
        await asyncio.wait_for(attempted.wait(), 5)
        await asyncio.sleep(1.2)
        assert worker.attempts  # slots and attempt controllers remain owned until acknowledgment
        if not response_lost:
            for i in ids:
                row = await client.get_task(i)
                assert row.state is State.RUNNING  # renewed while waiting for the connection
        release.set()
        await wait_until(lambda: batch_all_done(conn, ids), timeout=10)
    assert calls >= 2
    assert [(await client.get_task(i)).attempt for i in ids] == [1] * len(ids)


@pytest.mark.postgres
async def test_a_result_the_database_refuses_fails_only_its_own_task(
    client, conn, monkeypatch, run_worker
):
    """Stands for any value the codec accepts and `jsonb` refuses: here a number out of range."""
    original = client.store.complete
    sizes = []

    async def poisoned(c, batch):
        sizes.append(len(batch))
        return await original(
            c,
            [
                replace(b, data="1" + "0" * 140_000)
                if b.id == ids[0] and b.kind == "succeed"
                else b
                for b in batch
            ],
        )

    monkeypatch.setattr(client.store, "complete", poisoned)
    ids = await batch_seed(client, conn, count=5)
    async with run_worker(Worker(client, [sleep_task])):
        for i in ids:
            await wait_until(lambda i=i: _finished(client, i), timeout=10)
    rows = [await client.get_task(i) for i in ids]
    assert max(sizes) > 1  # the refused value shared its batch
    assert [r.state for r in rows] == [State.FAILED] + [State.SUCCEEDED] * 4
    assert (rows[0].attempt, rows[0].reason) == (1, Reason.INVALID_RESULT)
    assert rows[0].error["type"] == "ResultSerializationError"


@pytest.mark.postgres
async def test_a_refused_result_inside_a_transaction_fails_only_its_own_task(client, conn):
    """The transaction goes on and commits the other outcomes together with its own writes."""
    ids = await batch_seed(client, conn, count=3)
    rows = await batch_claims(client, conn)
    data = ["1", "1" + "0" * 140_000, "1"]
    async with client.store.long() as tx:
        await client.store.enqueue(tx, NewTask("sleep", "{}"))
        applied = await client.store.complete(
            tx,
            [completion(r, "succeed", d) for r, d in zip(rows, data, strict=True)],
        )
    states = [State.SUCCEEDED, State.FAILED, State.SUCCEEDED]
    assert [(task.id, task.state) for task in applied] == list(zip(ids, states, strict=True))
    stored = {t.id: t.state for t in await client.list_tasks()}
    assert [stored.pop(i) for i in ids] == states
    assert list(stored.values()) == [State.QUEUED]


@pytest.mark.postgres
async def test_a_connection_lost_while_a_refused_batch_is_split_loses_no_outcome(client, conn, dsn):
    """The rows are written one by one, but together: a repeated batch reports all of them."""
    ids = await batch_seed(client, conn, count=3)
    rows = await batch_claims(client, conn)
    data = ["1" + "0" * 140_000, "1", "1"]  # the first is refused: the batch is split
    batch = [completion(r, "succeed", d) for r, d in zip(rows, data, strict=True)]
    # The second row waits for a lock of the holder. A lock of the row would not do: a completion
    # skips the rows that others hold.
    await conn.execute(
        "CREATE FUNCTION public.wait_for_holder() RETURNS trigger LANGUAGE plpgsql"
        " AS 'BEGIN PERFORM pg_advisory_xact_lock_shared(7); RETURN NEW; END'"
    )
    await conn.execute(
        sql.SQL(
            "CREATE TRIGGER wait_for_holder BEFORE UPDATE ON fronta.tasks FOR EACH ROW"
            " WHEN (OLD.id = {}) EXECUTE FUNCTION public.wait_for_holder()"
        ).format(ids[1])
    )
    try:
        async with (  # the holder ends first: else a failure waits for the end of `doomed`
            await psycopg.AsyncConnection.connect(dsn, autocommit=True) as doomed,
            await psycopg.AsyncConnection.connect(dsn) as holder,
        ):
            await holder.execute("SELECT pg_advisory_xact_lock(7)")
            write = asyncio.create_task(client.store.complete(doomed, batch))

            async def first_row_written():
                row = await (
                    await conn.execute(
                        "SELECT count(*) FROM fronta.tasks t WHERE id = %s AND NOT EXISTS (SELECT"
                        " FROM fronta.tasks s WHERE s.id = t.id FOR UPDATE SKIP LOCKED)",
                        (ids[0],),
                    )
                ).fetchone()
                return row[0] == 1

            await wait_until(first_row_written)
            await conn.execute("SELECT pg_terminate_backend(%s)", (doomed.info.backend_pid,))
            with pytest.raises(client.store.TEMPORARY_ERRORS):
                await write
        applied = await client.store.complete(conn, batch)
    finally:
        await conn.execute("DROP FUNCTION public.wait_for_holder() CASCADE")
    assert [(task.id, task.state) for task in applied] == [
        (ids[0], State.FAILED),
        (ids[1], State.SUCCEEDED),
        (ids[2], State.SUCCEEDED),
    ]


async def test_batched_retry_events_and_attempts(client, conn, run_worker):
    seen = Counter()

    @task("retry_batch", input=In)
    async def retry(ctx, inp):
        seen[ctx.task_id] += 1
        if ctx.attempt == 1:
            raise ValueError("retry")
        return inp.n

    await client.store.publish_types(conn, [retry.spec])
    ids = [
        await client.store.enqueue(conn, NewTask(retry.name, "{}", retries=1)) for _ in range(100)
    ]
    async with run_worker(Worker(client, [retry])):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=20)
    assert seen == dict.fromkeys(ids, 2)


async def test_batch_cap_never_reserves_more_than_free_worker_slots(client, conn, run_worker):
    active = peak = 0
    worker = None

    @task("slots", input=In)
    async def handler(ctx, inp):
        nonlocal active, peak
        del ctx, inp
        active += 1
        peak = max(peak, active)
        assert len(worker.attempts) <= 5
        try:
            await asyncio.sleep(0.01)
        finally:
            active -= 1

    await client.store.publish_types(conn, [handler.spec])
    ids = [await client.store.enqueue(conn, NewTask("slots", "{}")) for _ in range(100)]
    worker = Worker(client, [handler])
    async with run_worker(worker):
        await wait_until(lambda: batch_all_done(conn, ids), timeout=10)
    assert peak == 5
    assert not worker.attempts
    assert not [t for t in asyncio.all_tasks() if t.get_name() == "fronta-completions"]


async def test_sparse_completion_writes_immediately_and_coalesces_inflight_siblings():

    entered, release = asyncio.Event(), asyncio.Event()
    writes = []

    async def write(batch):
        writes.append([c.id for c in batch])
        if len(writes) == 1:
            entered.set()
            await release.wait()
        return {c.id: State.SUCCEEDED for c in batch}

    completions = _Completions(write)
    first = asyncio.create_task(
        completions.complete(Completion(1, uuid4(), "succeed", data="null"))
    )
    await asyncio.wait_for(entered.wait(), 0.5)
    siblings = [
        asyncio.create_task(completions.complete(Completion(i, uuid4(), "succeed", data="null")))
        for i in range(2, 10)
    ]
    await asyncio.sleep(0)
    assert not first.done()
    release.set()
    assert await asyncio.gather(first, *siblings) == [State.SUCCEEDED] * 9
    assert writes == [[1], list(range(2, 10))]
    await completions.close()


@pytest.mark.parametrize("jitter", [0.8, 1, 1.2])
async def test_the_pauses_between_the_looks_of_a_worker(settings, monkeypatch, jitter):
    worker = Worker(Client(settings=settings), [sleep_task])
    steps = [  # when the next task can start, and the pause
        *((None, pause * jitter) for pause in (0.05, 0.1, 0.2, 0.4, 1, 1)),
        # Exact, but at least 10 ms. Each time in vain doubles this, because others are faster.
        *((0, pause) for pause in (0.01, 0.02, 0.04, 0.08, 0.16, 0.2, 0.2)),
        (0.5, 0.5),  # a single time stays exact
        "task",
        (0, 0.01),
        (5, 0.05 * jitter),
        (5, 0.1 * jitter),
        "hint",
        (5, 0.05 * jitter),
    ]
    pauses, expected = [], [step[1] for step in steps if isinstance(step, tuple)]

    async def claim(_types, _count):
        if steps[0] == "task":
            del steps[0]
            return Claim([object()])
        return Claim([])

    async def next_wake(_types, _looked):
        return steps[0][0]

    async def wait(coro, timeout):
        coro.close()
        pauses.append(timeout)
        del steps[0]
        if steps[:1] == ["hint"]:
            del steps[0]
            return True
        if not steps:
            worker._stopping.set()
        raise TimeoutError

    monkeypatch.setattr(worker, "_claim_and_dispatch", claim)
    monkeypatch.setattr(worker, "_next_wake", next_wake)
    monkeypatch.setattr(worker_module.random, "uniform", lambda _lo, _hi: jitter)
    monkeypatch.setattr(worker_module.asyncio, "wait_for", wait)
    await worker._claim_loop()
    assert pauses == pytest.approx(expected)
