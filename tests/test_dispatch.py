"""Claims never start with a consumed lease: lease timestamps come from the moment the row is
written, lock waits are bounded, every claimed row is dispatched as soon as its own claim returns,
and a claim that reached the worker late renews or steps aside before anything runs."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import replace
from typing import Any
from uuid import uuid4

import psycopg
import pytest

from fronta import Backoff, Client, Settings, State, Worker, task
from fronta import worker as worker_module
from fronta.model import Completion, NewTask, Policy
from fronta.worker import _Completions
from tests.conftest import FAST, settle, wait_until
from tests.workers import In, limited_task, sleep_task

LOCK_TYPE_ROW = "SELECT 1 FROM fronta.task_types WHERE name = 'limited' FOR UPDATE"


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


async def test_a_claim_skips_a_locked_type_and_later_returns_a_full_lease(client, conn, dsn):
    await client.store.publish_types(conn, [limited_task.spec])
    await client.store.enqueue(conn, NewTask("limited", "{}", Policy()), notify=False)
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute(LOCK_TYPE_ROW)
        assert (
            await asyncio.wait_for(
                client.store.claim(conn, types=["limited"], worker="w", lease_s=2, count=16),
                0.5,
            )
            == []
        )
    rows = await client.store.claim(conn, types=["limited"], worker="w", lease_s=2, count=16)
    assert len(rows) == 1
    assert await _remaining_lease(conn, rows[0].id) > 1.5


async def test_a_heartbeat_delayed_by_a_row_lock_carries_a_full_lease(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.store.enqueue(conn, NewTask("sleep", "{}", Policy()), notify=False)
    row = (
        await client.store.claim(conn, types=["sleep"], worker="w", lease_s=2.0, count=1) or [None]
    )[0]
    assert row is not None
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        await holder.execute("SELECT 1 FROM fronta.tasks WHERE id = %s FOR UPDATE", (task_id,))
        beating = asyncio.create_task(client.store.renew(conn, [(task_id, row.token)], 2.0))
        await asyncio.sleep(1.5)
        assert not beating.done()
        await holder.rollback()
        assert await beating == {row.token: False}
    assert await _remaining_lease(conn, task_id) > 1.5


@pytest.mark.parametrize("operation", ["complete", "orphans"])
async def test_completion_locks_follow_renewal_id_order(client, conn, dsn, operation):
    await client.store.publish_types(conn, [sleep_task.spec])
    for _ in range(2):
        await client.store.enqueue(conn, NewTask("sleep", "{}", Policy()), notify=False)
    rows = sorted(
        await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=2),
        key=lambda row: row.id,
    )
    low, high = rows
    async with await psycopg.AsyncConnection.connect(dsn) as holder:
        # Renewal creates a new row version before the completion's snapshot. The completion
        # must follow that version after waiting; targeting the new ctid would silently miss it.
        assert await client.store.renew(holder, [(low.id, low.token)], 30) == {low.token: False}
        write = asyncio.create_task(
            client.store.complete(
                conn, [Completion(r.id, r.token, "succeed", "null") for r in rows[::-1]]
            )
            if operation == "complete"
            else client.store.release_orphans(conn, "w", [])
        )
        try:

            async def waiting():
                row = await (
                    await holder.execute(
                        "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = %s",
                        (conn.info.backend_pid,),
                    )
                ).fetchone()
                return row[0]

            await wait_until(waiting)
            # A reverse-order writer already owns high here and would deadlock against a
            # renewal that owns low. The ordered writer waits for low before touching high.
            await holder.execute(
                "SELECT 1 FROM fronta.tasks WHERE id = %s FOR UPDATE NOWAIT", (high.id,)
            )
        finally:
            await holder.commit()
            await asyncio.wait_for(write, 5)
    expected = State.SUCCEEDED if operation == "complete" else State.QUEUED
    for row in rows:
        assert (await client.get_task(row.id)).state is expected


async def test_a_worker_behind_a_long_type_lock_runs_the_task_once_with_a_fresh_lease(
    client, dsn, settings, run_worker
):
    """The lock outlives the lease (1 s): claims give up at half a lease and retry; the eventual
    claim runs the task exactly once while the worker's own reaper keeps running."""
    async with run_worker(Worker(client, [limited_task])):
        async with await psycopg.AsyncConnection.connect(dsn) as holder:
            await holder.execute(LOCK_TYPE_ROW)
            task_id = await client.enqueue(limited_task, In(n=1, sleep_s=0.3))
            await asyncio.sleep(2.5 * settings.lease_s)
            assert (await client.get_task(task_id)).state is State.QUEUED  # nothing started stale
            await holder.rollback()
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=15)
    row = await client.get_task(task_id)
    assert row.attempt == 1
    assert row.failures == 0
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
            return []
        return await original(*args, **kwargs)

    monkeypatch.setattr(tuned.store, "claim", claim)
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(n=2, sleep_s=0.3))
    async with run_worker(Worker(tuned, [sleep_task])):
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=10)
    row = await client.get_task(task_id)
    assert row.failures == 0  # never reaped: its attempt ran while the sibling was still stalled
    assert row.attempt == 1


async def test_a_claim_returned_after_its_lease_expired_does_not_run(
    client, dsn, run_worker, monkeypatch
):
    """The row reaches the worker after the reaper requeued it: the stale attempt renews first,
    learns the lease is gone and never runs the handler; the requeued row runs once."""
    runs: list[int] = []

    @task("late_dispatch", input=In, attempt_timeout=30, backoff=Backoff(0.1, 2.0, 0.2))
    async def late(ctx: Any, inp: In) -> int:
        runs.append(ctx.attempt)
        return inp.n

    tuned = Client(settings=Settings(dsn=dsn, **{**FAST, "pool_size": 2}))  # one claim at a time
    original = tuned.store.claim
    delayed = {"done": False}

    async def claim(*args, **kwargs):
        row = await original(*args, **kwargs)
        if row and not delayed["done"]:
            delayed["done"] = True
            await asyncio.sleep(3.0)  # the 1 s lease expires and the reaper acts meanwhile
        return row

    monkeypatch.setattr(tuned.store, "claim", claim)
    async with run_worker(Worker(tuned, [late])):
        task_id = await client.enqueue(late, In(n=5))
        await wait_until(lambda: _state(client, task_id, State.SUCCEEDED), timeout=20)
    row = await client.get_task(task_id)
    assert row.failures == 1  # the stale claim was reaped ...
    assert row.attempt == 2  # ... and the row claimed again
    assert runs == [2]  # only the fresh attempt ever ran the handler
    assert row.result == 5


# Folded batch regressions


async def batch_claims(client, conn, count=16, types=None):
    return await client.store.claim(
        conn, types=types or ["sleep"], worker="batch", lease_s=30, count=count
    )


async def batch_seed(client, conn, definition=sleep_task, count=16):
    await client.store.publish_types(conn, [definition.spec])
    return [
        await client.store.enqueue(
            conn, NewTask(definition.name, "{}", Policy(max_attempts=2)), notify=False
        )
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
    ids = await batch_seed(client, conn, count=10)
    rows = await batch_claims(client, conn)
    for i in (3, 5, 6):
        await client.store.request_cancel(conn, ids[i])
    await settle(client, conn, rows[9], "succeed", '"already"')
    kinds = [
        "succeed",
        "fail",
        "fail_final",
        "cancel",
        "release",
        "release",
        "fail",
        "cancel",
        "succeed",
        "succeed",
    ]
    outcomes = [
        Completion(r.id, r.token if i != 8 else uuid4(), kinds[i], '{"value":1}')
        for i, r in enumerate(rows)
    ]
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
    assert [r.failures for r in fresh] == [0, 1, 1, 0, 0, 0, 1, 0, 0, 0]
    assert fresh[0].result == {"value": 1}
    assert fresh[9].result == "already"
    assert fresh[7].state is fresh[8].state is State.RUNNING


async def test_batch_obeys_caller_rollback(client, conn, dsn):
    ids = await batch_seed(client, conn, count=4)
    rows = await batch_claims(client, conn)
    async with await psycopg.AsyncConnection.connect(dsn) as caller, caller.transaction():
        assert (
            len(
                await client.store.complete(
                    caller, [Completion(r.id, r.token, "succeed", "1") for r in rows]
                )
            )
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
            raise psycopg.OperationalError("injected lost connection")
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
                assert row.state is State.RUNNING
                assert row.failures == 0  # renewed while waiting for the completion connection
        release.set()
        await wait_until(lambda: batch_all_done(conn, ids), timeout=10)
    assert calls >= 2
    assert [(await client.get_task(i)).attempt for i in ids] == [1] * len(ids)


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
    assert [r.failures for r in rows] == [1, 0, 0, 0, 0]
    assert rows[0].error["type"] == "ResultSerializationError"


async def test_a_refused_result_inside_a_transaction_fails_only_its_own_task(client, conn):
    """The transaction goes on and commits the other outcomes together with its own writes."""
    ids = await batch_seed(client, conn, count=3)
    rows = await batch_claims(client, conn)
    data = ["1", "1" + "0" * 140_000, "1"]
    async with client.store.long() as tx:
        await client.store.enqueue(tx, NewTask("sleep", "{}", sleep_task.policy), notify=False)
        applied = await client.store.complete(
            tx,
            [Completion(r.id, r.token, "succeed", d) for r, d in zip(rows, data, strict=True)],
        )
    states = [State.SUCCEEDED, State.FAILED, State.SUCCEEDED]
    assert [(task.id, task.state) for task in applied] == list(zip(ids, states, strict=True))
    stored = {t.id: t.state for t in await client.list_tasks()}
    assert [stored.pop(i) for i in ids] == states
    assert list(stored.values()) == [State.QUEUED]


async def test_a_connection_lost_while_a_refused_batch_is_split_loses_no_outcome(client, conn, dsn):
    """The rows are written one by one, but together: a repeated batch reports all of them."""
    ids = await batch_seed(client, conn, count=3)
    rows = await batch_claims(client, conn)
    data = ["1" + "0" * 140_000, "1", "1"]  # the first is refused: the batch is split
    batch = [Completion(r.id, r.token, "succeed", d) for r, d in zip(rows, data, strict=True)]
    async with (
        await psycopg.AsyncConnection.connect(dsn) as holder,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as doomed,
    ):
        await holder.execute("SELECT 1 FROM fronta.tasks WHERE id = %s FOR UPDATE", (ids[1],))
        write = asyncio.create_task(client.store.complete(doomed, batch))

        async def first_row_written():
            row = await (
                await conn.execute(
                    "SELECT count(*) FROM fronta.tasks t WHERE id = %s AND NOT EXISTS (SELECT FROM"
                    " fronta.tasks s WHERE s.id = t.id FOR UPDATE SKIP LOCKED)",
                    (ids[0],),
                )
            ).fetchone()
            return row[0] == 1

        await wait_until(first_row_written)
        await conn.execute("SELECT pg_terminate_backend(%s)", (doomed.info.backend_pid,))
        with pytest.raises(client.store.TEMPORARY_ERRORS):
            await write
    applied = await client.store.complete(conn, batch)
    assert [(task.id, task.state) for task in applied] == [
        (ids[0], State.FAILED),
        (ids[1], State.SUCCEEDED),
        (ids[2], State.SUCCEEDED),
    ]


async def test_batched_retry_events_and_attempts(client, conn, run_worker):
    seen = Counter()

    @task("retry_batch", input=In, max_attempts=2, backoff=Backoff(0, 2, 0))
    async def retry(ctx, inp):
        seen[ctx.task_id] += 1
        if ctx.attempt == 1:
            raise ValueError("retry")
        return inp.n

    await client.store.publish_types(conn, [retry.spec])
    ids = [
        await client.store.enqueue(conn, NewTask(retry.name, "{}", retry.policy), notify=False)
        for _ in range(100)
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
    ids = [
        await client.store.enqueue(conn, NewTask("slots", "{}", handler.policy), notify=False)
        for _ in range(100)
    ]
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
    first = asyncio.create_task(completions.complete(Completion(1, uuid4(), "succeed", "null")))
    await asyncio.wait_for(entered.wait(), 0.5)
    siblings = [
        asyncio.create_task(completions.complete(Completion(i, uuid4(), "succeed", "null")))
        for i in range(2, 10)
    ]
    await asyncio.sleep(0)
    assert not first.done()
    release.set()
    assert await asyncio.gather(first, *siblings) == [State.SUCCEEDED] * 9
    assert writes == [[1], list(range(2, 10))]
    await completions.close()


@pytest.mark.parametrize("jitter", [0.8, 1, 1.2])
async def test_poll_backoff_resets_on_dispatch_and_wake(settings, monkeypatch, jitter):

    worker = Worker(
        Client(settings=settings.model_copy(update={"poll_interval_s": 0.2})), [sleep_task]
    )
    waits = []
    claims = 0

    async def claim(_types, _count):
        nonlocal claims
        claims += 1
        return claims == 4

    async def wait(coro, timeout):
        coro.close()
        waits.append(timeout)
        if len(waits) == 6:
            return True  # a hint resets the backoff
        if len(waits) == 9:
            worker._stopping.set()
        raise TimeoutError

    monkeypatch.setattr(worker, "_claim_batch_and_dispatch", claim)
    monkeypatch.setattr(worker_module.random, "uniform", lambda _lo, _hi: jitter)
    monkeypatch.setattr(worker_module.asyncio, "wait_for", wait)
    await worker._claim_loop()
    assert waits == [min(0.2, t * jitter) for t in [0.05, 0.1, 0.2, 0.05, 0.1, 0.2, 0.05, 0.1, 0.2]]
