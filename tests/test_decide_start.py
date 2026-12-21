"""`decide_start`: a workflow holds back, stops or permits each start of its tasks."""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import UTC, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from fronta import (
    Client,
    ConfigurationError,
    Context,
    Reason,
    RunAt,
    State,
    Stop,
    Waiting,
    Worker,
    task,
)
from tests.conftest import CLAIM_TOKEN, completion, running, wait_until
from tests.test_operators import run_cli


class Job(BaseModel):
    n: int = 0
    fail: int = 0  # how many first attempts fail


STARTED: list[tuple[int, int]] = []


@pytest.fixture(autouse=True)
def _clear() -> None:
    STARTED.clear()


@task("job", input=Job)
async def job_task(ctx: Context[Any], job: Job) -> int:
    STARTED.append((job.n, ctx.attempt))
    if ctx.attempt <= job.fail:
        raise RuntimeError("try again")
    return job.n


@task("limited", input=Job, limit="service", tags=["external"])
async def limited_task(ctx: Context[Any], job: Job) -> None:
    STARTED.append((job.n, ctx.attempt))


class Gate:
    """Gives the prepared answers for a task, one after the other, and then permits it."""

    def __init__(self, answers: dict[int, list[Any]] | None = None) -> None:
        self.answers = answers or {}
        self.asked: list[tuple[int, int]] = []
        self.events: list[tuple[int, str, str | None, int, str | None]] = []

    async def on_events(self, _run, events) -> None:
        self.events += [
            (e.input["n"], e.state, e.reason, e.attempt, (e.error or {}).get("message"))
            for e in events
        ]

    async def decide_start(self, run, task) -> Any:
        n = task.input["n"]
        self.asked.append((n, task.attempt))
        run.state["asked"] = run.state.get("asked", 0) + 1
        answers = self.answers.get(n)
        answer = answers.pop(0) if answers else None
        if callable(answer):
            return await answer(run)
        return answer


def later(seconds: float) -> RunAt:
    return RunAt(datetime.now(UTC) + timedelta(seconds=seconds))


async def add(client: Client, workflow: Any, run: str, *jobs: Job, **options: Any) -> list[int]:
    async with client.run(workflow, run) as r:
        return [await r.enqueue(job_task, job, **options) for job in jobs]


def ended(client: Client, ids: list[int]) -> Any:
    async def check() -> bool:
        rows = [await client.get_task(i) for i in ids]
        return all(r.state not in ("queued", "running") for r in rows)

    return wait_until(check, timeout=20)


async def asked_in_state(client: Client) -> int:
    (run,) = await client.list_runs()
    return run.state.get("asked", 0)


async def test_the_three_answers(client, run_worker):
    gate = Gate({1: [later(0.4), later(0.8)], 2: [Stop("not needed")]})
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        begin = asyncio.get_running_loop().time()
        ids = await add(client, gate, "a", Job(n=0), Job(n=1), Job(n=2))
        await ended(client, ids)

        async def told() -> bool:
            return len(gate.events) == 3

        await wait_until(told)
    assert asyncio.get_running_loop().time() - begin > 0.6
    assert sorted(STARTED) == [(0, 1), (1, 1)]  # waiting used no attempt
    assert sorted(gate.events) == [
        (0, "succeeded", None, 1, None),
        (1, "succeeded", None, 1, None),
        (2, "cancelled", "stopped", 0, "not needed"),
    ]
    assert sorted(gate.asked) == [(0, 0), (1, 0), (1, 0), (1, 0), (2, 0)]
    assert await asked_in_state(client) == 5
    stopped = await client.get_task(ids[2])
    assert (stopped.state, stopped.reason, stopped.started_at) == (
        State.CANCELLED,
        Reason.STOPPED,
        None,
    )


async def test_a_stop_after_a_long_decision_has_its_own_time(client, run_worker):
    ends = []

    async def stop(run) -> Stop:
        await run.conn.execute("SELECT 1")
        await asyncio.sleep(0.5)
        ends.append(datetime.now(UTC))
        return Stop("no")

    gate = Gate({1: [stop]})
    (task_id,) = await add(client, gate, "a", Job(n=1))
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        await ended(client, [task_id])
    assert (await client.get_task(task_id)).finished_at >= ends[0]


async def test_run_at_permits_the_start_after_its_time(client, run_worker):
    """The end of a maintenance window, which the class returns also after the window."""
    end = later(0.5)
    gate = Gate({1: [end] * 100})
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        (one,) = await add(client, gate, "a", Job(n=1))
        await ended(client, [one])
    assert (await client.get_task(one)).started_at >= end.time
    assert len(gate.asked) <= 3


@pytest.mark.parametrize("ahead_s", [5.0, -2.0])
async def test_run_at_with_a_wrong_clock(client, run_worker, monkeypatch, ahead_s):
    class Wrong(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(seconds=ahead_s)

    monkeypatch.setattr("fronta.delivery.datetime", Wrong)
    end = later(0.5)
    gate = Gate({1: [end] * 100})
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        (one,) = await add(client, gate, "a", Job(n=1))
        await ended(client, [one])
    started = (await client.get_task(one)).started_at
    # A clock that is behind starts the task late, and asks once each second until then.
    assert started >= end.time + timedelta(seconds=max(0, -ahead_s))
    assert len(gate.asked) <= 6


async def test_each_start_is_asked_also_after_a_retry(client, run_worker):
    """A retry of the engine, and one of the workflow after a Stop."""
    gate = Gate({2: [Stop("not now")]})
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        (one, two) = await add(client, gate, "a", Job(n=1, fail=1), Job(n=2), retries=1)
        await ended(client, [one, two])
        async with client.run(gate, "a") as run:
            assert await run.retry(two)
        await ended(client, [two])
    assert sorted(gate.asked) == [(1, 0), (1, 1), (2, 0), (2, 0)]
    assert sorted(STARTED) == [(1, 1), (1, 2), (2, 1)]


async def test_the_decisions_of_a_run_see_each_other(client, run_worker):
    """So it can count them, and its changes of the run commit with the answers."""

    class Budget:
        async def on_events(self, run, events) -> None: ...

        async def decide_start(self, run, task) -> Stop | None:
            run.state.setdefault("seen", []).append(task.id)
            if run.state["budget"] == 0:
                if "note" not in run.state:
                    run.state["note"] = await run.enqueue(limited_task, Job(n=99), limit_key="x")
                return Stop("the budget is used up")
            run.state["budget"] -= 1
            return None

    await client.pause(task="job")
    async with client.run(Budget(), "a") as run:
        run.state["budget"] = 3
        ids = [await run.enqueue(job_task, Job(n=n)) for n in range(5)]
    async with run_worker(Worker(client, [job_task], workflows=[Budget()])):
        await client.resume(task="job")
        await ended(client, ids)
    (row,) = await client.list_runs()
    assert row.state["seen"] == ids
    assert row.state["budget"] == 0
    assert sorted(STARTED) == [(0, 1), (1, 1), (2, 1)]
    assert (await client.get_task(row.state["note"])).state == "queued"


async def test_tasks_that_come_during_a_decision_share_the_next_one(client, run_worker):
    """Else a run with many short tasks pays a transaction for each, and they wait in line."""

    class Slow(Gate):
        def __init__(self) -> None:
            super().__init__()
            self.runs: list[Any] = []

        async def decide_start(self, run, task) -> None:
            if run not in self.runs:
                self.runs.append(run)
            if task.input["n"] == 0:
                await asyncio.sleep(1.5)

    gate = Slow()
    async with client.run(gate, "a") as run:
        soon = [datetime.now(UTC) + timedelta(seconds=n / 10) for n in range(5)]
        ids = [await run.enqueue(job_task, Job(n=n), run_at=at) for n, at in enumerate(soon)]
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        await ended(client, ids)
    assert len(gate.runs) <= 3  # 2, or 3 if one was claimed late


async def _raise(_run) -> None:
    raise ValueError("a bug")


async def _hang(_run) -> None:
    await asyncio.sleep(60)


async def _large(run) -> None:
    run.state["x"] = "y" * 70_000


async def _soon(_run) -> RunAt:
    return later(0.1)


async def _naive(_run) -> RunAt:
    return RunAt(datetime.now())  # noqa: DTZ005  # the mistake


async def _too_far(_run) -> RunAt:
    """The year 10000 in UTC, which no list could read again."""
    return RunAt(datetime(9999, 12, 31, 23, tzinfo=timezone(timedelta(hours=-5))))


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (_raise, "ValueError"),
        (_hang, "TimeoutError"),
        (_large, "StateTooLarge"),
        (_naive, "InvalidInput"),
        (_too_far, "InvalidInput"),
        ("yes", "TypeError"),
    ],
)
async def test_an_error_holds_back_only_its_task(client, run_worker, answer, error, caplog):
    gate = Gate({2: [answer] * 9})
    c = Client(settings=client.settings.model_copy(update={"workflow_timeout_s": 0.5}))
    await client.pause(task="job")
    ids = await add(client, gate, "a", *(Job(n=n) for n in range(5)))
    async with run_worker(Worker(c, [job_task], workflows=[gate])):
        await client.resume(task="job")
        await ended(client, [i for n, i in enumerate(ids) if n != 2])

        async def recorded() -> bool:
            return (await client.get_task(ids[2])).error is not None

        await wait_until(recorded)
    bad = await client.get_task(ids[2])
    assert (bad.state, bad.attempt, bad.waiting) == ("queued", 0, "scheduled")
    assert 5 < (bad.run_at - datetime.now(UTC)).total_seconds() <= 10
    assert bad.error["type"] == error
    assert sorted(n for n, _ in STARTED) == [0, 1, 3, 4]
    assert await asked_in_state(client) == 4  # what the failed calls did is undone
    assert f"decide_start of Gate failed for task {ids[2]}" in caplog.text


# ------------------------------------------------------------------ cancel, shutdown, lost workers


async def test_cancel_run_inside_decide_start(client, run_worker):
    async def cancel(run) -> None:
        await run.cancel()

    gate = Gate({1: [cancel]})
    await client.pause(task="job")
    ids = await add(client, gate, "a", Job(n=1), Job(n=2), Job(n=3))
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        await client.resume(task="job")
        await ended(client, ids)
    assert {(await client.get_task(i)).reason for i in ids} == {Reason.CANCELLED}
    assert STARTED == []


async def test_decide_start_can_cancel_tasks(client, run_worker):
    """The one that it decides about, and another one that waits for the same answer: this one is
    not asked."""

    async def cancel(run) -> None:
        for task_id in run.state["both"]:
            assert await run.cancel_task(task_id)

    gate = Gate({1: [cancel]})
    await client.pause(task="job")
    async with client.run(gate, "a") as run:
        ids = [await run.enqueue(job_task, Job(n=1)), await run.enqueue(job_task, Job(n=2))]
        run.state["both"] = ids
        await run.enqueue(job_task, Job(n=3))
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        await client.resume(task="job")

        async def heard() -> bool:
            return len(gate.events) == 3

        await wait_until(heard)
    assert sorted(e[:4] for e in gate.events) == [
        (1, "cancelled", "cancelled", 0),
        (2, "cancelled", "cancelled", 0),
        (3, "succeeded", None, 1),
    ]
    assert gate.asked == [(1, 0), (3, 0)]


async def test_a_task_that_an_answer_before_has_cancelled_is_not_asked_later(client, run_worker):
    """Its question waits for the next transaction of the run, after the cancel has committed."""
    entered, claimed = asyncio.Event(), asyncio.Event()
    ids: list[int] = []

    async def cancel_the_other(run) -> None:
        entered.set()
        await asyncio.wait_for(claimed.wait(), 5)
        assert await run.cancel_task(ids[1])

    gate = Gate({1: [cancel_the_other]})
    await client.set_limit("service", running=5)
    await client.pause(task="limited")
    async with client.run(gate, "a") as run:
        ids += [await run.enqueue(job_task, Job(n=1)), await run.enqueue(limited_task, Job(n=2))]
    async with run_worker(Worker(client, [job_task, limited_task], workflows=[gate])):
        await asyncio.wait_for(entered.wait(), 5)
        await client.resume(task="limited")

        async def is_claimed() -> bool:
            return (await client.get_task(ids[1])).state == "running"

        await wait_until(is_claimed)
        claimed.set()
        await ended(client, ids)
    assert gate.asked == [(1, 0)]
    row = await client.get_task(ids[1])
    assert (row.state, row.attempt) == ("cancelled", 0)


@pytest.mark.postgres  # on SQLite the code cannot write beside its own transaction
async def test_a_question_whose_task_has_left_is_no_error(client, conn, run_worker, caplog):
    """The lease of one task ends while the code decides: nothing of the call is stored, the
    other task is asked again at once, and the first one comes back with its next claim."""
    ids: list[int] = []

    async def lose_the_lease(run) -> None:
        await conn.execute(
            "UPDATE fronta.tasks SET lease_until = now() - interval '1 s' WHERE id = %s", (ids[0],)
        )
        assert [task.id for task in await client.store.reap(conn)] == [ids[0]]
        run.state["lost"] = True

    gate = Gate({1: [lose_the_lease]})
    await client.pause(task="job")
    ids += await add(client, gate, "a", Job(n=1), Job(n=2))
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        await client.resume(task="job")
        begin = time.monotonic()
        await ended(client, ids)
    assert time.monotonic() - begin < 5  # an error of the code would hold them back for 10 s
    assert sorted(STARTED) == [(1, 1), (2, 1)]
    assert gate.asked[:3] == [(1, 0), (2, 0), (2, 0)]
    assert "lost" not in (await client.list_runs())[0].state
    assert "decide_start of Gate failed" not in caplog.text


async def test_cancel_and_shutdown_while_it_decides(client, run_worker):
    begun = asyncio.Event()

    async def slowly(_run) -> None:
        begun.set()
        await asyncio.sleep(0.4)

    gate = Gate({1: [slowly], 2: [slowly]})
    worker = Worker(client, [job_task], workflows=[gate])
    async with run_worker(worker):
        (one,) = await add(client, gate, "a", Job(n=1))
        await asyncio.wait_for(begun.wait(), 10)
        assert await client.cancel(one) is State.RUNNING
        await ended(client, [one])
        begun.clear()
        (two,) = await add(client, gate, "b", Job(n=2))
        await asyncio.wait_for(begun.wait(), 10)
        worker.request_shutdown()
    assert (await client.get_task(one)).reason is Reason.CANCELLED
    back = await client.get_task(two)
    assert (back.state, back.attempt, back.started_at) == (State.QUEUED, 0, None)
    assert STARTED == []


class Slow(Gate):
    """The first question lasts until `go`."""

    def __init__(self) -> None:
        super().__init__({0: [self._wait]})
        self.begun, self.go = asyncio.Event(), asyncio.Event()

    async def _wait(self, _run) -> None:
        self.begun.set()
        await self.go.wait()


@pytest.mark.parametrize("what", [{"task": "limited"}, {"tag": "external"}])
async def test_a_pause_while_it_decides_comes_before_the_start(client, run_worker, what):
    """The task started after `pause` had returned."""
    await client.set_limit(
        "service", rate=2, per=timedelta(hours=1), burst=2, running=1, running_per_key=1
    )
    gate = Slow()
    async with run_worker(Worker(client, [limited_task], workflows=[gate])):
        async with client.run(gate, "a") as run:
            first = await run.enqueue(limited_task, Job(n=0), limit_key="k")
            second = await run.enqueue(limited_task, Job(n=1), limit_key="k")
        await asyncio.wait_for(gate.begun.wait(), 10)
        before = await client.get_task(first)
        await asyncio.wait_for(client.pause(**what), 5)
        gate.go.set()

        async def returned() -> bool:
            return (await client.get_task(first)).state is State.QUEUED

        await wait_until(returned)
        await asyncio.sleep(0.3)
        back = await client.get_task(first)
        assert (back.waiting, back.attempt, back.started_at) == (Waiting.PAUSED, 0, None)
        assert back.run_at == before.run_at
        assert (STARTED, len(gate.asked)) == ([], 1)  # and nobody claims it again and again
        resumed = time.monotonic()
        await client.resume(**what)
        await ended(client, [first])
        assert time.monotonic() - resumed < 1  # its place and its slots were free
    assert STARTED == [(0, 1)]
    assert gate.asked == [(0, 0), (0, 0)]
    assert (await client.get_task(second)).waiting is Waiting.RATE_LIMIT  # two claims, two tokens


async def test_a_cancel_after_a_pause_while_it_decides(client, run_worker):
    gate = Slow()
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        (one,) = await add(client, gate, "a", Job(n=0))
        await asyncio.wait_for(gate.begun.wait(), 10)
        await client.pause(task="job")
        assert await client.cancel(one) is State.RUNNING
        gate.go.set()
        await ended(client, [one])
    row = await client.get_task(one)
    assert (row.state, row.reason, row.attempt) == (State.CANCELLED, Reason.CANCELLED, 0)
    assert STARTED == []


async def test_until_idle_names_the_pause_of_a_task_that_was_decided(client):
    gate = Slow()
    await add(client, gate, "a", Job(n=0))
    working = asyncio.create_task(Worker(client, [job_task], workflows=[gate]).run(until_idle=True))
    await asyncio.wait_for(gate.begun.wait(), 10)
    await client.pause(task="job")
    gate.go.set()
    with pytest.raises(ConfigurationError, match=r"1 of 'job': the type is paused"):
        await asyncio.wait_for(working, 10)


@pytest.mark.postgres
async def test_a_decided_start_and_a_pause_wait_for_each_other(client, conn, dsn):
    store = client.store
    await store.publish_types(conn, [job_task.spec])
    ids = await add(client, Gate(), "a", Job(n=0), Job(n=1))
    claim = await store.claim(conn, ["job"], "w", 30, 2, workflows=["Gate"], token=CLAIM_TOKEN)
    first, second = [(row.id, CLAIM_TOKEN) for row in claim.tasks]
    assert [first[0], second[0]] == ids
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        assert await store.mark_started(other, [first], 30) == {first[0]}
        pausing = asyncio.create_task(client.pause(task="job"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(pausing), 0.1)
        await other.commit()
        await asyncio.wait_for(pausing, 5)
        await client.resume(task="job")

        await store.set_paused(other, "task", "job", paused=True)
        starting = asyncio.create_task(store.mark_started(conn, [second], 30))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(starting), 0.1)
        await other.commit()
        assert await asyncio.wait_for(starting, 5) == set()


@pytest.mark.postgres
async def test_a_transaction_that_cancels_the_task_holds_back_no_start(client, conn):
    """The cancel comes at the commit, as a request to the task that has started meanwhile."""
    store, gate = client.store, Gate()
    await store.publish_types(conn, [job_task.spec])
    (one,) = await add(client, gate, "a", Job(n=0))
    await store.claim(conn, ["job"], "w", 30, 1, workflows=["Gate"], token=CLAIM_TOKEN)
    async with client.transaction() as tx:
        async with tx.run(gate, "a") as run:
            assert await run.cancel_task(one)
        async with store.short() as starter:
            assert await asyncio.wait_for(store.mark_started(starter, [(one, CLAIM_TOKEN)], 30), 2)
    row = await client.get_task(one)
    assert (row.state, row.started_at is not None, row.cancel_requested_at is not None) == (
        State.RUNNING,
        True,
        True,
    )


@pytest.mark.postgres
async def test_a_start_that_comes_too_late_locks_no_task(client, conn):
    """Its tasks belong to others. With a transaction that cancels them, it made a deadlock."""
    store, gate = client.store, Gate()
    await store.publish_types(conn, [job_task.spec])
    one, two = await add(client, gate, "a", Job(n=1), Job(n=2))
    await store.claim(conn, ["job"], "w", 30, 2, workflows=["Gate"], token=CLAIM_TOKEN)
    await conn.execute("UPDATE fronta.tasks SET lease_until = now() - interval '1 s'")
    assert len(await store.reap(conn)) == 2
    leases = [(one, CLAIM_TOKEN), (two, CLAIM_TOKEN)]
    async with client.run(gate, "a") as run:
        await run.cancel_task(two)
        assert await asyncio.wait_for(store.mark_started(conn, leases, 30), 2) == set()
        await run.cancel_task(one)
    assert [(await client.get_task(i)).state for i in (one, two)] == [State.CANCELLED] * 2


@pytest.mark.postgres
@pytest.mark.parametrize("step", ["start", "end"])
async def test_a_worker_waits_for_no_task_that_a_transaction_cancels(client, conn, step):
    """The transaction cancels the second task, a worker starts or ends both, then the transaction
    cancels the first one. The commit cancels what is still open then."""
    store, gate = client.store, Gate()
    await store.publish_types(conn, [job_task.spec])
    one, two = await add(client, gate, "a", Job(n=1), Job(n=2))
    claim = await store.claim(conn, ["job"], "w", 30, 2, workflows=["Gate"], token=CLAIM_TOKEN)
    leases = [(one, CLAIM_TOKEN), (two, CLAIM_TOKEN)]
    if step == "end":
        assert await store.mark_started(conn, leases, 30) == {one, two}

    async def work() -> set[int]:
        async with store.short() as tx:
            if step == "start":
                return await store.mark_started(tx, leases, 30)
            ended = await store.complete(tx, [completion(row, "succeed") for row in claim.tasks])
            return {task.id for task in ended}

    async with client.transaction() as tx:
        async with tx.run(gate, "a") as run:
            assert await run.cancel_task(two)
        assert await asyncio.wait_for(work(), 2) == {one, two}
        async with tx.run(gate, "a") as run:
            assert await run.cancel_task(one) == (step == "start")
    cur = await conn.execute(
        "SELECT cancel_requested_at IS NOT NULL FROM fronta.tasks WHERE id = ANY(%s) ORDER BY id",
        ([one, two],),
    )
    assert await cur.fetchall() == [(step == "start",)] * 2


async def test_a_shutdown_does_not_wait_for_a_decision(client, run_worker):
    begun = asyncio.Event()

    async def for_long(run) -> None:
        run.state["answered"] = True
        begun.set()
        await asyncio.sleep(25)

    gate = Gate({1: [for_long]})
    worker = Worker(client, [job_task], workflows=[gate])
    async with run_worker(worker):
        (one,) = await add(client, gate, "a", Job(n=1))
        await asyncio.wait_for(begun.wait(), 10)
        before = time.monotonic()
        worker.request_shutdown()
    assert time.monotonic() - before < 10
    back = await client.get_task(one)
    assert (back.state, back.attempt, back.started_at) == (State.QUEUED, 0, None)
    assert (await client.list_runs())[0].state == {}


async def test_a_claim_without_an_answer_uses_no_attempt(client, conn):
    """A worker that dies inside `decide_start`, also in the last attempt of a task."""
    store = client.store
    await store.publish_types(conn, [job_task.spec])
    (task_id,) = await add(client, Gate(), "a", Job())

    async def claim(workflow: str = "Gate", token=CLAIM_TOKEN) -> Any:
        return (
            await store.claim(
                conn,
                types=["job"],
                worker="w",
                lease_s=30,
                count=1,
                workflows=[workflow],
                token=token,
            )
        ).tasks

    assert await claim("Other") == []
    (row,) = await claim()
    assert (row.state, row.attempt, row.started_at) == (State.RUNNING, 0, None)
    lease = (row.id, CLAIM_TOKEN)
    assert await store.renew(conn, [lease], 30) == {lease: False}
    await conn.execute("UPDATE fronta.tasks SET lease_until = now() - interval '1 s'")
    (reaped,) = await store.reap(conn)
    assert (reaped.id, reaped.state) == (task_id, State.QUEUED)
    assert await store.mark_started(conn, [lease], 30) == set()  # the old worker comes too late
    (row,) = await claim(token=(new := uuid4()))
    lease = (row.id, new)
    assert await store.mark_started(conn, [lease], 30) == {task_id}
    assert await store.mark_started(conn, [lease], 30) == set()
    started = await client.get_task(task_id)
    assert started.attempt == 1
    assert started.started_at is not None
    await conn.execute("UPDATE fronta.tasks SET lease_until = now() - interval '1 s'")
    (reaped,) = await store.reap(conn)  # from now on, perhaps the handler ran
    assert reaped.state is State.FAILED


async def test_a_lost_answer_of_the_commit_costs_no_task(client, run_worker, monkeypatch):
    """The start is committed, but the worker does not know it: it gives the task back."""
    gate, store = Gate(), client.store
    inner, cut = store.mark_started, []

    async def mark_started(tx, leases, lease_s):
        started = await inner(tx, leases, lease_s)
        if not cut:
            cut.append(1)
            await tx.execute("COMMIT")
            if client.settings.dsn.startswith("sqlite"):
                raise store.TEMPORARY_ERRORS[0]
            tx.pgconn.finish()
        return started

    monkeypatch.setattr(store, "mark_started", mark_started)
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        ids = await add(client, gate, "a", Job(n=1), Job(n=2))
        await ended(client, ids)
    assert cut
    assert sorted(STARTED) == [(1, 1), (2, 1)]
    assert [(await client.get_task(i)).state for i in ids] == ["succeeded"] * 2


# ------------------------------------------------------------------ classes and gates


async def test_a_missing_class_holds_up_only_its_tasks(client, run_worker, caplog, monkeypatch):
    monkeypatch.setattr("fronta.worker._WARN_INTERVAL_S", 1.0)
    ids = await add(client, Gate(), "a", Job(n=1), Job(n=2))
    plain = await client.enqueue(job_task, Job(n=3), priority=-1)

    async def warned() -> bool:
        return "2 task(s) of workflow 'Gate' wait" in caplog.text

    async with run_worker(Worker(client, [job_task])):
        await ended(client, [plain])
        await wait_until(warned)
    assert STARTED == [(3, 1)]
    row = await client.get_task(ids[0])
    assert (row.state, row.waiting) == ("queued", "workflow")
    _, text = await run_cli(client.settings.dsn, "stats")
    assert re.search(r"^Gate +0 +- +0 +2 ", text, re.MULTILINE), text
    (backlog,) = (await client.stats()).workflows
    assert (backlog.workflow, backlog.queued_due, backlog.events) == ("Gate", 2, 0)
    assert backlog.oldest_due_age_s > 1

    class Simplified:
        """A later deployment removed the method: the tasks start without a question."""

        name = "Gate"

        async def on_events(self, run, events) -> None: ...

    async with run_worker(Worker(client, [job_task], workflows=[Simplified()])):
        await ended(client, ids)
    assert sorted(STARTED) == [(1, 1), (2, 1), (3, 1)]


@pytest.mark.postgres  # tests/test_sqlite.py has the same for SQLite
async def test_tasks_of_a_missing_class_cost_a_claim_nothing(client, conn):
    await client.store.publish_types(conn, [job_task.spec])
    await client.enqueue(job_task, Job(n=1))
    await conn.execute(
        "INSERT INTO fronta.tasks (type, state, input, max_attempts, priority, run_id, workflow,"
        " gate) SELECT 'job', 'queued', '{}', 1, 5, 1, 'Gone', 'Gone'"
        " FROM generate_series(1, 20000)"
    )
    await conn.execute("ANALYZE fronta.tasks")
    call = "SELECT * FROM fronta.claim('{job}', '{Other}', 'w', 30, 1, 5, gen_random_uuid())"
    for _ in range(3):  # the first calls of a connection also read the catalog
        async with conn.transaction(force_rollback=True):
            cur = await conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + call)
            plan = (await cur.fetchone())[0][0]["Plan"]
    assert plan["Actual Rows"] == 1
    assert plan["Shared Hit Blocks"] + plan["Shared Read Blocks"] < 150


async def test_parked_tasks_of_a_missing_class_do_not_hold_up_their_key(client, run_worker):
    """The tasks of one key wait in one group for each type and gate."""

    class Gone(Gate): ...

    await client.set_limit("service", running_per_key=1)
    gate = Gate()
    async with run_worker(Worker(client, [limited_task], workflows=[gate])):
        await client.pause(task="limited")
        ids = []
        async with client.run(Gone(), "a") as run:
            lost = [await run.enqueue(limited_task, Job(n=n), limit_key="k") for n in range(3)]
        async with client.run(gate, "a") as run:
            ids += [await run.enqueue(limited_task, Job(n=n), limit_key="k") for n in range(10, 15)]
        ids += [await client.enqueue(limited_task, Job(n=n), limit_key="k") for n in range(20, 25)]
        await client.resume(task="limited")
        await ended(client, ids)
    assert len(STARTED) == 10
    assert {(await client.get_task(i)).state for i in lost} == {State.QUEUED}


async def test_a_held_back_task_uses_its_start_of_the_rate_and_no_attempt(client, run_worker):
    await client.set_limit("service", rate=3, per=timedelta(hours=1), burst=3)
    gate = Gate({0: [_soon], 1: [Stop("no")]})
    async with client.run(gate, "a") as run:
        ids = [await run.enqueue(limited_task, Job(n=n), priority=-n) for n in range(4)]
    async with run_worker(Worker(client, [limited_task], workflows=[gate])):
        await wait_until(lambda: asyncio.sleep(0, len(gate.asked) == 3))
        await asyncio.sleep(0.5)
    assert (STARTED, gate.asked) == ([(2, 1)], [(0, 0), (1, 0), (2, 0)])
    left = [await client.get_task(i) for i in ids]
    assert [(r.state, r.attempt, r.waiting) for r in left] == [
        (State.QUEUED, 0, Waiting.RATE_LIMIT),
        (State.CANCELLED, 0, None),
        (State.SUCCEEDED, 1, None),
        (State.QUEUED, 0, Waiting.RATE_LIMIT),
    ]


async def test_feeds_hear_of_a_start_and_not_of_a_claim(client, run_worker):
    gate = Gate({1: [_soon, _raise], 2: [Stop("no")]})
    events = []
    async with client.subscribe("all", states=list(State)) as feed:
        async with run_worker(Worker(client, [job_task], workflows=[gate])):
            ids = await add(client, gate, "a", Job(n=0), Job(n=1), Job(n=2))
            await ended(client, [ids[0], ids[2]])

            async def failed() -> bool:
                return (await client.get_task(ids[1])).error is not None

            await wait_until(failed)
        async with asyncio.timeout(10):
            async for batch in feed:
                events += [(ids.index(e.id), e.state.value, e.attempt) for e in batch.events]
                await batch.ack()
                if len(events) >= 6:
                    break
    assert sorted(events) == [
        (0, "queued", 0),
        (0, "running", 1),
        (0, "succeeded", 1),
        (1, "queued", 0),
        (2, "cancelled", 0),
        (2, "queued", 0),
    ]


async def test_enqueue_many_of_a_run_asks_for_each_task(client, run_worker):
    gate = Gate({1: [Stop("no")]})
    async with run_worker(Worker(client, [job_task], workflows=[gate])):
        async with client.run(gate, "a") as run:
            ids = await run.enqueue_many(job_task, [Job(n=n) for n in range(4)])
        await ended(client, ids)
    assert sorted(gate.asked) == [(0, 0), (1, 0), (2, 0), (3, 0)]
    assert sorted(STARTED) == [(0, 1), (2, 1), (3, 1)]


async def test_many_runs_and_workers_start_each_task_once(client, settings, conn):
    """Two workers, decisions that change the state, and answers of every kind."""

    class Count:
        async def on_events(self, run, events) -> None:
            run.state["told"] = run.state.get("told", 0) + len(events)

        async def decide_start(self, run, task) -> RunAt | Stop | None:
            asked = run.state.setdefault("tasks", {})
            n = asked[str(task.id)] = asked.get(str(task.id), 0) + 1
            if task.id % 5 == 0 and n < 3:
                return later(0.05)
            return Stop("no") if task.id % 7 == 0 else None

    ids = []
    for key in "abcdefgh":
        async with client.run(Count(), key) as run:
            ids += [await run.enqueue(job_task, Job(n=n)) for n in range(25)]
    async with (
        Client(settings=settings) as other,
        running(Worker(client, [job_task], workflows=[Count()])),
        running(Worker(other, [job_task], workflows=[Count()])),
    ):
        await ended(client, ids)

        async def told() -> bool:
            return all(r.state.get("told") == 25 for r in await client.list_runs())

        await wait_until(told)
    stopped = {i for i in ids if i % 7 == 0}
    assert len(STARTED) == len(ids) - len(stopped)
    assert {attempt for _, attempt in STARTED} == {1}
    for run in await client.list_runs():
        for task_id, asked in run.state["tasks"].items():
            # More than once also if the lease was too old for a start when the answer came.
            assert asked >= (3 if int(task_id) % 5 == 0 else 1), json.dumps(run.state)
    cur = await conn.execute("SELECT id FROM fronta.tasks WHERE reason = 'stopped'")
    assert {row[0] for row in await cur.fetchall()} == stopped
