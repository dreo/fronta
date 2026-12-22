"""Workflow runs: what `client.run`, `on_events`, `run.retry` and `run.cancel` promise."""

from __future__ import annotations

import asyncio
import contextlib
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel

from fronta import (
    Client,
    Context,
    InvalidInput,
    KeyInUse,
    NonRetryableError,
    NotCancellable,
    NotRequeueable,
    Reason,
    RunClosed,
    RunEvent,
    State,
    StateTooLarge,
    TaskNotFound,
    Worker,
    task,
)
from fronta.config import Settings
from tests.conftest import CLAIM_TOKEN, FAST, settle, wait_until
from tests.workers import In, Ledger, sleep_task


class Job(BaseModel):
    n: int = 0
    fail: int = 0  # how many first attempts fail
    sleep_s: float = 0.0
    size: int = 0


STARTED: Counter[int] = Counter()


@pytest.fixture(autouse=True)
def _clear() -> None:
    STARTED.clear()


@task("job", input=Job)
async def job_task(ctx: Context[Any], job: Job) -> Any:
    STARTED[job.n] += 1
    await asyncio.sleep(job.sleep_s)
    if job.n == 13:
        raise NonRetryableError("never")
    if ctx.attempt <= job.fail:
        raise RuntimeError("try again")
    return "x" * job.size if job.size else job.n


@task("total", input=Job)
async def total_task(ctx: Context[Any], job: Job) -> int:
    del ctx
    return job.n


class Recorder:
    """Keeps the events that it got, per run: each once, because a call can come again."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[RunEvent]]] = []

    async def on_events(self, run, events) -> None:
        self.calls.append((run.id, events))
        run.state["seen"] = run.state.get("seen", 0) + len(events)

    def events(self, run: str) -> list[tuple[int, str, str | None, int]]:
        once = {
            (e.id, e.finished_at): e for key, events in self.calls for e in events if key == run
        }
        return [
            (e.input["n"], e.state.value, e.reason and e.reason.value, e.attempt)
            for e in once.values()
        ]


async def state_of(client: Client, workflow: Any, run: str) -> dict[str, Any]:
    rows = {r.key: r for r in await client.list_runs(workflow=type(workflow).__name__)}
    return rows[run].state


def until_seen(workflow: Recorder, run: str, count: int) -> Any:
    async def seen() -> bool:
        return len(workflow.events(run)) >= count

    return wait_until(seen, timeout=20)


async def count(conn, query: str) -> int:
    return (await (await conn.execute(query)).fetchone())[0]


# ------------------------------------------------------------------ a whole workflow


class Report:
    """A fan-in that decides about retries itself."""

    async def on_events(self, run, events) -> None:
        for e in events:
            if e.type == "total":
                run.state["result"] = e.result
                continue
            if e.state == "failed" and e.reason != "non_retryable" and e.attempt < 5:
                assert await run.retry(e, delay=timedelta(seconds=0.02 * e.attempt))
                continue
            run.state["left"] -= 1
            if e.state == "succeeded":
                run.state["sum"] += e.result
        if run.state["left"] == 0 and "total" not in run.state:
            run.state["total"] = await run.enqueue(total_task, Job(n=run.state["sum"]))


async def test_a_fan_in_gets_every_result_once(client, conn, run_worker):
    """Retries by the engine, by the workflow and none; more events than one call takes."""
    numbers = range(1, 401)
    async with client.run(Report(), "monday") as run:
        run.state.update(left=len(numbers), sum=0)
        for n in numbers:
            await run.enqueue(job_task, Job(n=n, fail={7: 2, 8: 4}.get(n, 0)), retries=n % 2)
    async with run_worker(Worker(client, [job_task, total_task], workflows=[Report()])):

        async def finished() -> bool:
            return "result" in await state_of(client, Report(), "monday")

        await wait_until(finished, timeout=30)
    expected = sum(numbers) - 13
    state = await state_of(client, Report(), "monday")
    assert (state["left"], state["sum"], state["result"]) == (0, expected, expected)
    assert (STARTED[7], STARTED[8], STARTED[13], STARTED[9]) == (3, 5, 1, 1)
    assert await count(conn, "SELECT count(*) FROM fronta.tasks WHERE type = 'total'") == 1
    assert await count(conn, "SELECT count(*) FROM fronta.run_events") == 0


# ------------------------------------------------------------------ opening a run


async def test_a_run_commits_its_state_and_tasks_together_or_nothing(client):
    workflow = Recorder()

    async def broken() -> None:
        async with client.run(workflow, "a") as run:
            run.state["x"] = 1
            await run.enqueue(job_task, Job())
            _ = 1 / 0

    with pytest.raises(ZeroDivisionError):
        await broken()
    assert await client.list_runs() == []
    assert await client.list_tasks() == []
    async with client.run(workflow, "a") as run:
        assert (run.id, run.state, run.cancelled) == ("a", {}, False)
        run.state["x"] = {"deep": [1]}
        task_id = await run.enqueue(job_task, Job(), retries=1, priority=3, limit_key="l")
    async with client.run(workflow, "a") as run:
        run.state["x"]["deep"].append(2)
    assert await state_of(client, workflow, "a") == {"x": {"deep": [1, 2]}}
    row = await client.get_task(task_id)
    (run_row,) = await client.list_runs()
    assert (row.run_id, row.workflow) == (run_row.id, "Recorder")
    assert (row.max_attempts, row.priority, row.limit_key) == (2, 3, "l")
    with pytest.raises(RuntimeError, match="not open any more"):
        await run.enqueue(job_task, Job())


async def test_a_run_has_one_holder_at_a_time(client, settings):
    """Two clients open the same new runs at the same moment."""
    workflow = Recorder()
    async with Client(settings=settings) as other:

        async def visit(c: Client, key: str) -> int:
            async with c.run(workflow, key) as run:
                before = run.state.get("visits", 0)
                await asyncio.sleep(0.001)
                run.state["visits"] = before + 1
                return await run.enqueue(job_task, Job(), key=f"only-{key}")

        ids = await asyncio.gather(*(visit(c, k) for k in "ab" for c in (client, other) * 10))
    assert {r.key: r.state["visits"] for r in await client.list_runs()} == {"a": 20, "b": 20}
    assert len(set(ids[:20])) == len(set(ids[20:])) == 1
    assert len(await client.list_tasks()) == 2


@pytest.mark.postgres  # on SQLite the second transaction waits for the whole file
async def test_a_run_in_use_for_too_long_is_an_error(client, conn):
    c = Client(settings=client.settings.model_copy(update={"statement_timeout_s": 0.5}))
    workflow = Recorder()
    async with c, c.transaction() as tx:
        before = await tx.enqueue(job_task, Job())
        async with client.run(workflow, "a") as run:
            run.state["x"] = 1
            with pytest.raises(TimeoutError, match="run 'a' of 'Recorder' is in use"):
                async with c.run(workflow, "a"):
                    pass
            with pytest.raises(TimeoutError, match="in use"):
                async with tx.run(workflow, "a"):
                    pass
        async with tx.run(workflow, "a") as run:  # the transaction is still good
            assert run.state == {"x": 1}
            await run.enqueue(job_task, Job())
    assert (await client.get_task(before)).state == "queued"
    assert await count(conn, "SELECT count(*) FROM fronta.tasks") == 2


async def test_a_block_in_a_larger_transaction_is_undone_alone(client, conn):
    workflow = Recorder()
    await conn.execute("CREATE TEMP TABLE IF NOT EXISTS unused (n int)")
    async with client.transaction() as tx:
        await tx.enqueue(job_task, Job(n=1))
        with contextlib.suppress(ZeroDivisionError):
            async with tx.run(workflow, "a") as run:
                run.state["x"] = 1
                await run.enqueue(job_task, Job(n=2))
                _ = 1 / 0
        async with tx.run(workflow, "b") as run:
            run.state["x"] = 1
            await run.enqueue(job_task, Job(n=3))
    assert {r.key: r.state for r in await client.list_runs() if r.state} == {"b": {"x": 1}}
    tasks = [await client.get_task(t.id) for t in await client.list_tasks()]
    assert sorted(t.input["n"] for t in tasks) == [1, 3]


@pytest.mark.parametrize("bound", [False, True])
async def test_a_run_block_has_its_transaction_for_itself(client, bound):
    """Another task would write into its savepoint: on SQLite, the failed block was committed."""
    workflow, opened, tried = Recorder(), asyncio.Event(), asyncio.Event()

    async def failing(tx):
        with contextlib.suppress(ZeroDivisionError):
            async with tx.run(workflow, "a") as run:
                await run.enqueue(job_task, Job(n=1))
                opened.set()
                await tried.wait()
                _ = 1 / 0

    async def other(tx):
        await opened.wait()
        with pytest.raises(RuntimeError, match="another task has a run block open"):
            async with tx.run(workflow, "b"):
                pass
        with pytest.raises(RuntimeError, match="another task"):
            await tx.enqueue(job_task, Job(n=2))
        tried.set()

    async with client.transaction() as tx:
        handle = (lambda: client.bind(tx.conn)) if bound else (lambda: tx)
        await asyncio.gather(failing(handle()), other(handle()))
        await asyncio.create_task(handle().enqueue(job_task, Job(n=3)))  # after the block
    assert await client.list_runs() == []
    assert [(await client.get_task(t.id)).input["n"] for t in await client.list_tasks()] == [3]


async def test_a_run_block_refuses_the_tasks_of_other_clients_too(client, settings):
    async with Client(settings=settings) as other, client.transaction() as tx:
        with contextlib.suppress(ZeroDivisionError):
            async with tx.run(Recorder(), "a"):
                with pytest.raises(RuntimeError, match="another task"):
                    await asyncio.create_task(other.bind(tx.conn).enqueue(job_task, Job(n=1)))
                _ = 1 / 0
    assert await client.list_tasks() == []


@pytest.mark.postgres
@pytest.mark.parametrize("autocommit", [False, True])
async def test_a_run_in_a_transaction_of_the_application(client, dsn, autocommit):
    """The application commits, except on a connection that commits each statement by itself."""
    workflow = Recorder()
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=autocommit) as own:
        async with client.bind(own).run(workflow, "a") as run:
            run.state["x"] = 1
            await run.enqueue(job_task, Job())
            assert await client.list_runs() == []
        assert len(await client.list_runs()) == len(await client.list_tasks()) == int(autocommit)
        await own.rollback()
        async with client.bind(own).run(workflow, "b") as run:
            await run.enqueue(job_task, Job())
        await own.commit()
    assert [r.key for r in await client.list_runs()] == (["b", "a"] if autocommit else ["b"])


@pytest.mark.postgres
async def test_own_sql_commits_with_the_run(client, conn, run_worker, subprocess_worker):
    """`run.conn`: one row for each event, also after a kill and an error behind the write."""
    # Not in the schema `fronta`, which comes first for the role of this name.
    await conn.execute("DROP TABLE IF EXISTS public.ledger")
    await conn.execute("CREATE TABLE public.ledger (run text, task bigint)")
    ids = []
    async with client.run(Ledger(), "a") as run:
        for n in range(3):
            ids.append(await run.enqueue(sleep_task, In(n=n)))
    with pytest.raises(RuntimeError, match="not open"):
        _ = run.conn
    victim = subprocess_worker("tests.subworkers:ledger_worker")

    async def written() -> bool:
        query = (
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
            " AND state = 'idle in transaction' AND query LIKE 'INSERT INTO ledger%'"
        )
        return await count(conn, query) == 1

    await wait_until(written, timeout=20)
    victim.kill()
    victim.wait(timeout=10)
    assert await count(conn, "SELECT count(*) FROM ledger") == 0
    workflow = Ledger(errors=1)
    async with run_worker(Worker(client, [sleep_task], workflows=[workflow])):

        async def seen() -> bool:
            return (await state_of(client, workflow, "a")).get("seen") == 3

        await wait_until(seen, timeout=20)
    assert workflow.errors == 0
    rows = await (await conn.execute("SELECT run, task FROM ledger ORDER BY task")).fetchall()
    assert rows == [("a", task_id) for task_id in ids]

    async def wrong() -> None:
        async with client.run(workflow, "b") as run:
            run.state["seen"] = 1
            await run.conn.execute("INSERT INTO ledgers VALUES (1)")

    with pytest.raises(psycopg.errors.UndefinedTable):
        await wrong()
    async with client.transaction() as tx, tx.run(workflow, "c") as run:
        assert run.conn is tx.conn
    assert [r.key for r in await client.list_runs()] == ["c", "a"]


async def test_the_key_of_a_foreign_task_is_an_error(client):
    """The run would wait for ever for an event of a task that is not its own."""
    plain = await client.enqueue(job_task, Job(), key="plain")
    async with client.run(Recorder(), "a") as run:
        mine = await run.enqueue(job_task, Job(), key="mine")
        assert await run.enqueue(job_task, Job(n=2), key="mine") == mine
        with pytest.raises(KeyInUse, match=str(plain)):
            await run.enqueue(job_task, Job(), key="plain")
    async with client.run(Recorder(), "b") as run:
        with pytest.raises(KeyInUse):
            await run.enqueue(job_task, Job(), key="mine")
    assert (
        await client.enqueue(job_task, Job(), key="mine") == mine
    )  # a plain caller waits for nothing


async def test_enqueue_many_adds_tasks_of_the_run(client, run_worker):
    """More than one statement, with keys. Each task gives its event once."""

    class Fan(Recorder):
        async def on_events(self, run, events) -> None:
            await super().on_events(run, events)
            if "more" not in run.state:
                jobs = [Job(n=n) for n in range(100, 200)]
                run.state["more"] = len(await run.enqueue_many(job_task, jobs))

    fan, count = Fan(), 1500
    async with client.run(fan, "a") as run:
        jobs = [{"n": n} for n in range(count)]
        keys = [f"{n:04}"[::-1] for n in range(count)]
        ids = await run.enqueue_many(job_task, jobs, retries=2, key=keys, limit_key="x")
        assert await run.enqueue_many(job_task, jobs[:3], key=keys[:3]) == ids[:3]
        assert await run.enqueue_many(job_task, []) == []
    last = await client.get_task(ids[-1])
    assert (last.input["n"], last.key, last.limit_key, last.max_attempts) == (
        count - 1,
        keys[-1],
        "x",
        3,
    )

    async def told() -> bool:
        return (await client.list_runs())[0].state.get("seen") == count + 100

    quick = client.settings.model_copy(update={"concurrency": 100})
    async with run_worker(Worker(Client(settings=quick), [job_task], workflows=[fan])):
        await wait_until(told, timeout=40)
    heard = Counter(event.id for _, events in fan.calls for event in events)
    assert len(heard) == count + 100
    assert set(heard.values()) == {1}


@pytest.mark.parametrize("count", [3, 1500])
async def test_enqueue_many_with_the_key_of_a_foreign_task_adds_none(client, conn, count):
    foreign = await client.enqueue(job_task, Job(), key="foreign")
    jobs = [Job()] * count
    async with client.run(Recorder(), "a") as run:
        kept = await run.enqueue(job_task, Job())
        with pytest.raises(KeyInUse, match=str(foreign)):
            await run.enqueue_many(job_task, jobs, key=["foreign", *[None] * (count - 1)])
    rows = await (await conn.execute("SELECT id FROM fronta.tasks ORDER BY id")).fetchall()
    assert rows == [(foreign,), (kept,)]
    async with client.run(Recorder(), "a") as run:
        await run.cancel()
        with pytest.raises(RunClosed):
            await run.enqueue_many(job_task, jobs)


async def test_the_name_of_a_workflow(client):
    class Old:
        name = "invoices"

        async def on_events(self, run, events) -> None: ...

    class New(Old):
        pass

    class NoText(Old):
        name = 5

    async with client.run(Old(), "a") as run:
        run.state["x"] = 1
    async with client.run(New(), "a") as run:
        assert run.state == {"x": 1}
    for wrong in (Old, object(), NoText()):
        with pytest.raises(TypeError):
            async with client.run(wrong, "a"):
                pass
    for wrong_id in ("", "x" * 1025, 5):
        with pytest.raises(InvalidInput):
            async with client.run(Old(), wrong_id):
                pass
    with pytest.raises(Exception, match="duplicate workflow 'invoices'"):
        Worker(client, [], workflows=[Old(), New()])


@pytest.mark.parametrize(
    ("state", "error"),
    [({"x": "y" * 70_000}, StateTooLarge), ({"x": object()}, InvalidInput), ([1], InvalidInput)],
)
async def test_a_state_that_cannot_be_stored(client, state, error):

    async def store() -> None:
        async with client.run(Recorder(), "a") as run:
            await run.enqueue(job_task, Job())
            run.state = state

    with pytest.raises(error, match="the state of run 'a'"):
        await store()
    assert await client.list_tasks() == []


# ------------------------------------------------------------------ delivery


async def test_errors_in_on_events_repeat_the_same_events(client, caplog, run_worker):
    """Nothing of a failed call stays, the pauses grow, and the other runs go on."""

    class Broken(Recorder):
        broken = True

        async def on_events(self, run, events) -> None:
            await super().on_events(run, events)
            if self.broken and run.id != "healthy":
                await run.enqueue(job_task, Job(n=666))
                if run.id == "raise":
                    raise ValueError("a bug")
                if run.id == "hang":
                    await asyncio.sleep(60)
                run.state["x"] = "y" * 70_000

    workflow = Broken()
    c = Client(settings=client.settings.model_copy(update={"workflow_timeout_s": 0.5}))
    async with run_worker(Worker(c, [job_task], workflows=[workflow])):
        for key in ("raise", "hang", "large", "healthy"):
            async with client.run(workflow, key) as run:
                await run.enqueue(job_task, Job(n=1))

        async def all_failed_twice() -> bool:
            return sorted(r.failures >= 2 for r in await client.list_runs()) == [False] + [True] * 3

        await wait_until(all_failed_twice)
        rows = {r.key: r for r in await client.list_runs()}
        assert [rows[k].error["type"] for k in ("raise", "hang", "large")] == [
            "ValueError",
            "TimeoutError",
            "StateTooLarge",
        ]
        assert "a bug" in rows["raise"].error["traceback"]
        assert rows["raise"].state == {}
        assert rows["healthy"].state == {"seen": 1}
        (backlog,) = (await client.stats()).workflows
        assert (backlog.workflow, backlog.events, backlog.failing_runs) == ("Broken", 3, 3)
        assert backlog.last_error["run"] in ("raise", "hang", "large")
        workflow.broken = False

        async def repaired() -> bool:
            return all(
                r.state == {"seen": 1} and (r.failures, r.error, r.not_before) == (0, None, None)
                for r in await client.list_runs()
            )

        await wait_until(repaired, timeout=20)
        assert (await client.stats()).workflows == []
    assert STARTED[666] == 0
    assert "on_events of Broken failed for run 'raise'" in caplog.text


async def test_an_old_failure_does_not_mark_a_healthy_run(client, conn):
    """Another worker can deliver the events between the rollback of a delivery and its record."""
    store, error = client.store, '{"message": "a bug"}'
    async with client.run(Recorder(), "a") as run:
        task_id = await run.enqueue(job_task, Job())
    await client.cancel(task_id)

    async def deliver(tx) -> tuple[Any, list[int]]:
        row = await store.next_run(tx.conn, "Recorder", 0)
        seqs, _events = await store.run_events(tx.conn, row, 10, 1000)
        return row, seqs

    async with client.transaction() as tx:
        failed, seqs = await deliver(tx)
        if not client.settings.dsn.startswith("sqlite"):  # there it waits for the transaction
            assert await store.fail_run(conn, failed, seqs, error) == 0  # somebody works on it
    async with client.transaction() as tx:
        row, delivered = await deliver(tx)
        await store.save_run(tx.conn, row, None, delivered)
    assert await store.fail_run(conn, failed, seqs, error) == 0
    (row,) = await client.list_runs()
    assert (row.failures, row.error) == (0, None)


@pytest.mark.postgres  # on SQLite an open run holds up every write
async def test_open_runs_do_not_hold_up_completions(client, run_worker):
    """Who holds a run stops only its own events, not the tasks and not the other runs."""
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "held") as run:
            ids = [await run.enqueue(job_task, Job(n=n)) for n in range(3)]
        async with client.run(workflow, "held"):
            async with client.run(workflow, "free") as run:
                await run.enqueue(job_task, Job(n=9))
            await until_seen(workflow, "free", 1)

            async def done() -> bool:
                return all([(await client.get_task(i)).state == "succeeded" for i in ids])

            await wait_until(done)
            held = len(workflow.events("held"))
            assert held < 3 or not held
        await until_seen(workflow, "held", 3)
    assert await state_of(client, workflow, "held") == {"seen": 3}


async def test_a_large_run_does_not_starve_a_small_one(client, conn, run_worker):
    """With one place for deliveries, the small run comes after one batch of the large one."""
    workflow = Recorder()
    workflow_worker = Client(
        settings=client.settings.model_copy(update={"workflow_concurrency": 1})
    )
    for key, n in (("large", 1500), ("small", 1)):
        async with client.run(workflow, key) as run:
            for k in range(n):
                await run.enqueue(job_task, Job(n=k))
    await conn.execute(
        "UPDATE fronta.tasks SET state = 'succeeded', attempt = 1, result = '1',"
        " finished_at = now()"
    )
    await conn.execute(  # on SQLite, a trigger has done it
        "INSERT INTO fronta.run_events (workflow, run_id, task_id)"
        " SELECT workflow, run_id, id FROM fronta.tasks"
        " WHERE id NOT IN (SELECT task_id FROM fronta.run_events) ORDER BY id"
    )
    async with run_worker(Worker(workflow_worker, [], workflows=[workflow])):  # only workflows
        await until_seen(workflow, "large", 1500)
    sizes = [(key, len(events)) for key, events in workflow.calls]
    assert sizes[:2] == [("large", 256), ("small", 1)]
    assert len(sizes) == 1 + 6


async def test_many_failing_runs_do_not_hold_up_the_others(client, conn):
    """A class can fail for thousands of runs. Each search for the next run passes all of them."""
    await conn.execute(
        "INSERT INTO fronta.runs (workflow, key, failures, not_before)"
        " SELECT 'W', g::text, 1, CASE WHEN g NOT IN (3, 1500, 1501, 2000) THEN"
        " now() + interval '1 hour' END FROM generate_series(1, 2000) g"
    )
    await conn.execute(
        "INSERT INTO fronta.run_events (workflow, run_id, task_id)"
        " SELECT workflow, id, 1 FROM fronta.runs WHERE key <> '2000'"  # without news
    )
    async with client.transaction() as tx:
        found = [await client.store.next_run(tx.conn, "W", n) for n in (0, 3, 1500, 1501)]
        assert [run.key for run in found] == ["3", "1500", "1501", "3"]
        if client.settings.dsn.startswith("sqlite"):
            return
        query = "SELECT key FROM fronta.next_run('W', %s)"
        async with client.store.short() as other:  # they are locked now
            assert await (await other.execute(query, (0,))).fetchall() == []
    for _ in range(3):  # the first calls of a connection also read the catalog
        cur = await conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, (3,))
        plan = (await cur.fetchone())[0][0]["Plan"]
    assert plan["Shared Hit Blocks"] + plan["Shared Read Blocks"] < 2000  # one by one: 12000


async def test_large_results_come_in_small_batches(client, run_worker):
    """At most 1 MiB for each call, but a single larger event also comes."""
    workflow = Recorder()
    c = Client(settings=Settings(**{**client.settings.model_dump(), "result_cap": 3 * 2**20}))
    async with client.run(workflow, "a") as run:
        for size in (300_000, 2_000_000, 300_000, 300_000, 300_000, 300_000):
            await run.enqueue(job_task, Job(size=size))
    async with run_worker(Worker(c, [job_task])):

        async def finished() -> bool:
            return all(t.state == "succeeded" for t in await client.list_tasks())

        await wait_until(finished)
    async with run_worker(Worker(client, [], workflows=[workflow])):
        await until_seen(workflow, "a", 6)
    sizes = [[len(e.result) for e in events] for _, events in workflow.calls]
    assert sum(len(s) for s in sizes) == 6
    assert all(sum(s) < 2**20 or len(s) == 1 for s in sizes)
    assert len(sizes) <= 5


async def test_events_wait_for_a_worker_with_the_class(
    client, conn, caplog, run_worker, monkeypatch
):
    workflow = Recorder()
    monkeypatch.setattr("fronta.worker._WARN_INTERVAL_S", 1.0)
    async with client.run(workflow, "a") as run:
        await run.enqueue(job_task, Job(n=1))

    async def warned() -> bool:
        return "1 event(s) of workflow 'Recorder' wait" in caplog.text

    async with run_worker(Worker(client, [job_task])):
        await wait_until(warned)
        (backlog,) = (await client.stats()).workflows
        assert (backlog.events, backlog.failing_runs) == (1, 0)
        assert backlog.oldest_event_age_s > 1
        # No retention time removes what is not delivered.
        await conn.execute("UPDATE fronta.tasks SET finished_at = now() - interval '9000 hour'")
        await conn.execute("UPDATE fronta.runs SET updated_at = now() - interval '9000 hour'")
        assert await client.store.purge_tasks(conn, 60, 10) == 0
        assert await client.store.purge_runs(conn, 60, 60, 10) == 0
    async with run_worker(Worker(client, [], workflows=[workflow])):
        await until_seen(workflow, "a", 1)
    assert workflow.calls[0][1][0].result == 1
    assert await client.store.purge_tasks(conn, 60, 10) == 1


async def test_a_cancelled_task_is_an_event_too(client, run_worker):
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        await client.pause(task="job")
        async with client.run(workflow, "a") as run:
            waiting = await run.enqueue(job_task, Job(n=1))
        await client.cancel(waiting)
        await until_seen(workflow, "a", 1)
        await client.resume(task="job")
        async with client.run(workflow, "a") as run:
            running = await run.enqueue(job_task, Job(n=2, sleep_s=30))

        async def started() -> bool:
            return STARTED[2] == 1

        await wait_until(started)
        await client.cancel(running)
        await until_seen(workflow, "a", 2)
    assert workflow.events("a") == [
        (1, "cancelled", "cancelled", 0),
        (2, "cancelled", "cancelled", 1),
    ]


# ------------------------------------------------------------------ run.retry


async def test_a_task_that_ends_in_the_grace_period_is_an_event_of_the_same_worker(
    client, run_worker
):
    """Its workflow code gets a short time after the grace period."""
    workflow = Recorder()
    async with run_worker(Worker(client, [sleep_task], workflows=[workflow])) as worker:
        async with client.run(workflow, "one") as run:
            await run.enqueue(sleep_task, In(sleep_s=0.5))

        async def started() -> bool:
            return bool(worker.attempts)

        await wait_until(started)
    ((_run, (event,)),) = workflow.calls
    assert event.state is State.SUCCEEDED


@task("deployed", input=Job)
async def deployed_task(ctx: Context[Any], job: Job) -> int:
    """A deploy stops its first start."""
    STARTED[job.n] += 1
    if STARTED[job.n] == 1:
        await asyncio.sleep(60)
    return ctx.attempt


async def test_a_shutdown_gives_the_attempt_back_and_tells_the_workflow_nothing(client, run_worker):
    """A deploy is not a failure of the task: it starts again also without retries."""
    workflow = Recorder()
    async with run_worker(Worker(client, [deployed_task], workflows=[workflow])):
        async with client.run(workflow, "one") as run:
            task_id = await run.enqueue(deployed_task, Job(n=1))

        async def started() -> bool:
            return STARTED[1] == 1

        await wait_until(started)
    stopped = await client.get_task(task_id)
    assert (stopped.state, stopped.reason, stopped.attempt) == (State.QUEUED, Reason.SHUTDOWN, 0)
    assert workflow.calls == []
    async with run_worker(Worker(client, [deployed_task], workflows=[workflow])):
        await until_seen(workflow, "one", 1)
    assert workflow.events("one") == [(1, "succeeded", None, 1)]
    assert STARTED[1] == 2


async def test_retry_starts_a_task_once_for_each_call(client, run_worker):
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "a") as run:
            bad = await run.enqueue(job_task, Job(n=1, fail=9))
            good = await run.enqueue(job_task, Job(n=2))
        await until_seen(workflow, "a", 2)
        (event,) = [e for _, events in workflow.calls for e in events if e.id == bad]
        with pytest.raises(NotRequeueable, match="only the workflow"):
            await client.requeue(bad)
        async with client.run(workflow, "a") as run:
            assert await run.retry(event) is True
            assert await run.retry(event) is False
            assert await run.retry(bad) is False
        await until_seen(workflow, "a", 3)
        foreign = await client.enqueue(job_task, Job(n=13))
        async with client.run(workflow, "a") as run:
            assert await run.retry(event) is False  # it ran again since this event
            with pytest.raises(NotRequeueable, match="succeeded"):
                await run.retry(good)
            for unknown in (foreign, 10**9, 10**30):
                with pytest.raises(TaskNotFound):
                    await run.retry(unknown)
            for delay in (-1, timedelta(days=9999), float("nan")):
                with pytest.raises(InvalidInput):
                    await run.retry(bad, delay=delay)
            before = asyncio.get_running_loop().time()
            assert await run.retry(bad, delay=0.4)  # by its id, for example after an approval
        await until_seen(workflow, "a", 4)
        assert asyncio.get_running_loop().time() - before > 0.4
    assert [e for e in workflow.events("a") if e[0] == 1] == [
        (1, "failed", "error", n) for n in (1, 2, 3)
    ]


async def test_a_retry_before_the_delivery_makes_the_old_event_void(client, run_worker):
    """Else the run would count the same end of the task twice."""
    workflow = Recorder()
    async with client.run(workflow, "a") as run:
        one = await run.enqueue(job_task, Job(n=1))
        two = await run.enqueue(job_task, Job(n=2))
    for task_id in (one, two):
        await client.cancel(task_id)
    async with client.run(workflow, "a") as run:
        assert await run.retry(one)
    await client.cancel(one)  # the same state and attempt as before
    async with client.run(workflow, "a") as run:
        assert await run.retry(two)
    async with run_worker(Worker(client, [], workflows=[workflow])):
        await until_seen(workflow, "a", 1)
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        await until_seen(workflow, "a", 2)
    assert workflow.events("a") == [(1, "cancelled", "cancelled", 0), (2, "succeeded", None, 1)]


async def test_a_retry_is_for_one_end_of_a_task(client, conn, run_worker):
    """A cancellation before the start uses no attempt, so two ends can have the same number."""
    workflow = Recorder()
    async with client.run(workflow, "a") as run:
        one = await run.enqueue(job_task, Job(n=1))
    await client.cancel(one)
    async with run_worker(Worker(client, [], workflows=[workflow])):
        await until_seen(workflow, "a", 1)
    (event,) = workflow.calls[0][1]
    async with client.run(workflow, "a") as run:
        assert await run.retry(event)
    await client.cancel(one)
    async with client.run(workflow, "a") as run:
        assert await run.retry(event) is False
    assert (await client.get_task(one)).state == "cancelled"
    assert await count(conn, "SELECT count(*) FROM fronta.run_events") == 1


@pytest.mark.postgres  # on SQLite an open transaction holds up every write
async def test_a_refused_retry_does_not_hold_up_the_task(client, run_worker):
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "a") as run:
            one = await run.enqueue(job_task, Job(n=1, sleep_s=0.5))
        await wait_until(lambda: asyncio.sleep(0, bool(STARTED)))
        async with client.transaction() as tx:
            async with tx.run(workflow, "a") as run:
                assert await run.retry(one) is False

            async def finished() -> bool:
                return (await client.get_task(one)).state == "succeeded"

            await wait_until(finished, timeout=5)


async def test_the_delay_of_a_retry_begins_with_the_call(client):
    """Not with the transaction, which can have waited for the run."""
    async with client.run(Recorder(), "a") as run:
        one = await run.enqueue(job_task, Job())
    await client.cancel(one)
    async with client.run(Recorder(), "a") as run:
        await asyncio.sleep(0.5)
        now = datetime.now(UTC)
        assert await run.retry(one, delay=0.4)
    assert (await client.get_task(one)).run_at >= now + timedelta(seconds=0.4)


async def test_a_retry_with_the_key_of_an_active_task_is_an_error(client):
    async with client.run(Recorder(), "a") as run:
        first = await run.enqueue(job_task, Job(), key="k")
    await client.cancel(first)
    async with client.run(Recorder(), "a") as run:
        second = await run.enqueue(job_task, Job(), key="k")
        with pytest.raises(NotRequeueable, match="duplicate"):
            await run.retry(first)
        run.state["second"] = second
    assert await state_of(client, Recorder(), "a") == {"second": second}


async def test_a_retry_of_the_last_undelivered_event_solves_the_error_of_the_run(
    client, run_worker
):
    class Broken:
        async def on_events(self, run, events):
            raise OSError(run.id, len(events))

    workflow = Broken()
    async with client.run(workflow, "a") as run:
        first, second = [await run.enqueue(job_task, Job()) for _ in range(2)]
    await client.cancel(first)
    await client.cancel(second)

    async def failed() -> bool:
        return (await client.list_runs())[0].failures > 0

    async with run_worker(Worker(client, [], workflows=[workflow])):
        await wait_until(failed)
    async with client.run(workflow, "a") as run:
        assert await run.retry(first)
    assert await failed()  # the other event still waits for code that works
    assert (await client.stats()).workflows[0].failing_runs == 1
    async with client.run(workflow, "a") as run:
        assert await run.retry(second)
    (row,) = await client.list_runs()
    assert (row.failures, row.error, row.not_before) == (0, None, None)
    assert (await client.stats()).workflows == []


# ------------------------------------------------------------------ run.cancel


async def test_cancel_closes_the_run_while_its_tasks_complete(client, conn, run_worker):
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "a") as run:
            for n in range(100, 300):
                await run.enqueue(job_task, Job(n=n, sleep_s=0.02))
            slow = await run.enqueue(job_task, Job(n=999, sleep_s=60), priority=1)

        async def some_done() -> bool:
            return len(STARTED) > 30

        await wait_until(some_done)
        async with client.run(workflow, "a") as run:
            await run.cancel()
            assert run.cancelled
            with pytest.raises(RunClosed):
                await run.enqueue(job_task, Job())
        calls, started = len(workflow.calls), len(STARTED)

        async def stopped() -> bool:
            return (await client.get_task(slow)).state == "cancelled"

        await wait_until(stopped, timeout=3)  # a hint brings the request to the worker
        await asyncio.sleep(0.5)
        assert len(workflow.calls) <= calls + 1  # one that was on its way
        assert len(STARTED) <= started + FAST["concurrency"]
    assert await count(conn, "SELECT count(*) FROM fronta.run_events") == 0
    cur = await conn.execute("SELECT DISTINCT state, reason FROM fronta.tasks ORDER BY state")
    assert await cur.fetchall() == [("cancelled", "cancelled"), ("succeeded", None)]
    async with client.run(workflow, "a") as run:
        assert run.cancelled
        with pytest.raises(RunClosed):
            await run.retry(slow)


@pytest.mark.postgres
async def test_a_task_that_ends_while_its_run_closes_leaves_no_event(client, conn):
    """It ends while the cancel deletes the events of the run, which many events make slow."""
    workflow = Recorder()
    await client.store.publish_types(conn, [job_task.spec])
    async with client.run(workflow, "a") as run:
        last = await run.enqueue(job_task, Job(n=1), priority=1)
        others = await run.enqueue_many(job_task, [Job(n=2)] * 10_000)
    [row] = (await client.store.claim(conn, ["job"], "w", 60, 1, token=CLAIM_TOKEN)).tasks
    await client.store.apply_cancels(conn, others, [])  # their events
    deleting = "SELECT 1 FROM pg_locks WHERE pid = %s AND relation = 'fronta.run_events'::regclass"
    async with client.store.short() as observer, client.run(workflow, "a") as run:
        pid, ended = run.conn.info.backend_pid, asyncio.Event()

        async def end() -> None:
            async with conn.transaction():
                assert await settle(client, conn, row, "succeed") is State.SUCCEEDED
                ended.set()
                async with asyncio.timeout(3):
                    while not await (await observer.execute(deleting, (pid,))).fetchone():
                        pass

        ending = asyncio.create_task(end())
        await asyncio.wait_for(ended.wait(), 3)
        await run.cancel()
        await ending
    assert (await client.list_runs(id="a"))[0].cancelled_at is not None
    assert await count(conn, "SELECT count(*) FROM fronta.run_events") == 0
    assert row.id == last


async def test_on_events_can_cancel_its_run(client, run_worker):
    class FirstWins(Recorder):
        async def on_events(self, run, events) -> None:
            await super().on_events(run, events)
            await run.cancel()

    workflow = FirstWins()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "race") as run:
            await run.enqueue(job_task, Job(n=1))
            loser = await run.enqueue(job_task, Job(n=2, sleep_s=60))

        async def stopped() -> bool:
            return (await client.get_task(loser)).reason is Reason.CANCELLED

        await wait_until(stopped)
        await asyncio.sleep(0.5)
    assert workflow.events("race") == [(1, "succeeded", None, 1)]


async def test_a_workflow_can_cancel_one_task(client, run_worker):
    """A queued task ends at the commit, and its key is free after it. The end is an event."""
    workflow, far = Recorder(), datetime.now(UTC) + timedelta(days=3)
    foreign = await client.enqueue(total_task, Job(), run_at=far)
    async with client.run(workflow, "a") as run:
        old = await run.enqueue(total_task, Job(n=1), run_at=far, key="timer")
    with contextlib.suppress(ZeroDivisionError):
        async with client.run(workflow, "a") as run:
            assert await run.cancel_task(old)
            _ = 1 / 0
    assert (await client.get_task(old)).state == "queued"
    async with client.run(workflow, "a") as run:
        assert await run.cancel_task(old)
        assert await run.cancel_task(old)  # open until the commit
        assert (await client.get_task(old)).state == "queued"
        with pytest.raises(KeyInUse):
            await run.enqueue(total_task, Job(n=2), run_at=far, key="timer")
        with pytest.raises(KeyInUse):
            await run.enqueue_many(
                total_task, [Job(n=2), Job(n=3)], run_at=far, key=[None, "timer"]
            )
        for unknown in (foreign, 10**9, 10**30):
            with pytest.raises(TaskNotFound):
                await run.cancel_task(unknown)
    row = await client.get_task(old)
    assert (row.state, row.reason, row.attempt) == ("cancelled", "cancelled", 0)
    (of_run,) = await client.list_runs(id="a")
    assert [task.id for task in await client.list_tasks(run_id=of_run.id)] == [old]
    async with client.run(workflow, "a") as run:
        new = await run.enqueue(total_task, Job(n=2), run_at=far, key="timer")
        assert new != old
    async with run_worker(Worker(client, [total_task], workflows=[workflow])):
        await until_seen(workflow, "a", 1)
        async with client.run(workflow, "a") as run:
            (event,) = workflow.calls[0][1]
            assert not await run.cancel_task(event)
            assert await run.cancel_task(new)
            with pytest.raises(NotRequeueable):  # the key of `new` is free after the commit
                await run.retry(event, delay=1000)
        async with client.run(workflow, "a") as run:
            assert await run.retry(event, delay=1000)
            assert await run.cancel_task(event)  # it waits again since this event
        await until_seen(workflow, "a", 3)
    ends = [(n, "cancelled", "cancelled", 0) for n in (1, 1, 2)]
    assert sorted(workflow.events("a")) == ends
    async with client.run(workflow, "a") as run:
        await run.cancel()
        with pytest.raises(RunClosed):
            await run.cancel_task(new)
    assert (await client.get_task(foreign)).state == "queued"


async def test_each_handle_of_the_transaction_keeps_a_cancelled_key(client):
    """Also another handle on its connection: the transaction has the only record of the cancel."""
    workflow, far = Recorder(), datetime.now(UTC) + timedelta(days=3)
    async with client.transaction() as tx:
        async with tx.run(workflow, "a") as run:
            old = await run.enqueue(total_task, Job(n=1), run_at=far, key="timer")
            assert await run.cancel_task(old)
        bound = client.bind(tx.conn)
        with pytest.raises(KeyInUse):
            await bound.enqueue(total_task, Job(n=2), run_at=far, key="timer")
        async with bound.run(workflow, "a") as again:
            with pytest.raises(KeyInUse):
                await again.enqueue_many(
                    total_task, [Job(n=3), Job(n=4)], run_at=far, key=[None, "timer"]
                )
    assert [(t.id, t.state) for t in await client.list_tasks()] == [(old, "cancelled")]


@pytest.mark.postgres  # psycopg refuses the commit inside a savepoint
async def test_a_batch_whose_commit_failed_cancels_at_the_next_ack(client, conn):
    workflow, far = Recorder(), datetime.now(UTC) + timedelta(days=3)
    async with client.run(workflow, "a") as run:
        old = await run.enqueue(total_task, Job(n=1), run_at=far)
    async with client.subscribe("s", states=["queued"]) as feed:
        await client.enqueue(total_task, Job(n=2), run_at=far)
        batch = await asyncio.wait_for(anext(feed), 3)
        async with batch.run(workflow, "a") as run:
            run.state["done"] = True
            assert await run.cancel_task(old)
        with pytest.raises(psycopg.ProgrammingError):
            async with batch.conn.transaction():
                await batch.ack()
        await batch.ack()
    assert (await client.list_runs(id="a"))[0].state == {"done": True}
    assert (await client.get_task(old)).state == "cancelled"
    cur = await conn.execute("SELECT count(*) FROM fronta.pending_cancels")
    assert await cur.fetchone() == (0,)


async def test_the_rollback_of_a_savepoint_undoes_the_cancel_of_the_run(client):
    """The run takes new tasks again, and the next cancel closes it."""
    workflow, far = Recorder(), datetime.now(UTC) + timedelta(days=3)
    async with client.run(workflow, "a") as run:
        old = await run.enqueue(total_task, Job(n=1), run_at=far)
        await run.conn.execute("SAVEPOINT mine")
        await run.cancel()
        await run.conn.execute("ROLLBACK TO mine")
        new = await run.enqueue(total_task, Job(n=2), run_at=far)
        assert not run.cancelled
    assert (await client.list_runs(id="a"))[0].cancelled_at is None
    assert [(await client.get_task(i)).state for i in (old, new)] == ["queued", "queued"]
    async with client.run(workflow, "a") as run:
        await run.conn.execute("SAVEPOINT mine")
        await run.cancel()
        await run.conn.execute("ROLLBACK TO mine")
        await run.cancel()
    assert (await client.list_runs(id="a"))[0].cancelled_at is not None
    assert [(await client.get_task(i)).state for i in (old, new)] == ["cancelled", "cancelled"]


@pytest.mark.postgres
async def test_a_cancel_waits_for_no_transaction_that_retries_the_task(client, dsn):
    """For the cancel the task has ended: the retry is not committed."""
    workflow = Recorder()
    async with client.run(workflow, "a") as run:
        old = await run.enqueue(total_task, Job(n=1), run_at=datetime.now(UTC) + timedelta(days=3))
    await client.cancel(old)
    async with await psycopg.AsyncConnection.connect(dsn) as mine:
        async with client.bind(mine).run(workflow, "a") as run:
            assert await run.retry(old)
        with pytest.raises(NotCancellable):
            await asyncio.wait_for(client.cancel(old), 2)
        await mine.commit()
    assert (await client.get_task(old)).state == "queued"


async def test_on_events_can_cancel_a_running_task(client, run_worker):
    """The others go on, and retries do not bring it back."""

    class FirstWins(Recorder):
        async def on_events(self, run, events) -> None:
            await super().on_events(run, events)
            if run.state["seen"] == 1:
                assert await run.cancel_task(run.state["loser"])

    workflow = FirstWins()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "race") as run:
            await run.enqueue(job_task, Job(n=1, sleep_s=0.3))
            run.state["loser"] = await run.enqueue(job_task, Job(n=2, sleep_s=60), retries=5)
            await run.enqueue(job_task, Job(n=3, sleep_s=1.5))
        await until_seen(workflow, "race", 3)
    assert workflow.events("race") == [
        (1, "succeeded", None, 1),
        (2, "cancelled", "cancelled", 1),
        (3, "succeeded", None, 1),
    ]


@pytest.mark.postgres  # on SQLite, code that has written holds the lock of the whole file
async def test_a_running_task_can_end_while_the_code_cancels_it(client, run_worker):
    """A lock on its row would hold up its end, and those of other tasks that commit with it."""

    class Slow(Recorder):
        async def on_events(self, run, events) -> None:
            await super().on_events(run, events)
            if other := run.state.pop("other", None):
                assert await run.cancel_task(other)

                async def ended() -> bool:
                    return (await client.get_task(other)).state == "succeeded"

                await wait_until(ended, timeout=5)

    workflow = Slow()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "a") as run:
            await run.enqueue(job_task, Job(n=1))
            run.state["other"] = await run.enqueue(job_task, Job(n=2, sleep_s=1))
        await until_seen(workflow, "a", 2)
    assert workflow.events("a") == [(1, "succeeded", None, 1), (2, "succeeded", None, 1)]


async def test_an_open_transaction_with_a_cancelled_run_costs_no_other_lease(client, run_worker):
    """It holds the running tasks of this run for longer than a lease."""
    workflow = Recorder()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        other = await client.enqueue(job_task, Job(n=1, sleep_s=2.5))
        async with client.run(workflow, "a") as run:
            mine = await run.enqueue(job_task, Job(n=2, sleep_s=60))

        async def started() -> bool:
            return len(STARTED) == 2

        await wait_until(started)
        async with client.transaction() as tx:
            async with tx.run(workflow, "a") as run:
                await run.cancel()
            await asyncio.sleep(2 * FAST["lease_s"])

        async def ended() -> bool:
            states = [(await client.get_task(i)).state for i in (other, mine)]
            return states == ["succeeded", "cancelled"]

        await wait_until(ended)


# ------------------------------------------------------------------ retention


async def test_times_in_a_long_transaction_are_those_of_the_change(client, dsn, run_worker):
    """PostgreSQL has also the begin of the transaction: a purge could delete the news at once."""
    workflow = Recorder()
    async with client.subscribe("audit"):
        pass
    async with client.transaction() as tx:
        await tx.enqueue(total_task, Job())  # PostgreSQL begins with the first statement
        await asyncio.sleep(1.2)
        before = datetime.now(UTC)
        async with tx.run(workflow, "a") as run:
            task_id = await run.enqueue(job_task, Job())
            await run.cancel()
    row, (closed,) = await client.get_task(task_id), await client.list_runs()
    assert min(row.finished_at, row.cancel_requested_at) >= before
    assert min(closed.created_at, closed.updated_at, closed.cancelled_at) >= before
    tidy = Client(settings=Settings(dsn=dsn, **FAST | {"retention_s": 1, "purge_interval_s": 0.05}))
    async with run_worker(Worker(tidy, [job_task], workflows=[workflow])):
        await asyncio.sleep(0.3)
    assert (await client.get_task(task_id)).state == "cancelled"
    assert [s.backlog for s in (await client.stats()).subscriptions] == [1]
    with pytest.raises(RunClosed):
        async with client.run(workflow, "a") as run:
            await run.enqueue(job_task, Job())


async def test_the_end_of_a_slow_delivery_is_a_sign_of_life(client, run_worker):
    class Slow(Recorder):
        async def on_events(self, run, events) -> None:
            await run.conn.execute("SELECT 1")
            await asyncio.sleep(0.5)
            self.end = datetime.now(UTC)
            await super().on_events(run, events)

    workflow = Slow()
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        async with client.run(workflow, "a") as run:
            await run.enqueue(job_task, Job())
        await until_seen(workflow, "a", 1)
    (row,) = await client.list_runs()
    assert row.updated_at >= workflow.end


async def test_the_purge_leaves_only_the_tasks_whose_event_waits(client, conn, run_worker):
    """A run that always has news must not keep its whole history."""
    workflow = Recorder()
    async with client.run(workflow, "a") as run:
        await run.enqueue_many(job_task, [Job(n=n) for n in range(5)])
    async with run_worker(Worker(client, [job_task], workflows=[workflow])):
        await until_seen(workflow, "a", 5)
    async with client.run(workflow, "a") as run:
        waiting = await run.enqueue(job_task, Job(n=5))
    await Worker(client, [job_task]).run(until_idle=True)
    await conn.execute("UPDATE fronta.tasks SET finished_at = now() - interval '9000 hour'")
    assert await client.store.purge_tasks(conn, 60, 10) == 5
    assert [t.id for t in await client.list_tasks()] == [waiting]
    async with run_worker(Worker(client, [], workflows=[workflow])):
        await until_seen(workflow, "a", 6)
    assert await client.store.purge_tasks(conn, 60, 10) == 1


async def test_the_purge_deletes_closed_and_idle_runs(client, conn):
    workflow = Recorder()
    ids = {}
    for key in ("closed", "open task", "events", "idle", "closed, recent", "recent"):
        async with client.run(workflow, key) as run:
            run.state["x"] = 1
            if key != "idle":
                ids[key] = await run.enqueue(job_task, Job())
            if key.startswith("closed"):
                await run.cancel()
    await client.cancel(ids["events"])
    await client.cancel(ids["recent"])
    await conn.execute(
        "DELETE FROM fronta.run_events"
        " WHERE run_id IN (SELECT id FROM fronta.runs WHERE key = 'recent')"
    )
    await conn.execute(
        "UPDATE fronta.runs SET created_at = now() - interval '720 hour',"
        " updated_at = now() - interval '720 hour' WHERE key <> 'recent'"
    )
    await conn.execute(
        "UPDATE fronta.runs SET cancelled_at = now() - interval '192 hour' WHERE key = 'closed'"
    )
    day = 86400.0
    assert await client.store.purge_runs(conn, 7 * day, 90 * day, 10) == 1
    assert {r.key for r in await client.list_runs()} == {
        "closed, recent",
        "idle",
        "open task",
        "events",
        "recent",
    }
    async with client.run(workflow, "idle"):  # opening it is a sign of life
        pass
    assert await client.store.purge_runs(conn, 7 * day, 20 * day, 10) == 0
    await conn.execute(
        "UPDATE fronta.runs SET updated_at = now() - interval '720 hour' WHERE key = 'idle'"
    )
    assert await client.store.purge_runs(conn, 7 * day, 20 * day, 1) == 1
    assert {r.key for r in await client.list_runs()} == {
        "closed, recent",
        "open task",
        "events",
        "recent",
    }


async def test_runs_are_listed_newest_first(client):
    class Other(Recorder):
        pass

    for n in range(5):
        async with client.run(Recorder() if n % 2 else Other(), str(n)):
            pass
    newest = await client.list_runs(limit=2)
    assert [r.key for r in newest] == ["4", "3"]
    assert [r.key for r in await client.list_runs(before=newest[-1].id)] == ["2", "1", "0"]
    assert [r.key for r in await client.list_runs(workflow="Other", limit=2)] == ["4", "2"]


async def test_one_run_is_read_without_a_lock(client, conn):
    async with client.run(Recorder(), "a") as run:
        run.state["x"] = 1
    async with client.run(Recorder(), "a") as run:
        run.state["x"] = 2
        (row,) = await client.list_runs(workflow="Recorder", id="a")
        assert (row.key, row.state) == ("a", {"x": 1})
    assert await client.list_runs(workflow="Recorder", id="b") == []
    assert await client.list_runs(workflow="Other", id="a") == []
    assert [r.state for r in await client.list_runs(id="a")] == [{"x": 2}]
    assert await count(conn, "SELECT count(*) FROM fronta.runs") == 1
