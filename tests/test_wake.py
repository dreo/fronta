"""Workers start each task as soon as it can start, without polling or looks for nothing."""

import asyncio
import time
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from fronta import CancelNeedsFronta, Client, State, Worker, delivery, task
from fronta import worker as worker_module
from fronta.model import NewTask
from tests.conftest import running_all, wait_until
from tests.workers import In, limited_task, sleep_task


@pytest.fixture
def no_looks(monkeypatch):
    """A worker wakes up only for a hint or for a time that it knows."""
    monkeypatch.setattr(worker_module, "_FIRST_LOOK_S", 60)
    monkeypatch.setattr(worker_module, "LOOK_S", 60)
    monkeypatch.setattr(delivery, "LOOK_S", 60)


def _soon(seconds):
    return datetime.now(UTC) + timedelta(seconds=seconds)


async def _succeeded(client, ids):
    rows = [await client.get_task(i) for i in ids]
    return all(row.state is State.SUCCEEDED for row in rows)


@pytest.mark.usefixtures("no_looks")
async def test_scheduled_tasks_start_on_time(client, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        due = [_soon(s) for s in (3, 0.6, 1.5)]  # each enqueue changes the next time
        ids = [await client.enqueue(sleep_task, In(), run_at=at) for at in due]
        await wait_until(lambda: _succeeded(client, ids))
    for task_id, at in zip(ids, due, strict=True):
        late = (await client.get_task(task_id)).started_at - at
        assert timedelta() <= late < timedelta(seconds=0.5)


@pytest.mark.usefixtures("no_looks")
async def test_a_retry_starts_when_its_backoff_ends(client, run_worker):
    attempts = []

    @task("flaky", input=In)
    async def flaky(ctx, _inp):
        attempts.append(time.monotonic())
        if ctx.attempt < 3:
            raise RuntimeError

    async with run_worker(Worker(client, [flaky])):
        task_id = await client.enqueue(flaky, In(), retries=2)
        await wait_until(lambda: _succeeded(client, [task_id]))
    assert attempts[-1] - attempts[0] < 2  # 0.1 and 0.2 s of backoff


@pytest.mark.usefixtures("no_looks")
async def test_workers_use_all_of_a_slow_rate(client, dsn):
    """Four workers sleep until the next token, and each token starts one task."""
    await client.set_limit("service", rate=5)
    workers = [Worker(Client(dsn), [limited_task]) for _ in range(4)]
    async with running_all(workers):
        ids = [await client.enqueue(limited_task, In()) for _ in range(11)]
        await wait_until(lambda: _succeeded(client, ids), timeout=20)
    starts = sorted([(await client.get_task(i)).started_at for i in ids])
    assert timedelta(seconds=1.95) < starts[-1] - starts[0] < timedelta(seconds=3)


@pytest.mark.usefixtures("no_looks")
async def test_a_new_rate_reaches_workers_that_sleep(client, run_worker):
    await client.set_limit("service", rate=1, per=timedelta(hours=1))
    async with run_worker(Worker(client, [limited_task])):
        ids = [await client.enqueue(limited_task, In()) for _ in range(5)]
        await wait_until(lambda: _succeeded(client, ids[:1]))
        async with Client(client.settings.dsn) as operator:
            await operator.set_limit("service", rate=100)
        await wait_until(lambda: _succeeded(client, ids))


@pytest.mark.usefixtures("no_looks")
async def test_a_full_worker_looks_for_the_next_task_when_one_ends(client, run_worker):
    worker = Worker(
        Client(settings=client.settings.model_copy(update={"concurrency": 1})), [sleep_task]
    )
    ids = [await client.enqueue(sleep_task, In(sleep_s=0.1)) for _ in range(3)]
    async with run_worker(worker):
        await wait_until(lambda: _succeeded(client, ids))


class _Counter:
    """How often the workers of a client look for tasks."""

    def __init__(self, client, monkeypatch):
        self.looks, claim = 0, client.store.claim

        async def count(*args, **kwargs):
            self.looks += 1
            return await claim(*args, **kwargs)

        monkeypatch.setattr(client.store, "claim", count)


@pytest.mark.usefixtures("no_looks")
@pytest.mark.parametrize(
    ("cause", "limit"),
    [
        ("paused", {"running": 5}),
        ("limit_not_set", None),
        ("key_limit", {"running_per_key": 1}),
        ("parallel_limit", {"running": 1}),
        ("rate_limit", {"rate": 1, "per": timedelta(hours=1)}),
    ],
)
async def test_a_task_that_must_wait_costs_no_looks_and_starts_at_once(
    client, run_worker, monkeypatch, cause, limit
):
    first_may_end = asyncio.Event()

    @task("held", input=In, limit="service", tags=["slow"])
    async def held(_ctx, inp):
        if inp.n == 0:
            await first_may_end.wait()

    if limit is not None:
        await client.set_limit("service", **limit)
    if cause == "paused":
        await client.pause(tag="slow")
    counter = _Counter(client, monkeypatch)
    async with run_worker(Worker(client, [held])):
        if cause.endswith("_limit"):
            first = await client.enqueue(held, In(), limit_key="a")
            await wait_until(lambda: _running(client, first))
        waiting = await client.enqueue(held, In(n=1), limit_key="a")
        await asyncio.sleep(0.5)
        assert (await client.get_task(waiting)).waiting == cause
        counter.looks = 0
        await asyncio.sleep(1)
        if not client.settings.dsn.startswith("sqlite"):  # one look for each commit, also a renewal
            assert counter.looks == 0
        async with Client(client.settings.dsn) as operator:  # so that the hint is a NOTIFY
            if cause == "paused":
                await operator.resume(tag="slow")
            elif cause in {"limit_not_set", "rate_limit"}:
                await operator.set_limit("service", rate=1000)
            else:
                first_may_end.set()
            await wait_until(lambda: _succeeded(client, [waiting]), timeout=5)
        first_may_end.set()


async def _running(client, task_id):
    return (await client.get_task(task_id)).state is State.RUNNING


class Chain:
    """Each task of a run adds the next one, and each asks before it starts."""

    async def on_events(self, run, events):
        for event in events:
            if event.input["n"] < 10:
                await run.enqueue(sleep_task, In(n=event.input["n"] + 1))
            else:
                run.state["ended"] = True

    async def decide_start(self, _run, _task):
        return None


@pytest.mark.usefixtures("no_looks")
async def test_a_chain_of_events_and_tasks_needs_no_looks(client, dsn):
    """The tasks and the events are in different processes or clients, so only NOTIFY helps."""

    async def ended():
        return (await client.list_runs(workflow="Chain"))[0].state.get("ended", False)

    class Plain:
        async def on_events(self, run, events):
            await Chain.on_events(self, run, events)

    Plain.name = "Chain"  # the class without `decide_start`, so any worker can take its tasks
    workers = [Worker(Client(dsn), [sleep_task]), Worker(Client(dsn), [], workflows=[Plain()])]
    async with running_all(workers):
        async with client.run(Plain(), "one") as run:
            await run.enqueue(sleep_task, In())
        await wait_until(ended, timeout=10)


@pytest.mark.postgres
@pytest.mark.usefixtures("no_looks")
async def test_a_worker_looks_for_events_when_its_listener_is_back(client, conn, dsn, monkeypatch):
    class Ends:
        async def on_events(self, run, events):
            run.state["seen"] = len(events)

    async def seen():
        return (await client.list_runs(workflow="Ends"))[0].state.get("seen") == 1

    async with running_all([Worker(Client(dsn), [], workflows=[Ends()])]):
        monkeypatch.setattr(client.store, "wake", lambda _hints: None)  # these hints get lost
        async with client.run(Ends(), "one") as run:
            task_id = await run.enqueue(sleep_task, In())
        async with running_all([Worker(client, [sleep_task])]):
            await wait_until(lambda: _succeeded(client, [task_id]))
        await asyncio.sleep(0.5)
        assert not await seen()
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = current_database() AND application_name = 'fronta-listener'"
        )
        await wait_until(seen, timeout=5)


@pytest.mark.usefixtures("no_looks")
async def test_a_task_whose_class_is_missing_wakes_nobody(client, dsn, monkeypatch):
    counter = _Counter(client, monkeypatch)
    async with running_all([Worker(client, [sleep_task])]):
        async with client.run(Chain(), "one") as run:
            task_id = await run.enqueue(sleep_task, In(n=10), run_at=_soon(0.7))
        await asyncio.sleep(0.5)  # the looks of the start and of the hint
        counter.looks = 0
        await asyncio.sleep(1)
        assert counter.looks == 0
        assert (await client.get_task(task_id)).waiting == "workflow"
        async with running_all([Worker(Client(dsn), [sleep_task], workflows=[Chain()])]):
            await wait_until(lambda: _succeeded(client, [task_id]), timeout=5)
            async with client.run(Chain(), "one") as run:
                task_id = await run.enqueue(sleep_task, In(n=10), run_at=_soon(1))
            await wait_until(lambda: _succeeded(client, [task_id]), timeout=5)


@pytest.mark.postgres
@pytest.mark.usefixtures("no_looks")
async def test_a_run_in_a_bound_transaction_gives_its_hints(client, dsn):
    stopped = asyncio.Event()

    @task("long", input=In)
    async def long(ctx, inp):
        if inp.n and ctx.attempt == 1:
            raise RuntimeError
        if not inp.n:
            try:
                await asyncio.sleep(60)
            finally:
                stopped.set()

    class Quiet:
        async def on_events(self, run, events):
            run.state["seen"] = run.state.get("seen", 0) + len(events)

    async def failed():
        return (await client.get_task(ids[1])).state is State.FAILED

    async with (
        running_all([Worker(Client(dsn), [long], workflows=[Quiet()])]),
        await psycopg.AsyncConnection.connect(dsn) as conn,
    ):
        tx = client.bind(conn)
        async with tx.run(Quiet(), "one") as run:
            ids = [await run.enqueue(long, In(n=n)) for n in (0, 1)]
        await conn.commit()
        await wait_until(failed, timeout=5)
        async with tx.run(Quiet(), "one") as run:
            assert await run.retry(ids[1])
        await conn.commit()
        await wait_until(lambda: _succeeded(client, ids[1:]), timeout=5)
        async with tx.run(Quiet(), "one") as run:
            with pytest.raises(CancelNeedsFronta):
                await run.cancel()
        await conn.commit()
        (of_run,) = await client.list_runs(id="one")
        await client.cancel_run(of_run.id)  # one hint for all running tasks of the run
        await asyncio.wait_for(stopped.wait(), 5)


async def test_the_next_wake_names_the_first_task_that_can_start(client, conn):
    store = client.store

    async def wake(since=0.0, types=("sleep", "limited")):
        return await store.next_wake(conn, list(types), since)

    async def add(name, seconds, priority=0):
        await store.enqueue(conn, NewTask(name, "{}", priority=priority, run_at=_soon(seconds)))

    about = lambda s: pytest.approx(s, abs=2)  # noqa: E731
    await store.publish_types(conn, [sleep_task.spec, limited_task.spec])
    assert await wake() is None
    await add("sleep", 300)
    await add("sleep", 200, priority=-1)
    await add("sleep", 250, priority=3)
    assert await wake() == about(200)
    assert await wake(types=["other"]) is None
    await add("limited", 100)
    assert await wake() == about(200)  # nobody has set the limit
    await client.set_limit("service", rate=1, per=timedelta(seconds=1000), running=1)
    assert await wake() == about(100)
    await add("limited", -1)
    assert await wake() == about(100)  # a token is there: the claim of this moment takes the task
    assert len((await store.claim(conn, ["limited"], "w", 30, 1)).tasks) == 1
    await client.set_limit("service", running=1)
    assert await wake() == about(200)  # no free slot: the end of the running task gives a hint
    await add("limited", -1)
    await client.set_limit("service", rate=1, per=timedelta(seconds=150))
    assert await wake() == about(150)  # the next token; the task in 100 s waits for it too
    await client.pause(task="sleep")
    assert await wake(types=["sleep"]) is None


async def test_the_next_wake_leaves_out_parked_tasks_and_missing_classes(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec, limited_task.spec])
    await client.set_limit("service", running_per_key=1)
    for _ in range(3):
        await client.enqueue(limited_task, In(), limit_key="full")
    assert len((await client.store.claim(conn, ["limited"], "w", 30, 5)).tasks) == 1
    assert await client.store.next_wake(conn, ["limited"], 60) is None
    await client.enqueue(limited_task, In(), limit_key="free", run_at=_soon(300))
    assert await client.store.next_wake(conn, ["limited"], 60) == pytest.approx(300, abs=2)
    async with client.run(Chain(), "one") as run:
        await run.enqueue(sleep_task, In(), run_at=_soon(100))
    assert await client.store.next_wake(conn, ["sleep"], 0) is None
    await client.enqueue(sleep_task, In(), run_at=_soon(200))
    assert await client.store.next_wake(conn, ["sleep"], 0) == pytest.approx(200, abs=2)
    due = await client.store.next_wake(conn, ["sleep"], 0, workflows=["Other", "Chain"])
    assert due == pytest.approx(100, abs=2)


async def test_the_next_wake_sees_what_became_due_during_the_claim(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.store.enqueue(conn, NewTask("sleep", "{}", run_at=_soon(-1)))
    assert await client.store.next_wake(conn, ["sleep"], 0.5) is None
    assert -2 < await client.store.next_wake(conn, ["sleep"], 5) < 0


@pytest.mark.postgres
async def test_the_next_wake_steps_over_a_large_backlog(client, conn):
    """Index steps: no plan may read the tasks that are not due, or that wait for a token."""
    await client.store.publish_types(conn, [sleep_task.spec, limited_task.spec])
    await client.set_limit("service", rate=1, per=timedelta(hours=1))
    await conn.execute(
        "INSERT INTO fronta.tasks (type, state, priority, input, max_attempts, run_at)"
        " SELECT t, 'queued', g % 3, '{}', 1, now() + make_interval(secs => s * g)"
        " FROM (VALUES ('sleep', 1.0), ('limited', -1.0)) x(t, s), generate_series(1, 20000) g"
    )
    async with client.store.short() as tx:
        await client.store.claim(tx, ["limited"], "w", 30, 1)
        for _ in range(12):  # also with the generic plan of a prepared statement
            await client.store.next_wake(tx, ["sleep", "limited"], 0.01)
        before = await _rows_read(tx)
        await client.store.next_wake(tx, ["sleep", "limited"], 0.01)
        assert await _rows_read(tx) - before < 50


async def _rows_read(conn: psycopg.AsyncConnection) -> int:
    await conn.execute("SELECT pg_stat_force_next_flush()")
    await asyncio.sleep(0)
    cur = await conn.execute(
        "SELECT pg_stat_get_tuples_returned(oid) FROM pg_class"
        " WHERE relname = 'tasks_type_queue_idx'"
    )
    return (await cur.fetchone())[0]
