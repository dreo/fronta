"""Workers start scheduled tasks and the tasks of a rate on time, without polling."""

import asyncio
import time
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from fronta import Client, State, Worker, task
from fronta import worker as worker_module
from fronta.model import NewTask
from tests.conftest import running_all, wait_until
from tests.workers import In, limited_task, sleep_task


@pytest.fixture
def no_looks(monkeypatch):
    """A worker wakes up only for a hint or for a time that it knows."""
    monkeypatch.setattr(worker_module, "_FIRST_LOOK_S", 60)
    monkeypatch.setattr(worker_module, "LOOK_S", 60)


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


async def test_the_next_wake_sees_what_became_due_during_the_claim(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.store.enqueue(conn, NewTask("sleep", "{}", run_at=_soon(-1)))
    assert await client.store.next_wake(conn, ["sleep"], 0.5) is None
    assert -2 < await client.store.next_wake(conn, ["sleep"], 5) < 0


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
