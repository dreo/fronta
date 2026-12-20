"""However an attempt stops, a task starts at most `1 + retries` times, plus once for each requeue.

Real `fronta worker` processes are killed, stopped, stalled and cut off the database while they run
handlers of every kind. The handler writes each start to a file, so the database is not its own
witness.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import random
import signal
import subprocess
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from fronta import Client, Context, NonRetryableError, Reason, State, Worker, task
from tests.conftest import spawn_worker, wait_until, worker_env
from tests.sqlite_conn import SqliteConn

ENV = {  # short times: every way to stop must fit into one test
    "FRONTA_CONCURRENCY": "20",
    "FRONTA_LEASE_S": "2",
    "FRONTA_HEARTBEAT_S": "0.6",
    "FRONTA_GRACE_S": "0.3",
    "FRONTA_KILL_TIMEOUT_S": "0.5",
    "FRONTA_ATTEMPT_TIMEOUT_S": "1.5",
    "FRONTA_BACKOFF_S": "0.05",
}
OWN_REASON = {  # how a handler ends if nobody disturbs it; None: the task succeeds
    "return": None,
    "fail": Reason.ERROR,
    "fail_twice": Reason.ERROR,
    "final": Reason.NON_RETRYABLE,
    "invalid": Reason.INVALID_RESULT,
    "hang": Reason.TIMEOUT,
    "late": Reason.TIMEOUT,
    "stubborn": Reason.TIMEOUT,
    "block": Reason.WORKER_LOST,
}
FATAL = ("stubborn", "block")  # these handlers end their worker with the exit status 70
STOPS = ("kill", "term", "term twice", "stall", "cut")


class Job(BaseModel):
    kind: str
    work_s: float = 0.0


@task("recorded", input=Job)
async def recorded(ctx: Context[Any], job: Job) -> Any:
    with Path(os.environ["STARTS"]).open("a") as log:  # one short line
        log.write(f"{ctx.task_id} {ctx.attempt} {os.getpid()}\n")
    await asyncio.sleep(job.work_s)
    if job.kind == "block":
        time.sleep(10)  # the watchdog must end this process
    while job.kind in ("hang", "late", "stubborn"):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            if job.kind == "hang":
                raise
            if job.kind == "late":
                return "a result after the stop"
    if job.kind == "fail" or (job.kind == "fail_twice" and ctx.attempt <= 2):
        raise RuntimeError(job.kind)
    if job.kind == "final":
        raise NonRetryableError(job.kind)
    return object() if job.kind == "invalid" else ctx.attempt


worker = Worker(Client(), [recorded])


class Fleet:
    """Worker processes that a supervisor would restart."""

    def __init__(self, settings, starts: Path) -> None:
        self.env = worker_env(settings, **ENV, STARTS=str(starts))
        self.starts = starts
        self.exits: Counter[int] = Counter()
        self.procs = [self._spawn() for _ in range(3)]

    def _spawn(self) -> subprocess.Popen[bytes]:
        return spawn_worker("tests.test_starts:worker", self.env, stderr=subprocess.DEVNULL)

    def restart(self) -> None:
        for i, proc in enumerate(self.procs):
            if proc.poll() is not None:
                self.exits[proc.returncode] += 1
                self.procs[i] = self._spawn()

    def busy(self) -> list[subprocess.Popen[bytes]]:
        """The workers that have started a task."""
        pids = {line.split()[2] for line in self.starts.read_text().splitlines()}
        return [p for p in self.procs if p.poll() is None and str(p.pid) in pids]

    def close(self) -> None:
        for proc in self.procs:
            proc.kill()
            proc.wait(timeout=10)


async def stop(how: str, proc: subprocess.Popen[bytes], conn, rng: random.Random) -> None:
    if how == "kill":
        proc.kill()
    elif how == "term":
        proc.terminate()
    elif how == "term twice":
        proc.terminate()
        await asyncio.sleep(rng.choice([0.01, 0.2]))
        proc.terminate()
    elif how == "stall":  # longer than the lease: another worker takes over
        proc.send_signal(signal.SIGSTOP)
        await asyncio.sleep(3)
        proc.send_signal(signal.SIGCONT)
    elif isinstance(conn, SqliteConn):  # the application writes for longer than the lease
        async with conn.transaction():
            await asyncio.sleep(2.5)
    elif how == "cut":  # connections in the middle of a statement first: claims and completions
        for _ in range(10):
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND application_name LIKE 'fronta-%'"
                " ORDER BY state = 'active' DESC, random() LIMIT 3"
            )
            await asyncio.sleep(0.05)


async def record_events(client, conn) -> None:
    if not isinstance(conn, SqliteConn):
        async with client.subscribe("all", states=list(State)):
            return
    await conn.execute(
        "CREATE TABLE fronta.events (seq INTEGER PRIMARY KEY, task_id, state, attempt, reason)"
    )
    log = (
        " BEGIN INSERT INTO fronta.events VALUES"
        " (NULL, new.id, new.state, new.attempt, new.reason); END"
    )
    await conn.execute("CREATE TRIGGER new_task AFTER INSERT ON fronta.tasks" + log)
    await conn.execute(
        "CREATE TRIGGER move AFTER UPDATE OF state ON fronta.tasks"
        " WHEN new.state <> old.state" + log
    )


async def check(conn, jobs, starts: Path, requeued: set[int]) -> None:
    """Compare the starts in the file with the rows and with the events."""
    started = defaultdict(list)
    for line in starts.read_text().splitlines():
        task_id, attempt, _pid = map(int, line.split())
        started[task_id].append(attempt)
    events = defaultdict(list)
    cur = await conn.execute(
        "SELECT task_id, state, attempt, reason FROM fronta.events ORDER BY seq"
    )
    for task_id, *event in await cur.fetchall():
        events[task_id].append(tuple(event))
    cur = await conn.execute("SELECT id, state, attempt, reason, result FROM fronta.tasks")
    rows = await cur.fetchall()
    assert {row[0] for row in rows} == jobs.keys()
    for task_id, state, attempt, reason, result in rows:
        kind, retries = jobs[task_id]
        history = f"{kind=} {retries=} {started[task_id]=} {events[task_id]=}"
        limit = 1 + retries + (task_id in requeued)
        assert attempt <= limit, history
        assert len(set(started[task_id])) == len(started[task_id]) <= attempt, history
        assert max(started[task_id], default=0) <= attempt, history
        assert events[task_id][-1] == (state, attempt, reason), history
        if state == State.SUCCEEDED:
            assert reason is None, history
            assert str(result) == str(attempt), history  # not the result of a lost attempt
            assert kind == "return" or (kind == "fail_twice" and attempt > 2), history
        else:
            assert state == State.FAILED, history
            assert reason in (OWN_REASON[kind], Reason.SHUTDOWN, Reason.WORKER_LOST), history
            if reason not in (Reason.NON_RETRYABLE, Reason.INVALID_RESULT):
                assert attempt == limit or task_id in requeued, history  # every retry was used
        for before, after in itertools.pairwise(events[task_id]):
            ended = before[0] == State.RUNNING and after[1] == before[1]
            if ended and before[1] not in started[task_id]:  # only a lost worker leaves a doubt
                assert after[2] == Reason.WORKER_LOST, history


async def test_no_stop_starts_a_task_more_often_than_allowed(client, conn, settings, tmp_path):
    rng = random.Random(4)  # noqa: S311  # repeatable choices; the timing is not
    starts = tmp_path / "starts"
    starts.touch()
    jobs: dict[int, tuple[str, int]] = {}

    async def add(kind: str, retries: int) -> None:
        job = Job(kind=kind, work_s=rng.choice([0, 0, 0.02, 0.3]))
        while True:
            try:
                jobs[await client.enqueue(recorded, job, retries=retries)] = (kind, retries)
            except client.store.TEMPORARY_ERRORS:  # a cut connection of this client
                continue
            return

    async def finished() -> bool:
        fleet.restart()
        cur = await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE state IN ('queued', 'running')"
        )
        return (await cur.fetchone())[0] == 0

    await record_events(client, conn)
    common = [k for k in OWN_REASON if k not in FATAL] + ["return"] * 5
    stops = [*STOPS, *STOPS, *STOPS]
    rng.shuffle(stops)
    fleet = Fleet(settings, starts)
    try:
        for kind, retries in itertools.product(OWN_REASON, (0, 1, 3)):
            await add(kind, retries if kind not in FATAL else min(retries, 1))
        for how in stops:
            for _ in range(25):
                await add(rng.choice(common), rng.choice([0, 0, 1, 3]))
            while not (busy := fleet.busy()):
                fleet.restart()
                await asyncio.sleep(0.05)
            await asyncio.sleep(rng.uniform(0, 0.2))
            await stop(how, rng.choice(busy), conn, rng)
        await wait_until(finished, timeout=90)
        await check(conn, jobs, starts, set())

        failed = {t.id for t in await client.list_tasks(state=State.FAILED, limit=10_000)}
        assert {jobs[i][0] for i in failed} >= {k for k, r in OWN_REASON.items() if r}
        for task_id in failed:
            await client.requeue(task_id)
        await wait_until(finished, timeout=90)
        await check(conn, jobs, starts, failed)
        cur = await conn.execute("SELECT DISTINCT task_id, reason FROM fronta.events")
        seen = {(jobs[task_id][0], reason) for task_id, reason in await cur.fetchall()}
        assert not {(k, r) for k, r in OWN_REASON.items() if k not in FATAL} - seen
    finally:
        fleet.close()
    assert fleet.exits[-signal.SIGKILL] >= 1
    assert fleet.exits[70] >= 1
