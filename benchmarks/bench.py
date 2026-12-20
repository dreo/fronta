"""Measure Fronta on this machine and write `RESULTS.md`, which also has the commands.

Each measurement is a program of its own, with a new database and new worker processes. It uses the
installed package, so `--old` can be the Python of an environment with version 0.6.1. The programs
take turns: each round runs all measurements of a part, and every second round goes backwards.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import platform
import random
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

import click
import psycopg
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

import fronta

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator

    type Cell = dict[str, Any]
    type Metrics = dict[str, float]
    type Row = tuple[tuple[str, Any], ...]

NEW = hasattr(fronta, "Client")
QUICK = "--quick" in sys.argv or "BENCH_QUICK" in os.environ
"""Only to see that everything works: the numbers mean nothing."""
SECONDS = 0.4 if QUICK else 4
CLIENTS = 64
MANY = 1_000
HISTORY, WAITING = (10_000, 1_000) if QUICK else (1_000_000, 100_000)


# ---------------------------------------------------------------------- the application


class Job(BaseModel):
    sleep: float = 0


async def _noop(_ctx: fronta.Context, _job: Job) -> None:
    pass


async def _clock(_ctx: fronta.Context, job: Job) -> list[float]:
    began = time.time()
    await asyncio.sleep(job.sleep)
    return [began, time.time()]


async def _flaky(ctx: fronta.Context, job: Job) -> list[float]:
    if ctx.attempt == 1:
        raise RuntimeError
    return await _clock(ctx, job)


class Chain:
    """Each finished task adds the next one, so the same number of tasks always waits."""

    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        run.state["done"] = run.state.get("done", 0) + len(events)
        await run.enqueue_many(noop, [Job()] * len(events))


class Asked(Chain):
    async def decide_start(self, run: fronta.Run, task: fronta.TaskRow) -> None:
        pass


noop = fronta.task("noop", input=Job)(_noop)
clock = fronta.task("clock", input=Job)(_clock)
TASKS = {"noop": noop, "clock": clock}
WORKFLOWS = {"on_events": Chain(), "decide_start": Asked()}
if NEW:
    flaky = fronta.task("flaky", input=Job)(_flaky)
    limited = fronta.task("limited", input=Job, limit="bench")(_clock)
    limited_noop = fronta.task("limited_noop", input=Job, limit="bench")(_noop)
    TASKS |= {"flaky": flaky, "limited": limited, "limited_noop": limited_noop}


class OldClient:
    """What the comparison needs from version 0.6.1, with the names of today."""

    async def __aenter__(self) -> Self:
        await fronta.open_pool()
        return self

    async def __aexit__(self, *_: object) -> None:
        await fronta.close_pool()

    async def init(self) -> None:
        dsn = os.environ["FRONTA_DSN"]
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
            await fronta.store.init_schema(conn)

    async def enqueue(self, task: Any, job: Job) -> int:  # noqa: ANN401
        return await task.enqueue(job)

    async def enqueue_many(self, task: Any, jobs: list[Job]) -> None:  # noqa: ANN401
        async with await psycopg.AsyncConnection.connect(os.environ["FRONTA_DSN"]) as conn:
            await conn.execute(
                "INSERT INTO fronta.tasks (type, input, state, max_attempts, attempt_timeout_s,"
                " backoff_base_s, backoff_factor, backoff_cap_s)"
                " SELECT %s, %s, 'queued', 1, 3600, 1, 2, 60 FROM generate_series(1, %s)",
                (task.name, jobs[0].model_dump_json(), len(jobs)),
            )

    async def get_task(self, id: int) -> fronta.TaskRow:
        return await fronta.get_task(id)


def make_client() -> Any:  # noqa: ANN401
    return fronta.Client() if NEW else OldClient()


async def work(names: str) -> None:
    """A worker process. It answers each line with its CPU time, and ends with its input."""
    tasks = [TASKS[name] for name in names.split(",") if name in TASKS]
    flows = [WORKFLOWS[name] for name in names.split(",") if name in WORKFLOWS]
    worker = fronta.Worker(make_client(), tasks, workflows=flows) if NEW else fronta.Worker(tasks)
    run: asyncio.Task[int] | None = None
    while line := await asyncio.to_thread(sys.stdin.readline):
        if line == "start\n":
            run = asyncio.create_task(worker.run())
            started = asyncio.create_task(worker.started.wait())
            await asyncio.wait({run, started}, return_when=asyncio.FIRST_COMPLETED)
            if run.done():
                run.result()
        sys.stdout.write(f"{time.process_time()}\n")
        sys.stdout.flush()
    if run is not None:
        worker.request_shutdown()
        await run


# ---------------------------------------------------------------------- one measurement


class Workers:
    """Worker processes. They load everything first and work from `start()` on."""

    def __init__(self, count: int, names: str) -> None:
        self._all = [
            subprocess.Popen(  # noqa: S603  # this program
                [sys.executable, __file__, "worker", names],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            for _ in range(count)
        ]
        self.cpu_s()

    def cpu_s(self, word: str = "cpu") -> float:
        for process in self._all:
            process.stdin.write(f"{word}\n")
            process.stdin.flush()
        answers = [process.stdout.readline() for process in self._all]
        if "" in answers:
            msg = f"{answers.count('')} of {len(answers)} workers ended"
            raise RuntimeError(msg)
        return sum(map(float, answers))

    def start(self) -> None:
        self.cpu_s("start")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        for process in self._all:
            process.stdin.close()
        for process in self._all:
            process.wait(60)


class Bench:
    def __init__(self, cell: Cell, client: Any) -> None:  # noqa: ANN401
        self.cell, self.client = cell, client
        self.postgres = cell["database"] == "PostgreSQL"
        dsn = os.environ["FRONTA_DSN"]
        self.path = dsn.removeprefix("sqlite:///")
        self.db = (
            psycopg.connect(dsn, autocommit=True)
            if self.postgres
            else sqlite3.connect(self.path, isolation_level=None)
        )

    def commit_ms(self) -> float:
        """A small commit: mostly the wait for the disk."""
        self.db.execute("CREATE TABLE probe (n integer)")
        times = []
        for _ in range(21):
            began = time.perf_counter()
            self.db.execute("INSERT INTO probe VALUES (1)")
            times.append(time.perf_counter() - began)
        self.db.execute("DROP TABLE probe")
        return statistics.median(times) * 1000

    async def results(self, ids: list[int]) -> list[fronta.TaskRow]:
        async with asyncio.timeout(30):
            while True:
                rows = [await self.client.get_task(id) for id in ids]
                if all(row.result is not None for row in rows):
                    return rows
                await asyncio.sleep(0.1)


def latency(seconds: list[float]) -> Metrics:
    ms = [value * 1000 for value in seconds]
    return {
        "median ms": statistics.median(ms),
        "95% ms": statistics.quantiles(ms, n=20, method="inclusive")[-1],
        "max ms": max(ms),
    }


async def start(bench: Bench) -> dict[str, Metrics]:
    """From the line before the enqueue to the first line of the task, with pauses between."""
    client = bench.client
    ways: dict[str, Callable[[], Awaitable[int]]] = {
        "`client.enqueue`": lambda: client.enqueue(clock, Job())
    }
    if NEW:
        app: Any = (
            await psycopg.AsyncConnection.connect(os.environ["FRONTA_DSN"])
            if bench.postgres
            else sqlite3.connect(bench.path)
        )

        async def transaction() -> int:
            async with client.transaction() as tx:
                return await tx.enqueue(clock, Job())

        async def bound() -> int:
            id = await client.bind(app).enqueue(clock, Job())
            if inspect.isawaitable(commit := app.commit()):
                await commit
            return id

        ways |= {"`client.transaction`": transaction, "`client.bind`": bound}
    sent: dict[str, list[tuple[float, int]]] = {way: [] for way in ways}
    with Workers(bench.cell["workers"], "clock") as workers:
        workers.start()
        await asyncio.sleep(1)
        for _ in range(3 if QUICK else 30):
            for way, enqueue in ways.items():
                await asyncio.sleep(random.uniform(0.05, 0.15))  # noqa: S311
                began = time.time()
                sent[way].append((began, await enqueue()))
        measured = {}
        for way, pairs in sent.items():
            rows = await bench.results([id for _, id in pairs])
            measured[way] = latency(
                [row.result[0] - began for row, (began, _) in zip(rows, pairs, strict=True)]
            )
    return measured


async def react(bench: Bench) -> dict[str, Metrics]:
    """From the moment that a waiting task is due to its first line."""
    client = bench.client
    await client.set_limit("bench", running=1)
    retries, later, limits = [], [], []
    with Workers(4, "clock,flaky,limited") as workers:
        workers.start()
        await asyncio.sleep(1)
        for _ in range(2 if QUICK else 20):
            at = datetime.now(UTC) + timedelta(seconds=0.3)
            retries.append(await client.enqueue(flaky, Job(), retries=1))
            later.append(await client.enqueue(clock, Job(), run_at=at))
            limits += await client.enqueue_many(limited, [Job(sleep=0.1)] * 2)
            await asyncio.sleep(random.uniform(0.45, 0.55))  # noqa: S311
        due = {
            "a retry": await bench.results(retries),
            "`run_at`": await bench.results(later),
        }
        full = [row.result for row in await bench.results(limits)]
    return {
        **{
            kind: latency([row.result[0] - row.run_at.timestamp() for row in rows])
            for kind, rows in due.items()
        },
        "the end of a task at a full limit": latency(
            [second[0] - first[1] for first, second in zip(full[::2], full[1::2], strict=True)]
        ),
    }


async def _seed(bench: Bench) -> tuple[str, int]:
    """Returns what the workers need, and the last task that is not measured."""
    client, kind, history = bench.client, bench.cell.get("with", ""), 0
    if "table" in bench.cell and bench.cell["table"] != "empty":
        history = HISTORY
        bench.db.execute(
            "INSERT INTO fronta.tasks (type, input, state, max_attempts, attempt, finished_at)"
            " SELECT 'noop', '{\"sleep\": 0}', 'succeeded', 1, 1, now()"
            " FROM generate_series(1, %s)",
            (HISTORY,),
        )
    if kind in WORKFLOWS:
        for number in range(50):
            async with client.run(WORKFLOWS[kind], str(number)) as run:
                await run.enqueue_many(noop, [Job()] * 40)
        return f"noop,{kind}", history
    count = int(SECONDS * (30_000 if bench.postgres else 5_000))
    jobs = [Job()] * (count + (WAITING if history else 0))
    if kind in {"", "nothing"}:
        await client.enqueue_many(noop, jobs)
        return "noop", history
    numbers = {"running": 10**6, "running_per_key": 10**6, "rate": 10**6}
    await client.set_limit("bench", **{kind: numbers[kind]})
    keys = [f"key {number % 100}" for number in range(len(jobs))]
    await client.enqueue_many(
        limited_noop, jobs, limit_key=keys if kind == "running_per_key" else None
    )
    return "limited_noop", history


async def rate(bench: Bench) -> dict[str, Metrics]:
    """Finished tasks per second, from the moment that all workers have started."""
    names, before = await _seed(bench)
    tasks, second, now = "fronta_tasks", "finished_at", time.time
    if bench.postgres:
        tasks, second = "fronta.tasks", "extract(epoch FROM finished_at)::float8"
        bench.db.execute(f"VACUUM ANALYZE {tasks}")

        def now() -> float:
            clock = "SELECT extract(epoch FROM clock_timestamp())::float8"
            return bench.db.execute(clock).fetchone()[0]

    with Workers(bench.cell.get("workers", 4), names) as workers:
        ready = now()
        workers.start()
        begins = now()
        await asyncio.sleep(SECONDS)
    count, last = bench.db.execute(
        f"SELECT count(*), max({second}) FROM {tasks} WHERE id > {before}"  # noqa: S608
        f" AND {second} BETWEEN {begins} AND {begins + SECONDS}"
    ).fetchone()
    if count == 0 or last - begins < SECONDS / 4:
        msg = f"too few tasks: {count}"
        raise RuntimeError(msg)
    return {"": {"tasks/s": count / (last - begins), "s until all work": begins - ready}}


async def _repeat(call: Callable[[], Awaitable[object]], at_once: int = 1) -> float:
    """Calls per second."""
    began, count = time.perf_counter(), 0
    ends = began + SECONDS / 2

    async def loop() -> None:
        nonlocal count
        while time.perf_counter() < ends:
            await call()
            count += 1

    await asyncio.gather(*(loop() for _ in range(at_once)))
    return count / (time.perf_counter() - began)


async def enqueue(bench: Bench) -> dict[str, Metrics]:
    client = bench.client
    one = await _repeat(lambda: client.enqueue(noop, Job()))
    some = await _repeat(lambda: client.enqueue(noop, Job()), CLIENTS)
    many = await _repeat(lambda: client.enqueue_many(noop, [Job()] * MANY))
    return {
        "one after another": {"tasks/s": one},
        f"{CLIENTS} at the same time": {"tasks/s": some},
        f"`enqueue_many` with {MANY:,}": {"tasks/s": many * MANY},
    }


async def feed(bench: Bench) -> dict[str, Metrics]:
    """One consumer: take a batch, acknowledge it."""
    client, measured = bench.client, {}
    for size, total in ((256, 100_000), (1, 5_000)):
        name, count = f"batch_{size}", 0
        async with client.subscribe(name, states=["queued"], batch_size=size) as batches:
            await client.enqueue_many(noop, [Job()] * total)
            began = time.perf_counter()
            while count < total and time.perf_counter() < began + SECONDS / 2:
                batch = await anext(batches)
                count += len(batch.events)
                await batch.ack()
            measured[f"`batch_size={size}`"] = {"events/s": count / (time.perf_counter() - began)}
        await client.unsubscribe(name)
    return measured


async def idle(bench: Bench) -> dict[str, Metrics]:
    count = bench.cell["workers"]

    def state(workers: Workers) -> dict[str, float]:
        now = {"CPU of one worker, % of a core": workers.cpu_s() * 100 / count}
        if bench.postgres:
            (now["statements/s of all"],) = bench.db.execute(
                "SELECT xact_commit + xact_rollback FROM pg_stat_database"
                " WHERE datname = current_database()"
            ).fetchone()
        if bench.postgres and (container := os.environ.get("BENCH_CONTAINER")):
            stat = subprocess.run(  # noqa: S603
                ["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"],  # noqa: S607
                capture_output=True,
                check=True,
                text=True,
            ).stdout
            now["CPU of the server, % of a core"] = int(stat.split()[1]) / 1e6 * 100
        return now

    with Workers(count, "noop") as workers:
        workers.start()
        await asyncio.sleep(3)
        began, before = time.perf_counter(), state(workers)
        await asyncio.sleep(SECONDS * 2.5)
        after = state(workers)
        passed = time.perf_counter() - began
    return {"": {name: (after[name] - before[name]) / passed for name in before}}


async def measure(cell: Cell) -> None:
    async with make_client() as client:
        await client.init()
        bench = Bench(cell, client)
        commit_ms = bench.commit_ms()
        measured = await MEASUREMENTS[cell["part"]](bench)
    sys.stdout.write(json.dumps({"commit_ms": commit_ms, "measured": measured}))


# ---------------------------------------------------------------------- the whole run

MEASUREMENTS = {
    "start": start,
    "react": react,
    "rate": rate,
    "enqueue": enqueue,
    "limits": rate,
    "runs": rate,
    "feed": feed,
    "idle": idle,
}
TITLES = {
    "start": "From the enqueue to the start, on an idle system",
    "react": "From the moment a waiting task is due to its start, with 4 workers",
    "rate": "Tasks without work per second",
    "enqueue": "Enqueues per second, from one process",
    "limits": "Cost of a limit that is never full: 4 workers, concurrency 64",
    "runs": "Tasks of 50 workflow runs per second: 4 workers, concurrency 64",
    "feed": "Events per second, with one consumer",
    "idle": "Cost of idle workers",
}
OLD, NOW = "0.6.1", "this one"
MARK = "<!-- Below: written by bench.py -->"


def cells(part: str, databases: list[str], *, old: bool) -> Iterator[Cell]:
    """Those of the two versions follow each other, so each pair has the same state of the host."""
    counts = (1,) if QUICK else (1, 4, 16)
    variants = [
        {"database": database, "version": version}
        for database in databases
        for version in ([NOW, OLD] if old and database == "PostgreSQL" else [NOW])
    ]
    match part:
        case "start":
            for workers in counts:
                yield from ({**each, "workers": workers} for each in variants)
        case "idle":
            for workers in {counts[0], counts[-1]}:
                yield from ({**each, "workers": workers} for each in variants)
        case "rate":
            for workers in counts:
                for concurrency in (10, 64):
                    size = {"workers": workers, "concurrency": concurrency, "table": "empty"}
                    yield from ({**each, **size} for each in variants)
                if "PostgreSQL" in databases:
                    size["table"] = f"{HISTORY:,} finished, {WAITING:,} waiting"
                    yield {"database": "PostgreSQL", "version": NOW, **size}
        case "limits" | "runs":
            kinds = ["nothing", "running", "running_per_key", "rate"]
            for kind in kinds if part == "limits" else ["nothing", *WORKFLOWS]:
                yield from ({"database": each, "with": kind} for each in databases)
        case _:
            yield from ({"database": each} for each in databases)


@contextlib.contextmanager
def new_database(cell: Cell, dsn: str | None, folder: Path) -> Iterator[str]:
    name = f"fronta_bench_{uuid4().hex[:12]}"
    if cell["database"] == "SQLite":
        with tempfile.TemporaryDirectory(dir=folder, prefix=name) as place:
            yield f"sqlite:///{place}/bench.db"
        return
    with psycopg.connect(dsn, autocommit=True) as server:
        server.execute(f"CREATE DATABASE {name}")
        try:
            yield make_conninfo(dsn, dbname=name)
        finally:
            server.execute(f"DROP DATABASE {name} WITH (FORCE)")


def run_cell(part: str, cell: Cell, python: str, dsn: str) -> Cell:
    """The result has the state of the host. On an error it has only the message."""
    env = {name: value for name, value in os.environ.items() if not name.startswith("FRONTA_")}
    concurrency = 64 if part in {"limits", "runs"} else cell.get("concurrency", 10)
    env |= {
        "FRONTA_DSN": dsn,
        "FRONTA_CONCURRENCY": str(concurrency),
        "FRONTA_BACKOFF_S": "0.3",
    }
    load = os.getloadavg()[0]
    try:
        done = subprocess.run(  # noqa: S603  # this program
            [python, __file__, "cell", json.dumps({"part": part, **cell})],
            env=env,
            capture_output=True,
            check=True,
            text=True,
            timeout=180,
        )
    except subprocess.TimeoutExpired:
        return {"error": "no end after 180 s"}
    except subprocess.CalledProcessError as exc:
        click.echo(exc.stderr, err=True)
        return {"error": (exc.stderr.strip() or "no message").splitlines()[-1]}
    result = json.loads(done.stdout)
    return {
        "measured": result["measured"],
        "host": {"commit ms": result["commit_ms"], "max load": load},
    }


def group(done: list[tuple[Cell, Cell]]) -> dict[Row, dict[str, list[float]]]:
    """The values of all rounds for each row of the table."""
    rows: dict[Row, dict[str, list[float]]] = {}
    for cell, result in done:
        for label, metrics in result.get("measured", {}).items():
            row = rows.setdefault((*cell.items(), *([("", label)] if label else [])), {})
            for name, value in (metrics | result["host"]).items():
                row.setdefault(name, []).append(value)
    return rows


def show(name: str, values: list[float]) -> str:
    texts = [
        f"{value:,.0f}" if value >= 100 else f"{value:.3g}"  # noqa: PLR2004
        for value in (statistics.median(values), min(values), max(values))
    ]
    if name.startswith("max"):
        return texts[2]
    return texts[0] if len(values) == 1 else "{} ({} to {})".format(*texts)


def line(texts: Iterable[object]) -> str:
    return f"| {' | '.join(map(str, texts))} |"


def table(title: str, done: list[tuple[Cell, Cell]]) -> list[str]:
    rows = group(done)
    names = list(dict.fromkeys(name for metrics in rows.values() for name in metrics))
    lines = [f"## {title}", ""]
    for row, metrics in sorted(rows.items(), key=lambda item: item[0][0]):  # by database
        if len(lines) == 2:  # noqa: PLR2004  # the head
            head = [key for key, _ in row] + names
            lines += [line(head), line("---" for _ in head)]
        values = [show(name, metrics[name]) if name in metrics else "" for name in names]
        lines.append(line([value for _, value in row] + values))
    errors = [f"- {cell}: `{result['error']}`" for cell, result in done if "error" in result]
    return [*lines, "", *errors, ""]


def comparison(results: dict[str, list[tuple[Cell, Cell]]]) -> list[str]:
    head = ["", "", "", OLD, NOW, f"{NOW} / {OLD}"]
    lines = [f"## Version {OLD} and {NOW}, on PostgreSQL", "", line(head), line(["---"] * 6)]
    for part, done in results.items():
        rows = group(done)
        for row, old in rows.items():
            new = rows.get(tuple((key, NOW if value == OLD else value) for key, value in row))
            if ("version", OLD) not in row or new is None:
                continue
            size = ", ".join(f"{key} {value}" for key, value in row[2:] if key)
            for name in old:
                if name.startswith("max") or name == "commit ms":
                    continue
                times = statistics.median(new[name]) / statistics.median(old[name])
                values = [show(name, old[name]), show(name, new[name]), f"{times:.2f}"]
                lines.append(line([part, size, name, *values]))
    return [*lines, ""] if len(lines) > 4 else []  # noqa: PLR2004  # more than the head


def machine(dsn: str | None) -> list[str]:
    cpu = platform.processor() or platform.machine()
    with contextlib.suppress(OSError):
        lines = Path("/proc/cpuinfo").read_text().splitlines()
        cpu = next(line.split(":")[1].strip() for line in lines if line.startswith("model name"))
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    commit = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],  # noqa: S607
        cwd=Path(__file__).parent,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    lines = [
        f"- Fronta {version('fronta')}, commit {commit or 'unknown'}",
        f"- {cpu}, {os.cpu_count()} threads, {memory:.0f} GiB, {platform.platform()}",
        f"- Python {platform.python_version()}, psycopg {psycopg.__version__},"
        f" SQLite {sqlite3.sqlite_version}",
    ]
    if dsn is not None:
        with psycopg.connect(dsn) as server:
            names = ("server_version", "shared_buffers", "max_wal_size", "fsync")
            names += ("synchronous_commit",)
            values = [server.execute(f"SHOW {name}").fetchone()[0] for name in names]
        pairs = [f"`{name} = {value}`" for name, value in zip(names, values, strict=True)]
        lines.append(f"- PostgreSQL {values[0]} on the same machine, {', '.join(pairs[1:])}")
    return lines


@click.command()
@click.option("--dsn", envvar="BENCH_DSN", help="A PostgreSQL server; it gets new databases.")
@click.option("--old", help="The Python of an environment with version 0.6.1.")
@click.option("--container", help="The Docker container of the server, for its CPU time.")
@click.option("--part", "parts", multiple=True, type=click.Choice(list(MEASUREMENTS)))
@click.option("--rounds", default=3, show_default=True)
@click.option("--folder", type=click.Path(path_type=Path, exists=True), default=Path.cwd)
@click.option("--output", type=click.Path(path_type=Path), help="RESULTS.md: replaces its numbers.")
@click.option("--quick", is_flag=True, help="Only to see that everything works.")
def main(  # noqa: PLR0913  # one for each option
    *,
    dsn: str | None,
    old: str | None,
    container: str | None,
    parts: tuple[str, ...],
    rounds: int,
    folder: Path,
    output: Path | None,
    quick: bool,
) -> None:
    """Measure Fronta on this machine. RESULTS.md says how."""
    os.environ |= {"BENCH_QUICK": "1"} if quick else {}
    os.environ |= {"BENCH_CONTAINER": container} if container else {}
    databases = ["PostgreSQL", "SQLite"] if dsn else ["SQLite"]
    began, results = datetime.now(UTC), {}
    for part in parts or TITLES:
        todo, done = list(cells(part, databases, old=old is not None)), []
        results[part] = done
        for number in range(rounds):
            for cell in reversed(todo) if number % 2 else todo:
                python = old if cell.get("version") == OLD else sys.executable
                with new_database(cell, dsn, folder) as place:
                    done.append((cell, run_cell(part, cell, python, place)))
                click.echo(f"{part} {cell} {done[-1][1]}", err=True)
        minutes = (datetime.now(UTC) - began).total_seconds() / 60
        lines = [f"{began:%Y-%m-%d}, {minutes:.0f} minutes, {rounds} rounds.", "", *machine(dsn)]
        lines += ["", *comparison(results)]
        for each, measured in results.items():
            lines += table(TITLES[each], measured)
        if output is not None:  # after each part, so that an abort does not lose everything
            above = output.read_text().split(MARK)[0] if output.exists() else ""
            output.write_text("\n".join([above + MARK, "", *lines]))
    if output is None:
        click.echo("\n".join(lines))
    sys.exit(any("error" in result for done in results.values() for _, result in done))


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["worker", names]:
            asyncio.run(work(names))
        case ["cell", cell]:
            asyncio.run(measure(json.loads(cell)))
        case _:
            main()
