"""Fronta and similar libraries: the same tasks on the same PostgreSQL server. See COMPARISON.md.

Everything is measured from outside and in the same way: a task notes when it began, and a worker
says how many it has begun. Each library runs in an environment of its own.
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, Self

import click

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine

WORKERS, CONCURRENCY = 4, 64
BACKLOG, BATCH = 150_000, 1_000
WARM_UP_S, SECONDS = 1.5, 5
STARTS = 40
MARK = "<!-- Below: written by compare.py -->"

type Begun = Callable[[float], Awaitable[None]]
"""What each task does. It gets the time of its enqueue."""


# --------------------------------------------------------- the libraries, with their own functions


class Library(Protocol):
    async def open(self, dsn: str, begun: Begun) -> None: ...
    async def init(self) -> None: ...
    async def enqueue(self, at: float) -> None: ...
    async def enqueue_many(self, count: int) -> None: ...
    async def work(self) -> None: ...


class Fronta:
    async def open(self, dsn: str, begun: Begun) -> None:
        self.fronta = fronta = import_module("fronta")
        self.model = model = import_module("pydantic").create_model("Job", at=(float, ...))

        async def job(_ctx: object, job: Any) -> None:  # noqa: ANN401  # the model
            await begun(job.at)

        os.environ["FRONTA_CONCURRENCY"] = str(CONCURRENCY)
        self.job = fronta.task("job", input=model, retries=1)(job)
        self.client = await fronta.Client(dsn).__aenter__()

    async def init(self) -> None:
        await self.client.init()

    async def enqueue(self, at: float) -> None:
        await self.client.enqueue(self.job, self.model(at=at))

    async def enqueue_many(self, count: int) -> None:
        await self.client.enqueue_many(self.job, [self.model(at=0)] * count)

    async def work(self) -> None:
        await self.fronta.Worker(self.client, [self.job]).run()


class Procrastinate:
    async def open(self, dsn: str, begun: Begun) -> None:
        procrastinate = import_module("procrastinate")
        connector = procrastinate.PsycopgConnector(conninfo=dsn, max_size=20)
        self.app = procrastinate.App(connector=connector)

        async def job(at: float) -> None:
            await begun(at)

        self.job = self.app.task(name="job")(job)
        await self.app.open_async()

    async def init(self) -> None:
        await self.app.schema_manager.apply_schema_async()

    async def enqueue(self, at: float) -> None:
        await self.job.defer_async(at=at)

    async def enqueue_many(self, count: int) -> None:
        await self.job.batch_defer_async(*[{"at": 0}] * count)

    async def work(self) -> None:
        await self.app.run_worker_async(concurrency=CONCURRENCY, install_signal_handlers=False)


class PgQueuer:
    async def open(self, dsn: str, begun: Begun) -> None:
        pgqueuer = import_module("pgqueuer")
        driver = pgqueuer.AsyncpgDriver(await import_module("asyncpg").connect(dsn))
        self.queries, self.app = pgqueuer.Queries(driver), pgqueuer.PgQueuer(driver)
        job_type = pgqueuer.Job

        async def job(job: Any) -> None:  # noqa: ANN401  # the type of the library, below
            await begun(float(job.payload))

        job.__annotations__["job"] = job_type
        self.app.entrypoint("job")(job)

    async def init(self) -> None:
        await self.queries.install()

    async def enqueue(self, at: float) -> None:
        await self.queries.enqueue("job", str(at).encode())

    async def enqueue_many(self, count: int) -> None:
        await self.queries.enqueue(["job"] * count, [b"0"] * count, [0] * count)

    async def work(self) -> None:
        # The largest batch that it permits with this number of tasks at once.
        await self.app.run(batch_size=CONCURRENCY // 2, max_concurrent_tasks=CONCURRENCY)


LIBRARIES: dict[str, type[Library]] = {
    "fronta": Fronta,
    "pgqueuer": PgQueuer,
    "procrastinate": Procrastinate,
}


# --------------------------------------------------------------------------------- one measurement


async def nothing(_at: float) -> None:
    pass


async def opened(name: str, dsn: str, begun: Begun = nothing) -> Library:
    library = LIBRARIES[name]()
    await library.open(dsn, begun)
    return library


async def pause(least: float, most: float) -> None:
    await asyncio.sleep(random.uniform(least, most))  # noqa: S311


async def work(name: str, dsn: str) -> None:
    """A worker process. It answers `ask` with the number of its tasks and with their delays."""
    count, delays = 0, []

    def say(answer: object) -> None:
        sys.stdout.write(json.dumps(answer) + "\n")
        sys.stdout.flush()

    async def begun(at: float) -> None:
        nonlocal count
        count += 1
        if at > 0:
            delays.append(time.time() - at)
        if at < 0:  # until somebody kills this process
            say([os.getpid(), time.time()])
            await asyncio.sleep(3600)

    library = await opened(name, dsn, begun)
    run = None
    while line := await asyncio.to_thread(sys.stdin.readline):
        run = run or asyncio.create_task(library.work())
        if run.done():
            run.result()
        if line == "ask\n":
            say([count, delays])


class Workers:
    def __init__(self, name: str, dsn: str) -> None:
        self.all = [
            subprocess.Popen(  # noqa: S603  # this program
                [sys.executable, __file__, "work", name, dsn],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            for _ in range(WORKERS)
        ]
        self.say("start")

    def say(self, word: str) -> None:
        for process in self.all:
            process.stdin.write(f"{word}\n")
            process.stdin.flush()

    def ask(self) -> tuple[int, list[float]]:
        self.say("ask")
        answers = [json.loads(process.stdout.readline()) for process in self.all]
        return sum(count for count, _ in answers), [one for _, some in answers for one in some]

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        for process in self.all:
            process.kill()
            process.wait()


async def start(name: str, dsn: str) -> dict[str, float]:
    library = await opened(name, dsn)
    with Workers(name, dsn) as workers:
        await asyncio.sleep(4)
        for _ in range(STARTS):
            await pause(0.05, 0.15)
            await library.enqueue(time.time())
        await asyncio.sleep(1)
        _, delays = workers.ask()
    if len(delays) != STARTS:
        msg = f"{len(delays)} of {STARTS} tasks began"
        raise RuntimeError(msg)
    return {
        "from the enqueue to the start, median ms": statistics.median(delays) * 1000,
        "from the enqueue to the start, 95% ms": statistics.quantiles(delays, n=20)[-1] * 1000,
    }


async def rate(name: str, dsn: str) -> dict[str, float]:
    library = await opened(name, dsn)
    began = time.perf_counter()
    for _ in range(BACKLOG // BATCH):
        await library.enqueue_many(BATCH)
    enqueued = BACKLOG / (time.perf_counter() - began)
    sql(dsn, "VACUUM ANALYZE")
    with Workers(name, dsn) as workers:
        while workers.ask()[0] == 0:
            await asyncio.sleep(0.05)
        await asyncio.sleep(WARM_UP_S)
        (before, _), since = workers.ask(), time.perf_counter()
        await asyncio.sleep(SECONDS)
        (after, _), until = workers.ask(), time.perf_counter()
    if after > BACKLOG * 0.95:
        msg = "the workers had too few tasks"
        raise RuntimeError(msg)
    return {
        "tasks per second": (after - before) / (until - since),
        f"enqueues per second, {BATCH:,} at once": enqueued,
    }


async def kill(name: str, dsn: str) -> dict[str, float]:
    library = await opened(name, dsn)
    with Workers(name, dsn) as workers:
        await asyncio.sleep(3)
        reads = {asyncio.create_task(asyncio.to_thread(p.stdout.readline)) for p in workers.all}
        await library.enqueue(-1)
        done, reads = await asyncio.wait(reads, return_when=asyncio.FIRST_COMPLETED)
        pid, _ = json.loads(done.pop().result())
        await pause(0, 5)
        next(process for process in workers.all if process.pid == pid).kill()
        killed = time.time()
        done, _ = await asyncio.wait(reads, timeout=120, return_when=asyncio.FIRST_COMPLETED)
        _, again = json.loads(done.pop().result())
    return {"from kill -9 to the next start, s": again - killed}


PARTS = {"start": start, "rate": rate, "kill": kill}


# ------------------------------------------------------------------------------------- all of them


def sql(dsn: str, statement: str) -> None:
    code = "import sys, psycopg; psycopg.connect(sys.argv[1], autocommit=True).execute(sys.argv[2])"
    python = os.environ["COMPARE_PYTHON"]
    subprocess.run([python, "-c", code, dsn, statement], check=True)  # noqa: S603


def measure(part: str, name: str, python: str, dsn: str) -> dict[str, float]:
    database = f"compare_{os.getpid()}"
    sql(dsn, f"CREATE DATABASE {database}")
    try:
        command = [python, __file__, part, name, f"{dsn.rpartition('/')[0]}/{database}"]
        out = subprocess.run(command, check=True, capture_output=True, text=True, timeout=300)  # noqa: S603
        return dict(json.loads(out.stdout))
    finally:
        sql(dsn, f"DROP DATABASE {database} WITH (FORCE)")


@click.command()
@click.argument("dsn")
@click.argument("pythons", nargs=-1, required=True, metavar="NAME=PYTHON...")
@click.option("--rounds", default=5, show_default=True)
@click.option("--part", "parts", multiple=True, type=click.Choice(PARTS), default=PARTS)
@click.option("--output", type=click.Path(path_type=Path), help="The file with the results.")
def main(
    dsn: str, pythons: tuple[str, ...], rounds: int, parts: tuple[str, ...], output: Path | None
) -> None:
    """Compare the libraries. NAME is fronta, pgqueuer or procrastinate."""
    of = dict(pair.split("=", 1) for pair in pythons)
    os.environ["COMPARE_PYTHON"] = of["fronta"]
    results: dict[str, dict[str, list[float]]] = {}
    for number in range(rounds):
        for part in parts:
            for name in random.sample(list(of), len(of)):
                if (part, name) == ("kill", "procrastinate"):
                    continue  # there it is work of the application
                for metric, value in measure(part, name, of[name], dsn).items():
                    results.setdefault(metric, {}).setdefault(name, []).append(value)
                    click.echo(f"{number + 1} {name}: {metric}: {value:,.4g}")
    code = "import sys; from importlib.metadata import version; print(version(sys.argv[1]))"
    names = {
        name: subprocess.check_output([python, "-c", code, name], text=True).strip()  # noqa: S603
        for name, python in of.items()
    }
    lines = [
        f"{datetime.now(UTC):%Y-%m-%d}, {rounds} rounds, {platform.platform()}",
        "",
        "| | " + " | ".join(f"{name} {number}" for name, number in names.items()) + " |",
        "| --- |" + " --- |" * len(names),
    ]
    for metric, values in results.items():
        cells = [
            f"{statistics.median(v):,.4g} ({min(v):,.4g} to {max(v):,.4g})" if v else ""
            for v in (values.get(name, []) for name in names)
        ]
        lines.append(f"| {metric} | {' | '.join(cells)} |")
    text = "\n".join(lines) + "\n"
    if output is None:
        click.echo(text)
    else:
        output.write_text(f"{output.read_text().partition(MARK)[0]}{MARK}\n\n{text}")


def run(coroutine: Coroutine[Any, Any, object]) -> None:
    """With uvloop where it is installed: PgQueuer brings it, and its own command uses it."""
    try:
        import_module("uvloop").run(coroutine)
    except ImportError:
        asyncio.run(coroutine)


async def one(part: Callable[[str, str], Awaitable[dict[str, float]]], name: str, dsn: str) -> None:
    await (await opened(name, dsn)).init()
    sys.stdout.write(json.dumps(await part(name, dsn)))
    sys.stdout.flush()
    os._exit(0)  # without the end of connections and threads that wait


if __name__ == "__main__":
    if sys.argv[1] in PARTS:
        run(one(PARTS[sys.argv[1]], *sys.argv[2:]))
    elif sys.argv[1] == "work":
        run(work(*sys.argv[2:]))
    else:
        main()
