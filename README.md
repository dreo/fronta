# Fronta

```text
8888888888 8888888b.   .d88888b.  888b    888 88888888888     d8888
888        888   Y88b d88P" "Y88b 8888b   888     888        d88888
888        888    888 888     888 88888b  888     888       d88P888
8888888    888   d88P 888     888 888Y88b 888     888      d88P 888
888        8888888P"  888     888 888 Y88b888     888     d88P  888
888        888 T88b   888     888 888  Y88888     888    d88P   888
888        888  T88b  Y88b. .d88P 888   Y8888     888   d8888888888
888        888   T88b  "Y88888P"  888    Y888     888  d88P     888
```

Fronta is an **asyncio task queue for Python backed by PostgreSQL**: use it for background jobs
and sandboxed tools alongside a Postgres application; choose a more mature queue or workflow
platform when you need API stability or built-in orchestration.

**Alpha.** APIs and database schemas can change before 1.0; upgrades require stopping old
workers and clients. The alternatives below have longer production histories.

[Quick start](#quick-start) · [Comparison](#compare-the-options) · [Performance](#performance) ·
[Reference](REFERENCE.md)

## What it does

- **PostgreSQL or one SQLite file.** The SDK and workers connect directly to the database. No broker
  required. SQLite is for tests and for small applications on one machine.
- **Asyncio tasks or processes.** Run Python libraries in `async def` tasks, or arbitrary
  executables wrapped with `bubblewrap` on Linux.
- **Transactional enqueue.** Commit tasks and application writes in the same transaction.
- **Task controls.** Retries with backoff, timeouts, delayed runs, priorities, active-task
  deduplication and per-type/per-key concurrency limits.
- **Event feed.** Live task-state events with durable subscriptions and backfill. Acknowledge
  events and enqueue follow-up tasks in one transaction. Workflow logic is your code.
- **SQL and APIs.** Query state, progress, results and errors with SQL. Optional REST/MCP server
  and dashboard.

**Limits:** a task with `retries=0` (the default) starts at most once, so a lost worker can leave its
work undone; a task with retries can run more than once, so its external effects must tolerate that.
No built-in cron, rate limiting, workflow replay or task-output streaming. Queue traffic uses your database's
capacity. [Details](REFERENCE.md).

## Compare the options

Self-hosted setups, checked September 2026. Every option also needs workers; the service column
lists the infrastructure around them. PostgreSQL-only storage is not unique to Fronta.

| Option | Services | Python and tools | Workflows and live data | Maturity / best fit |
|---|---|---|---|---|
| **Fronta** | PostgreSQL; optional API server | Native asyncio handlers; Linux sandboxed executables | Transactional task-state feed and backfill; application owns orchestration | **Alpha**; Python/Postgres apps that want a queue and own their workflow logic |
| [Celery][celery] | Broker, commonly RabbitMQ or Redis; optional result backend | Python [process, thread or greenlet pools][celery-pools]; no standard asyncio pool | [Chains, groups and chords][celery-canvas]; periodic jobs and monitoring events | **Mature**; broad Python ecosystem, routing and worker-pool choices |
| [Hatchet][hatchet] | PostgreSQL + engine/API; [RabbitMQ optional, embedded mode available][hatchet-embedded] | Async/sync Python and other language SDKs | Durable workflows, DAGs, cron and [output streams][hatchet-streams] | **Established workflow platform**; orchestration supplied by the engine |
| [Windmill][windmill] | [PostgreSQL + server][windmill-hosting] | Multi-language scripts, including Python; configurable [nsjail sandbox][windmill-sandbox] | Flows, schedules, approvals and internal apps | **Established automation platform**; scripts, workflows and operator UIs together |
| [Procrastinate][procrastinate] | PostgreSQL | Sync and native async Python tasks | [Periodic jobs, locks and Django integration][procrastinate-features] | **Established queue**; a close alternative for Python/Postgres jobs |

For long-lived workflows with replay and signals, also consider [Temporal][temporal].

## Performance

Fronta batches database operations and runs async handlers concurrently. The checked-in
**0.5.0 benchmarks** report these three-run medians with durable commits, macOS clients and
PostgreSQL 18 in Docker, using eight workers unless noted:

| Workload | Tasks/s | What is timed |
|---|---:|---|
| No-op tasks, default settings | 7,244 | Drain a preloaded backlog |
| No-op tasks, concurrency 256 per worker | 32,887 | Drain a preloaded backlog |
| Live producers + acknowledged completion feed | 3,063 | Enqueue, execute and consume completions |
| 512 KiB inputs, four workers | 242 | Drain a preloaded backlog |

These measure queue overhead, not real application or sandbox throughput. A separate ten-minute
Linux run (i5-13500T, NVMe) completed 1.8 million tasks at **2,994.5/s including final drain**. The
[reports](benchmarks/RESULTS.md) include hardware, settings, missed throughput targets and
slowdowns under long transactions; [reproduce the workloads](benchmarks/README.md).

**We have not benchmarked Fronta against these alternatives under the same conditions.**
[Windmill's cross-engine benchmarks][workflow-benchmarks] use other workloads and omit Fronta.
Compare the same handler, durability, concurrency and hardware before choosing on speed.

## Quick start

Requires **Python 3.12+** and **PostgreSQL 16+** (18 recommended). Python workers run on Linux
and macOS; sandboxed process tasks require Linux. Windows is not supported.

Install the package (`pip install fronta` also works), then initialize the database schema:

```bash
uv add fronta
export FRONTA_DSN=postgresql://user:pass@localhost/app
uv run fronta db init   # creates the fronta schema; safe to repeat
```

The database must exist and the role must be able to create the schema. Define a task and its
worker:

```python
# tasks.py
import fronta
from pydantic import BaseModel

client = fronta.Client()  # reads FRONTA_DSN when it is first used


class Text(BaseModel):
    text: str


@fronta.task("word_count", input=Text)
async def word_count(ctx: fronta.Context, job: Text) -> dict[str, int]:
    await ctx.progress({"stage": "counting"})
    return {"words": len(job.text.split())}


worker = fronta.Worker(client, [word_count])
```

Run `uv run fronta worker tasks:worker` in one terminal. In another, with the same `FRONTA_DSN`,
run `uv run python enqueue.py`:

```python
# enqueue.py
import asyncio

from tasks import Text, client, word_count


async def main() -> None:
    async with client:
        task_id = await client.enqueue(
            word_count, Text(text="hello world"), retries=4, key="example", priority=5
        )
        print(task_id)


asyncio.run(main())
```

Read state, progress and result with `await client.get_task(task_id)`. In a service, open the
client at startup and close it at shutdown. A client belongs to one database and nothing in it is
global: use one client for each database. Inputs are Pydantic models; results are JSON.

`retries` belongs to the call, because the place that enqueues knows what a repetition costs. A task
starts at most `1 + retries` times; the default is 0. The task itself only says which errors are
final: it raises `fronta.NonRetryableError`. After a failure, `reason` says why the last attempt
ended (`error`, `timeout`, `worker_lost`, ...) and `await client.requeue(task_id)` starts the task
once more. [All reasons and retry rules](REFERENCE.md#retries-and-reasons).

Commit application writes and tasks together, or neither:

```python
async with client.transaction() as tx:  # Fronta commits at the end of the block
    await tx.conn.execute("INSERT INTO documents (body) VALUES (%s)", ("hello world",))
    await tx.enqueue(word_count, Text(text="hello world"))

await client.bind(conn).enqueue(word_count, Text(text="hello"))  # you commit your own `conn`
```

`bind` takes a psycopg `AsyncConnection`; [with SQLAlchemy](REFERENCE.md#transactions), pass its
driver connection.

For many tasks, use one call. It adds all of them in one commit, or none, and returns the ids in the
order of the inputs. `key` and `limit_key` can have one value for each input:

```python
texts = [Text(text="hello"), Text(text="world")]
ids = await client.enqueue_many(word_count, texts, key=["document:1", "document:2"])
```

Use `run_at=` with a timezone-aware datetime for scheduling. A `key`
deduplicates only while a task with that key is queued or running; it is not permanent
idempotency. Handlers must honor `asyncio.CancelledError` and, if you enqueue with retries, be safe
to run twice.

## Limits and pauses

A website permits 50 calls per second, and each customer 3 at the same time:

```python
@fronta.task("fetch", input=Page, limit="website", tags=["external"])
async def fetch(ctx, page: Page) -> None: ...


await client.set_limit("website", rate=50, running_per_key=3)  # once, e.g. at deployment
await client.enqueue(fetch, Page(url=url), limit_key=customer_id)
```

A limit belongs to the database, and several task types can share it. All workers together stay below
it. `running=` limits the tasks that run at once. The waiting tasks of one busy customer do not delay
the others. Until somebody sets the limit, its tasks wait, so a wrong name cannot overload the website;
`fronta limit list` shows it. `fronta limit set website --rate 20` changes the limit while tasks wait.

In an incident, `await client.pause(tag="external")` or `fronta pause --tag external` stops all task
types with this tag: after the call, no worker starts such a task. `resume` ends the pause.
[All rules](REFERENCE.md#limits-and-pauses).

## SQLite for tests and small applications

The same program runs on both databases; only the address changes. With `sqlite://`, a test needs no
server: the client has its own temporary database, and `until_idle=True` ends the worker when its
tasks are done.

```python
async def test_fetch():
    async with fronta.Client("sqlite://") as client:
        await client.init()
        await client.set_limit("website", rate=50)
        task_id = await client.enqueue(fetch, Page(url="https://example.com"))
        await fronta.Worker(client, [fetch]).run(until_idle=True)
        assert (await client.get_task(task_id)).state == "succeeded"
```

In production, `FRONTA_DSN=sqlite:///app.db` is a file that several worker processes on one machine can
share, also together with the tables of your application. It has no [event feed](#event-feed-and-workflows).
Use PostgreSQL for more than some hundred tasks per second or for a second machine.
[All rules](REFERENCE.md#sqlite).

## Sandboxed processes

Run an executable in any language. The worker defines the command; callers supply only data.
The process receives the input as JSON on stdin; other interfaces need a small adapter. This
example needs a Linux worker with `jq`, `bubblewrap` and unprivileged user namespaces. Add it to `tasks.py`, replacing the final worker declaration:

```python
uppercase = fronta.process_task(
    "uppercase",
    ["/usr/bin/jq", "-r", ".text | ascii_upcase"],
    input=Text,
    sandbox=fronta.Sandbox(memory=128 << 20, max_seconds=10),
)

worker = fronta.Worker(client, [word_count, uppercase])
```

Enqueue with `await client.enqueue(uppercase, Text(text="hello world"))`. The result contains
`exit_code`, `stdout`, `stderr` and `truncated`; here stdout is `"HELLO WORLD\n"`. Exit zero
succeeds; other exits count as errors, which `retries` repeats.

Without any setting, a process has no network, sees only the system paths that a program needs, can
write only to a private `/work`, `/tmp` and `/dev/shm`, and has limits for memory (2 GiB), CPU time
(one hour), processes (256), disk and output. Open single hosts by name:

```python
sandbox = fronta.Sandbox(network=["api.example.com:443", "*.example.org:443"])
```

The worker runs an HTTP proxy for the sandbox, and `HTTPS_PROXY` points to it. All other hosts are
closed, also private addresses behind a listed name. The error of the task then says why:
`exit code 1; example.net:443 is not on the network list`.

If systemd or the container gives the worker its own cgroup, the limits count for all processes of a
sandbox together; otherwise memory and CPU time count for each process. A sandbox shares the kernel
with the host: [what it does not protect against](REFERENCE.md#what-the-sandbox-does-not-do). Python
handlers run in the worker's event loop without this isolation, so keep blocking or heavy CPU work
out of them. [Sandbox contract and limits](REFERENCE.md#sandboxed-processes).

## Workflows

A workflow is a small class of yours. `client.run` opens one run of it: a state and the tasks that
belong together. Each time tasks of the run have finished, a worker calls `on_events`. The class then
decides: add tasks, retry some, or cancel the rest.

```python
# report.py
import asyncio

from fronta import Worker

from tasks import Text, client, word_count


class Report:
    async def on_events(self, run, events):
        for e in events:
            if e.state == "failed" and e.attempt < 5:
                await run.retry(e, delay=10 * e.attempt)
                continue
            run.state["left"] -= 1
            if e.state == "succeeded":
                run.state["words"] += e.result["words"]
        if run.state["left"] == 0:
            print("words:", run.state["words"])  # or enqueue the next task


async def main() -> None:
    async with client:
        async with client.run(Report(), "monday") as run:
            if not run.state:  # a second start of this program adds nothing
                run.state.update(left=2, words=0)
                for text in ("hello world", "one two three"):
                    await run.enqueue(word_count, Text(text=text))
        await Worker(client, [word_count], workflows=[Report()]).run()


asyncio.run(main())
```

The state, the new tasks and the retries commit together with the events, so each result counts once,
also after a crash. There is no replay of your code: the state is a small JSON document, and the class
is ordinary Python. [All rules](REFERENCE.md#workflow-runs).

The class can also decide about each start, for example for a maintenance window or a budget of the run
(`from fronta import RunAt, Stop`):

```python
    async def decide_start(self, run, task):
        if run.state["words"] > 10_000:
            return Stop("enough words")  # or RunAt(time); None starts the task
```

## Event feed and workflows

Tasks can enqueue children with `ctx.client.enqueue(...)`; those enqueues commit independently of
the parent's outcome. For branching, joining or reacting to completions, run a consumer. Workflow
rules and checkpoints stay in your code and your tables; Fronta does not replay workflow code
or provide durable steps.

This consumer chains **uppercase → word count**. Run `uv run python workflow.py` alongside the
Linux worker:

```python
# workflow.py
import asyncio

from tasks import Text, client, word_count


async def main() -> None:
    async with (
        client,
        client.subscribe(
            "count-uppercase", types=["uppercase"], states=["succeeded"], backfill=True
        ) as feed,
    ):
        async for batch in feed:
            for event in batch.events:
                source = await client.get_task(event.id)
                await batch.enqueue(word_count, Text(text=source.result["stdout"]))
            await batch.ack()  # child enqueues and acknowledgement commit together


asyncio.run(main())
```

`batch.run(workflow, id)` opens a [run](REFERENCE.md#workflow-runs) in the same transaction, so a workflow
can react to tasks that others started.

Without an ack, the batch rolls back and is delivered again. Reuse the subscription name across
restarts; several consumers can share it. `backfill=True` projects retained matching tasks into
a new subscription (a duration limits terminal history); interrupted backfills resume, and
startup waits for older transactions without pausing the queue. Delivery is at least once, and
live events can overlap backfill, so real side effects need idempotency.
[Feed guarantees, dedupe and backfill](REFERENCE.md#event-feed).

## Server

Install `fronta[server]`, set `FRONTA_SERVER_TOKEN`, and run `uv run fronta server`. It serves
the dashboard at `/` and REST under `/api/v1` on `127.0.0.1:8000`; with `fronta[mcp]` also MCP at `/mcp`.
The dashboard first says if the system is healthy, and if not, what blocks. REST and MCP require
`Authorization: Bearer <token>` and expose enqueue, lookup, listing, cancellation, limits,
pause/resume, requeue and statistics. [Endpoints, extras and reverse proxy setup](REFERENCE.md#server).

In a terminal, `fronta stats`, `fronta limit list` and `fronta task get ID` show the same.

## Operating

- **At most once or at least once: you choose.** With `retries=0` a task never starts twice; if its
  worker dies, it ends as `failed` with the reason `worker_lost`, which means "perhaps it ran". With
  retries, a lost worker can cause a duplicate: make external effects idempotent.
- **Retention.** Finished tasks and unacknowledged events expire after seven days by default.
  Keep transactions short and size retention for your workload.
- **Deployment.** Run workers under a supervisor that restarts them; configure everything with
  `FRONTA_*` variables. [Settings](REFERENCE.md#configuration) and
  [PostgreSQL configuration](REFERENCE.md#postgresql-configuration).
- **Upgrades.** No backward compatibility between releases and no migration of the schema: let the
  old workers finish, then start the new release on a new schema. [Procedure](REFERENCE.md#initialization-and-upgrades).
- **Changing a task's contract.** Workers route by name. For an incompatible change, use a new
  name such as `word_count_v2`, start its workers, switch producers, then drain the old name.
  Dedupe and concurrency limits are scoped by name, so their domains split.

## Development

```bash
uv sync --all-extras
make check       # lint, formatting, types, architecture and dependencies
make checkall    # also tests and the dependency audit
```

The tests start PostgreSQL 18 in Docker and remove it at the end. To use your own server, set
`FRONTA_TEST_DSN` to a role that can create databases; the tests create their own one there.

[Reference](REFERENCE.md) · [Changelog](CHANGELOG.md) · [Benchmarks](benchmarks/README.md) ·
[Public API](src/fronta/__init__.py). MIT licensed; the dashboard bundles Alpine.js
([notice](THIRD_PARTY_NOTICES.md)). Report vulnerabilities privately to the maintainer listed in
`pyproject.toml`.

[celery]: https://docs.celeryq.dev/en/stable/getting-started/introduction.html
[celery-pools]: https://docs.celeryq.dev/en/stable/userguide/concurrency/index.html
[celery-canvas]: https://docs.celeryq.dev/en/stable/userguide/canvas.html
[hatchet]: https://docs.hatchet.run/v1
[hatchet-embedded]: https://docs.hatchet.run/v1/embedded
[hatchet-streams]: https://docs.hatchet.run/v1/advanced-tasks/streaming
[windmill]: https://www.windmill.dev/docs/intro
[windmill-hosting]: https://www.windmill.dev/docs/advanced/self_host
[windmill-sandbox]: https://www.windmill.dev/docs/advanced/security_isolation
[procrastinate]: https://procrastinate.readthedocs.io/en/stable/howto/basics/tasks.html
[procrastinate-features]: https://procrastinate.readthedocs.io/en/stable/howto/advanced.html
[temporal]: https://docs.temporal.io/develop/python
[workflow-benchmarks]: https://www.windmill.dev/docs/misc/benchmarks/competitors
