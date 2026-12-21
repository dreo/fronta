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

Fronta is a task queue for Python applications with asyncio. The application puts tasks into its own
database, PostgreSQL or one SQLite file, and worker processes run them. No broker and no other service
is necessary.

- A task is an `async def` function, or any program in a [sandbox](#programs-in-a-sandbox).
- Tasks and your own data commit in one transaction.
- Limits count over all workers: starts per second, tasks at once, tasks at once for each customer.
- A [workflow](#workflows) is a small class of yours that decides what comes after each task.
- Your tests run the same code without a server.

**Do not use it if you need** one of these:

- An API that stays the same. Fronta is **alpha**: a release can change the API and the tables, and it
  takes over no tasks from the database of the release before. [Celery][celery] and
  [Procrastinate][procrastinate] (also on PostgreSQL) are mature.
- Periodic tasks (cron), or long functions that go on in the middle after a crash. Look at
  [Temporal][temporal], [Hatchet][hatchet] or [Windmill][windmill].
- Windows. Fronta needs Python 3.12 or later on Linux or macOS, and Linux for the sandbox.

## A first task

This needs no server. Install Fronta with `pip install fronta`, copy this file, and run
`python words.py`. It prints `{'words': 2}`.

```python
# words.py
import asyncio

import fronta
from pydantic import BaseModel

client = fronta.Client("sqlite:///words.db")  # a file in the current directory


class Text(BaseModel):
    text: str


@fronta.task("word_count", input=Text)
async def word_count(ctx: fronta.Context, job: Text) -> dict[str, int]:
    return {"words": len(job.text.split())}


worker = fronta.Worker(client, [word_count])


async def main() -> None:
    async with client:
        await client.init()  # creates the tables; you can repeat it
        task_id = await client.enqueue(word_count, Text(text="hello world"))
        await worker.run(until_idle=True)  # for examples and tests: ends when no task is left
        print((await client.get_task(task_id)).result)


if __name__ == "__main__":
    asyncio.run(main())
```

The input of a task is a Pydantic model, the result is JSON. `ctx` has the `task_id`, the `attempt` (1 for the
first), a `log`, and the `client` of the worker: use this one in a task, for your own SQL and for new tasks. What
the task stores with `await ctx.progress({"page": 3})`, others can read while it runs.

## The same on PostgreSQL

Change one line in `words.py`. The client then reads its address from `FRONTA_DSN`:

```python
client = fronta.Client()
```

In production, the workers are processes of their own. With a SQLite file this works too, on one machine:

```bash
export FRONTA_DSN=postgresql://user:password@localhost/app  # PostgreSQL 16 or later
fronta db init              # once for each database, in place of client.init()
fronta worker words:worker  # in a second terminal; as many as you want, also on other machines
fronta stats                # what runs, what waits and why
```

The worker has the address from its client; the other commands need `FRONTA_DSN` or `--dsn`, also for SQLite
(`sqlite:///words.db`). The application only enqueues. It opens the client at its start and closes it at its end:

```python
# app.py
import asyncio

from words import Text, client, word_count


async def main() -> None:
    async with client:
        task_id = await client.enqueue(word_count, Text(text="one two three"))
        while (task := await client.get_task(task_id)).state in ("queued", "running"):
            await asyncio.sleep(0.1)
        print(task.state, task.result, task.error)


asyncio.run(main())
```

To react to the end of tasks without asking for each one, use a [workflow](#workflows) or the
[event feed](#event-feed).

## Test your application

`sqlite://` is a temporary database of this client:

```python
# test_words.py (with pytest-asyncio and asyncio_mode = "auto")
import fronta

from words import Text, word_count


async def test_word_count() -> None:
    async with fronta.Client("sqlite://") as client:
        await client.init()
        task_id = await client.enqueue(word_count, Text(text="hello world"))
        await fronta.Worker(client, [word_count]).run(until_idle=True)
        assert (await client.get_task(task_id)).result == {"words": 2}
```

Retries, limits, transactions and workflows work here as in production. Set `FRONTA_BACKOFF_S=0` for the tests, so
that they do not wait before a retry. [More about tests](REFERENCE.md#test-your-application).

## Retries, limits and pauses

```python
class Page(BaseModel):
    url: str


@fronta.task("fetch", input=Page, limit="website", tags=["external"])
async def fetch(ctx: fronta.Context, page: Page) -> None: ...


await client.set_limit("website", rate=50, running_per_key=3)  # once, in a deployment script
await client.enqueue(fetch, Page(url="https://example.com"), retries=4, limit_key="customer-7")
```

**Retries** belong to the call. A task starts at most `1 + retries` times, with a growing pause between the
starts. The default is 0: after an error, or if its worker dies, the task does not start again. A shutdown, for
example at a deploy, uses no start: the task starts again at once on the next worker. So a repetition must do no
harm. A task raises `fronta.NonRetryableError` if a repetition makes no sense. After a failure, `task.reason` says
why: `error`, `timeout`, `worker_lost` ("perhaps it ran") and
[others](REFERENCE.md#retries-and-reasons). `await client.requeue(task_id)` starts the task once more.

**Limits** have a name and belong to the database. Here 50 tasks start per second (after a quiet time, up to 5 of
them at once: `burst=`), and 3 run at once for each customer. The others wait and do not hold up other customers.
**Until somebody sets the limit, its tasks wait.** Each change sets all values again, also in the terminal:
`fronta limit set website --rate 20 --running-per-key 3`.

**Pauses** are for incidents: after `fronta pause --tag external` or `await client.pause(task="fetch")`, no worker
starts such a task, until `resume`.

Other options of `enqueue` are `run_at` (a `datetime` with a time zone), `priority` (higher first) and `key`:
while a task with this key waits or runs, a second call adds nothing and returns its id. `enqueue_many` adds
many tasks in one commit. [All rules](REFERENCE.md#tasks).

## The transaction of your application

The task exists exactly if your data is stored:

```python
async with client.transaction() as tx:
    await tx.conn.execute("INSERT INTO documents (body) VALUES (%s)", ("hello world",))
    await tx.enqueue(word_count, Text(text="hello world"))
```

If your application has its own connection, for example the one of an SQLAlchemy session,
`await client.bind(conn).enqueue(...)` adds the task to its transaction, and you commit.
[Both in detail](REFERENCE.md#transactions).

## Workflows

Fronta has no workflow language. A workflow is a class of yours with one method. `client.run` opens a run of
it: a small state, and the tasks that belong to it. When tasks of the run have finished, a worker calls
`on_events`, which decides: add tasks, repeat some, or cancel the rest.

```python
# report.py
import asyncio

import fronta

from words import Text, client, word_count


class Report:
    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:
            if event.type != "word_count":  # the end of a task that this method added
                continue
            if event.state == "failed" and event.attempt < 5:
                await run.retry(event, delay=10 * event.attempt)
                continue
            run.state["left"] -= 1
            if event.state == "succeeded":
                run.state["words"] += event.result["words"]
        if run.state["left"] == 0:
            print("words:", run.state["words"])  # or: await run.enqueue(...) for the next step


async def main() -> None:
    async with client:
        async with client.run(Report(), "monday") as run:
            if not run.state:  # a second start of this program adds nothing
                run.state.update(left=2, words=0)
                for text in ("hello world", "one two three"):
                    await run.enqueue(word_count, Text(text=text))
        await fronta.Worker(client, [word_count], workflows=[Report()]).run(until_idle=True)


asyncio.run(main())
```

- An event has the `id`, `type`, `state`, `reason`, `attempt`, `input`, `result` and `error` of a task that has
  ended for good. With `retries=` in `run.enqueue`, the worker repeats without asking the class; use `run.retry`
  if the class must decide.
- The state, the new tasks and the repetitions commit together with the events, so each result counts once, also
  after a crash. The same is true for your own SQL on `run.conn`. But the method itself can be called again for
  the same events: do not call other services in it, enqueue a task that does.
- The events wait until a worker has the class in `workflows=[...]`. A run needs no end: without activity, it is
  deleted after 90 days.
- A second method, `decide_start`, can delay or stop each task, for example for a budget.

Your own rows, a run and its tasks can commit together:

```python
async with client.transaction() as tx:
    await tx.conn.execute("INSERT INTO documents (body) VALUES (%s)", ("one two",))
    async with tx.run(Report(), "tuesday") as run:  # `run.id` is "tuesday"
        run.state.update(left=1, words=0)
        await run.enqueue(word_count, Text(text="one two"))
```

[All rules](REFERENCE.md#workflow-runs).

### Event feed

A workflow hears only of its own tasks. To react to all others, read the event feed. It needs both lines,
`async with` and `async for`:

```python
async with client.subscribe("failures", states=["failed"]) as feed:
    async for batch in feed:
        for event in batch.events:
            print(event.type, event.id, event.reason)
        await batch.ack()  # without it, the same events come again
```

From the first `subscribe` with this name on, the database collects the events, also while this program does not run,
and keeps them for 7 days. `backfill=True` also brings what happened before. [All rules](REFERENCE.md#event-feed).

## Programs in a sandbox

A worker on Linux can run any program, for example code that a model wrote. You define the command; the
caller gives only the input. The program reads it as JSON from stdin, here `{"text": "hello world"}`:

```python
uppercase = fronta.process_task(
    "uppercase",
    ["/usr/bin/jq", "-r", ".text | ascii_upcase"],
    input=Text,
    sandbox=fronta.Sandbox(max_seconds=10, memory=128 << 20, network=["api.example.com:443"]),
)
```

Add it to the list of the `Worker` and enqueue it like other tasks. The result has `exit_code`, `stdout`,
`stderr` and `truncated`; an exit code other than 0 is an error. The program sees only the system directories and
writes only to private directories in memory. It reaches only the hosts on the list (default: none), through the
proxy in `HTTPS_PROXY`. Memory, time, processes and output have limits; for the whole sandbox and not only for each
process if the worker has [a cgroup of its own](REFERENCE.md#limits-of-a-sandbox). This needs `bwrap` from the package
`bubblewrap` of your Linux distribution.

The sandbox shares the kernel with the host: read
[what it does not do](REFERENCE.md#what-the-sandbox-does-not-do) before you run hostile code. Functions
(`@fronta.task`) run in the worker without a sandbox.

## Dashboard and API

```bash
pip install 'fronta[server]'          # or 'fronta[mcp]': also an MCP endpoint for agents
export FRONTA_SERVER_TOKEN=...        # a secret of your choice
fronta server                         # http://127.0.0.1:8000
```

The first page says if the system is healthy, and if not, what blocks. You can look at tasks, runs and limits,
and cancel, repeat or pause. [REST and MCP](REFERENCE.md#server) do the same, and `fronta --help` shows the
commands for the terminal.

## PostgreSQL or SQLite

| | PostgreSQL | SQLite |
|---|---|---|
| Use it for | production | tests, and small applications on one machine |
| Workers | on many machines | several processes on one machine, with the file on a local disk |
| Writers at the same time | many | one for the whole file, so keep your transactions short |
| Your SQL in `tx.conn` | `%s` | `?` |
| `client.bind(conn)` takes | `psycopg.AsyncConnection` | a connection of `sqlite3` or `aiosqlite` |
| A waiting worker starts a new task | after some milliseconds | after up to 50 ms |

All functions exist on both. [The rules for SQLite](REFERENCE.md#sqlite).

Measured on one machine (i5-13500T, PostgreSQL 18 on the same machine, `fsync = on`), with tasks that do no work:

| | PostgreSQL | SQLite |
|---|---|---|
| From `client.enqueue` to the start, median (95%) | 11 to 13 ms (18 ms) | 21 to 33 ms (60 ms) |
| Tasks per second, 16 workers with concurrency 64 | 46,500 | 2,100 |
| Tasks per second, 1 worker with concurrency 64 | 4,600 | 2,200 |
| `enqueue_many` with 1,000 inputs | 50,800 per second | 47,500 per second |

All numbers, and how to measure your own: [benchmarks/RESULTS.md](benchmarks/RESULTS.md).

## Before production

- Let systemd or your container platform restart the workers. After SIGTERM, a worker gives its tasks 30 s
  to end ([how long a stop can take](REFERENCE.md#stop-a-worker)). If a worker dies, the others find its tasks
  after up to 50 s.
- All functions of a worker share one event loop. Put blocking calls into `asyncio.to_thread`, and let
  `asyncio.CancelledError` pass.
- Finished tasks are deleted after 7 days. [All settings](REFERENCE.md#configuration) are `FRONTA_*` variables.
- A new release with other tables needs a new, empty database. [How to change over](REFERENCE.md#initialization-and-upgrades).

## Development

`uv sync --all-extras`, then `make check` (fast) and `make checkall` (with all tests; they start PostgreSQL in
Docker, or use the server in `FRONTA_TEST_DSN`).

[Reference](REFERENCE.md) · [Changelog](CHANGELOG.md) · [Benchmarks](benchmarks/RESULTS.md). License: MIT; the
dashboard contains Alpine.js ([notice](THIRD_PARTY_NOTICES.md)). Report vulnerabilities privately to the
maintainer named in `pyproject.toml`.

[celery]: https://docs.celeryq.dev/
[procrastinate]: https://procrastinate.readthedocs.io/
[temporal]: https://docs.temporal.io/develop/python
[hatchet]: https://docs.hatchet.run/
[windmill]: https://www.windmill.dev/docs/intro
