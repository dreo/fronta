# Fronta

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

client = fronta.Client("sqlite:///words.db")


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

The input of a task is a Pydantic model, the result is JSON.

## The same on PostgreSQL

Change one line in `words.py`. The client then reads its address from `FRONTA_DSN`:

```python
client = fronta.Client()
```

In production, the workers are processes of their own:

```bash
export FRONTA_DSN=postgresql://user:password@localhost/app  # PostgreSQL 16 or later
fronta db init              # once for each database, in place of client.init()
fronta worker words:worker  # in a second terminal; as many as you want, also on other machines
```

The application only enqueues. It opens the client once, at its start, and closes it at its end:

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


if __name__ == "__main__":
    asyncio.run(main())
```

`get_task` also has the progress, which a task reports with `await ctx.progress({"page": 3})`. To react to
the end of tasks without asking for each one, use a [workflow](#workflows) or the [event feed](#event-feed).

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

Retries, limits, transactions and workflows work here as in production.
[More about tests](REFERENCE.md#test-your-application).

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
starts. The default is 0: the task never starts twice, also if its worker dies. With retries it can run more
than once, so a repetition must do no harm. A task raises `fronta.NonRetryableError` if a repetition makes
no sense. After a failure, `task.reason` says why: `error`, `timeout`, `worker_lost` ("perhaps it ran") and
[others](REFERENCE.md#retries-and-reasons). `await client.requeue(task_id)` starts the task once more.

**Limits** have a name and belong to the database. Here at most 50 tasks start in a second, and 3 run at once
for each customer; the others wait and do not hold up other customers. Until somebody sets the limit, its
tasks wait. An operator can change it at any time: `fronta limit set website --rate 20`.

**Pauses** are for incidents: after `fronta pause --tag external`, or `await client.pause(tag="external")`, no
worker starts a task with this tag, until `resume`. `fronta stats` says what runs, what waits and why.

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


if __name__ == "__main__":
    asyncio.run(main())
```

The state, the new tasks and the repetitions commit together with the events, so each result counts once, also
after a crash. But the method itself can be called again for the same events: do not call other services in
it, enqueue a task that does. A second method, `decide_start`, can delay or stop each task, for example for a
budget. [All rules](REFERENCE.md#workflow-runs).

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

The database collects the events also while this program does not run, and keeps them for 7 days.
[All rules](REFERENCE.md#event-feed).

## Programs in a sandbox

A worker on Linux can run any program, for example code that a model wrote. You define the command; the
caller gives only the input, which the program reads as JSON from stdin:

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
proxy in `HTTPS_PROXY`. Memory, time, processes and output have limits. This needs `bwrap` from the package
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

<!-- BENCHMARK: put the numbers of the final run on a quiet machine here (tasks per second, time from
     enqueue to start, for both stores), with a link to benchmarks/RESULTS.md. -->

## Before production

- Let systemd or your container platform restart the workers. After SIGTERM, a worker gives its tasks 30 s
  to end ([how long a stop can take](REFERENCE.md#stop-a-worker)).
- All functions of a worker share one event loop. Put blocking calls into `asyncio.to_thread`, and let
  `asyncio.CancelledError` pass.
- Finished tasks are deleted after 7 days, runs without activity after 90 days.
  [All settings](REFERENCE.md#configuration) are `FRONTA_*` variables.
- A new release with other tables needs a new, empty database. [How to change over](REFERENCE.md#initialization-and-upgrades).

## Development

`uv sync --all-extras`, then `make check` (fast) and `make checkall` (with all tests; they start PostgreSQL in
Docker, or use the server in `FRONTA_TEST_DSN`).

[Reference](REFERENCE.md) · [Changelog](CHANGELOG.md) · [Benchmarks](benchmarks/README.md). License: MIT; the
dashboard contains Alpine.js ([notice](THIRD_PARTY_NOTICES.md)). Report vulnerabilities privately to the
maintainer named in `pyproject.toml`.

[celery]: https://docs.celeryq.dev/
[procrastinate]: https://procrastinate.readthedocs.io/
[temporal]: https://docs.temporal.io/develop/python
[hatchet]: https://docs.hatchet.run/
[windmill]: https://www.windmill.dev/docs/intro
