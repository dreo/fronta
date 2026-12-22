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

Fronta runs the background tasks of Python applications that keep their state in their own database.

Your tables hold the orders, the documents or the chat sessions. Fronta puts the tasks next to them, in the same
PostgreSQL database or SQLite file, and worker processes run them. No broker and no other service is necessary.

- **Your data and its tasks commit together.** There is no order without its task, and no task without its order.
- **Limits count over all workers:** starts per second, for example for the API of a model provider, tasks at once,
  and tasks at once for each customer.
- **Your tests need no server.** All functions exist on PostgreSQL and on SQLite, which is also enough for a small
  application in production.
- **A task is a plain `async def` function.** Each start begins at its first line. There is no replay, so your code
  need not be deterministic.

There are also a [sandbox](#a-program-in-a-sandbox) for programs that you do not trust, a
[computer for each chat](#a-machine-for-each-chat) of an agent, and a [dashboard with REST and MCP](#dashboard-and-api).

## When to use something else

| You need | Look at |
|---|---|
| An API that stays the same. Fronta is **alpha**: a release can change the API and the tables, and it takes over no tasks from the release before | [Procrastinate][procrastinate] (also on PostgreSQL), [Celery][celery] |
| A long function that goes on in the middle after a crash | [DBOS][dbos], [Temporal][temporal], [Hatchet][hatchet] |
| Control of your own long programs on one machine, for example crawlers | systemd |

Fronta needs Python 3.12 or later on Linux or macOS, and Linux for the sandbox.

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

In production, the workers are processes of their own:

```bash
export FRONTA_DSN=postgresql://user:password@localhost/app  # PostgreSQL 16 or later, or sqlite:///words.db
fronta db init              # once for each database, in place of client.init()
fronta worker words:worker  # in a second terminal; as many as you want
fronta stats                # what runs, what waits and why
```

The application only enqueues. Open the client at its start (`async with client:`) and use it everywhere.
`await client.get_task(task_id)` tells the state, the progress, the result and the error of a task.

## Your tables hold the state

The task exists exactly if your data is stored:

```python
async with client.transaction() as tx:
    await tx.conn.execute("INSERT INTO documents (body) VALUES (%s)", ("hello world",))
    await tx.enqueue(word_count, Text(text="hello world"))
```

If your application has its own connection, for example the one of an SQLAlchemy session,
`await client.bind(conn).enqueue(...)` adds the task to its transaction, and you commit.
[Both in detail](REFERENCE.md#transactions).

Fronta fits best if each task is one short step and your tables say what comes next:

- Give the task an id, not the data. It reads the row, does the slow work, and then stores the result and the next
  tasks in one transaction.
- While you wait for a person or a date, nothing has to run. The row says what it waits for, and the answer enqueues
  the next task. So it can wait for months, and you can deploy new code in between.
- A chat with an AI agent is the same: the session and its messages are your rows. Your API process runs a turn,
  streams the answer and saves the messages. Slow tools are tasks, and each adds a message at its end.

[examples/shop](examples/shop/shop.py) is a complete application with orders, payments and an approval.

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

## Retries, limits and schedules

```python
class Page(BaseModel):
    url: str


@fronta.task("fetch", input=Page, limit="website", tags=["external"])
async def fetch(ctx: fronta.Context, page: Page) -> None: ...


await client.set_limit("website", rate=50, running_per_key=3)  # once, in a deployment script
await client.enqueue(fetch, Page(url="https://example.com"), retries=4, limit_key="customer-7")
```

**Retries** belong to the call, or to the definition for all calls: `@fronta.task(..., retries=4)`. A task starts at
most `1 + retries` times, with a growing pause between the starts. The default is 0: after an error, or if its worker
dies, the task does not start again. A shutdown, for example at a deploy, uses no start: the task starts again on the
next worker. So a repetition must do no harm. A task raises `fronta.NonRetryableError` if a repetition makes no sense.
After a failure, `task.reason` [says why](REFERENCE.md#retries-and-reasons), and `await client.requeue(task_id)`
starts the task once more.

**Limits** have a name and belong to the database. Here 50 tasks start per second (after a quiet time, up to 5 of
them at once: `burst=`), and 3 run at once for each customer. The others wait and do not hold up other customers.
**Until somebody sets the limit, its tasks wait.** Each change sets all values again, also in the terminal:
`fronta limit set website --rate 20 --running-per-key 3`.

**Pauses** are for incidents: after `fronta pause --tag external` or `await client.pause(task="fetch")`, no worker
starts such a task, until `resume`.

**Schedules** start a task at the times of a cron expression. They belong to the database too, so nothing else has to
run for them. The script can repeat the call at each deployment; a changed time counts at once:

```python
await client.set_schedule("front-page", "0 3 * * mon-fri", fetch, Page(url="https://example.com"))
```

There is one task of a schedule at a time, and a time that passes while no worker runs is made up for once.
[All rules](REFERENCE.md#schedules).

Other options of `enqueue` are `run_at` (a `datetime` with a time zone), `priority` (higher first) and `key`:
while a task with this key waits or runs, a second call adds nothing and returns its id. `enqueue_many` adds
many tasks in one commit. [All rules](REFERENCE.md#tasks).

## Workflows

A task can enqueue the next one itself. If the next step needs the ends of several tasks, use a workflow: a class of
yours with one method. `client.run` opens a run of it, with a small state and the tasks that belong to it. When some
of them have finished, a worker calls `on_events`, which decides what comes next.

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
                    await run.enqueue(word_count, Text(text=text), retries=4)
        await fronta.Worker(client, [word_count], workflows=[Report()]).run(until_idle=True)


asyncio.run(main())
```

- The state, the new tasks and your own SQL on `run.conn` commit together with the events, so each result counts
  once, also after a crash. But the method itself can be called again for the same events: do not call other
  services in it, enqueue a task that does.
- The class can also repeat a task (`run.retry`), cancel the rest, or delay each start with a second method,
  `decide_start`. `tx.run` opens a run in your transaction.
- The run is for the coordination of its tasks. It is deleted after 90 days without activity, so keep what must stay
  in your tables.

[All rules](REFERENCE.md#workflow-runs). A workflow hears only of its own tasks. To react to all others, read the
[event feed](REFERENCE.md#event-feed).

## Programs and agents

| | Function | [Process task](#a-program-in-a-sandbox) | [Machine](#a-machine-for-each-chat) |
|---|---|---|---|
| For | your own code | a script or program that you do not trust | an agent that works with a shell |
| Starts | in the worker | clean, for each task | once for each chat; many commands build on each other |
| Files | those of the worker | gone at the end | `/work` stays |
| Runs in | the worker | `bwrap` on Linux, next to the worker | a virtual machine at Cloudflare, or Docker |

They do not depend on each other, and one application can use all three.

### A program in a sandbox

A worker on Linux can run any program. You define the command. The caller gives only the input, and the program reads
it as JSON from stdin:

```python
uppercase = fronta.process_task(
    "uppercase",
    ["/usr/bin/jq", "-r", ".text | ascii_upcase"],
    input=Text,
    sandbox=fronta.Sandbox(max_seconds=10, memory=128 << 20, network=["api.example.com:443"]),
)
```

Add it to the list of the `Worker` and enqueue it like other tasks. The result has `exit_code`, `stdout`,
`stderr` and `truncated`; an exit code other than 0 is an error.

The program sees only the system directories, writes only to private directories in memory, and reaches only the
hosts on the list (default: none), through the proxy in `HTTPS_PROXY`. Memory, time, processes and output have
[limits](REFERENCE.md#limits-of-a-sandbox). This needs `bwrap` from the package `bubblewrap` of your Linux distribution.

The sandbox shares the kernel with the host: read
[what it does not do](REFERENCE.md#what-the-sandbox-does-not-do) before you run hostile code. Functions
(`@fronta.task`) run in the worker without a sandbox.

### A machine for each chat

**Experimental.** An agent gets a small Linux computer with a shell and files. It stops when nobody uses it, and the
files are there again when the user comes back after two months:

```python
from fronta.machines.docker import DockerMachines

# On your computer. In production: CloudflareMachines(url, token)
machines = DockerMachines("my-agent-image")


async def shell(chat_id: str, command: str, send: fronta.machines.OnOutput) -> str:
    """The tool of the agent. `chat_id` is a uuid4; `send` gets the output while it runs."""
    result = await machines.run(chat_id, command, timeout_s=60, on_output=send)
    return f"{result.output}\n[exit code {result.exit_code}]"
```

Your API process calls it directly, without a task, so nothing waits in a queue. Tasks are for slow commands, and for
the delete of the machine: this task commits with your delete of the chat. [How to set it up](REFERENCE.md#machines-for-agents).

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
| From `client.enqueue` to the start, median | 11 to 13 ms | 21 to 33 ms |
| Tasks per second, 16 workers with concurrency 64 | 46,500 | 2,100 |

[The rules for SQLite](REFERENCE.md#sqlite). The numbers are from one machine (i5-13500T, with PostgreSQL 18 on it) and
tasks that do no work: [all of them, and how to measure your own](benchmarks/RESULTS.md).

## Before production

- Let systemd or your container platform restart the workers. After SIGTERM, a worker gives its tasks 30 s
  to end ([how long a stop can take](REFERENCE.md#stop-a-worker)). If a worker dies, the others find its tasks
  after up to 20 s.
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
[dbos]: https://docs.dbos.dev/
[temporal]: https://docs.temporal.io/develop/python
[hatchet]: https://docs.hatchet.run/
