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

Fronta is the job layer for Python applications that own their state.

Your tables hold the orders, documents or chats, and your code decides what happens next. Fronta stores the background
tasks next to them, in the same PostgreSQL database or SQLite file, and runs them. It needs no broker and no other
service.

**Alpha.** Fronta has one maintainer. A release can change the API and the tables without a migration.

- **Commit an order and its task together.** Use your own connection. If you roll back, the database stores neither.
- **Set limits across all workers.** For example, start 50 tasks per second and run up to 3 at once per customer.
  When one customer reaches the limit, other customers can still start work.
- **Test without a server or a mock.** PostgreSQL and SQLite support the same features.
  A small application can use SQLite in production on one machine.
- **Write plain `async def` functions.** Each attempt starts at the first line. Fronta never replays steps.
  Your code need not be deterministic.
- **Run your own code, programs that you do not trust, and agents** with one library.

The package includes cron schedules, workflows and a [dashboard with REST and MCP](#dashboard-and-api).

## Three ways to run work

One application can use all three.

| | [Function](#a-first-task) | [Process task](#a-program-in-a-sandbox) | [Machine](#a-machine-for-each-chat) (experimental) |
|---|---|---|---|
| For | Your own code | A script or program that you do not trust | An agent that works with a shell |
| Runs in | The worker | A `bwrap` sandbox on Linux, next to the worker | Docker, or a virtual machine at Cloudflare |
| Starts | In a running worker | Clean, for each task | Once for each chat; its commands build on each other |
| Files | Those of the worker | Gone at the end | `/work` stays, also for months |

## How Fronta compares

| Feature | Fronta | [PgQueuer][pgq] | [Procrastinate][pro] | [DBOS][dbos] | [Celery][celery] |
|---|---|---|---|---|---|
| Status | Alpha | Stable | Stable | Stable | Stable |
| Extra service | None | None | None | Conductor for automatic recovery | RabbitMQ or Redis |
| Task commits with your data | Yes | Yes | Yes | Synchronous SQLAlchemy | No |
| Shared limit on starts per second | Yes | No | No | Yes | Per worker instead |
| Tasks at once per customer | Any number | Per task type instead | One (`lock`) | Any number via partitions | No |
| SQLite | Tests and small deployments | No | No | Yes | No |
| Code | Functions | Functions | Functions | Deterministic workflows with steps | Functions |
| After the death of a worker | Again within 20 s, with a retry left | Again after 30 s | With a periodic task of yours | With Conductor or a restart | With `acks_late` |
| Resumes a workflow by replay after a crash | No | No | No | Yes | No |
| Dashboard | Included | Included | Django admin | Conductor | Flower |
| Sandboxed programs and agent machines | Yes | No | No | No | No |

PgQueuer and Procrastinate support in-memory tests. PgQueuer runs these tests in one process.
DBOS 3.9.0 needs a synchronous SQLAlchemy connection to its database for a shared transaction.
DBOS recommends PostgreSQL for production. Conductor is separate. For Celery 5.7.0, install Flower separately.

The authors of Fronta killed a worker of each PostgreSQL queue in the middle of a task (`kill -9`, default settings).
With Fronta 0.7.0, the task started again after 14 s (median of 5), and with PgQueuer 2.4.0 after 26 s.
Procrastinate needs a periodic task for this. [Script](benchmarks/compare.py) · [Results](benchmarks/COMPARISON.md)

- For a stable PostgreSQL queue, consider PgQueuer or Procrastinate.
- To resume a function after a crash, consider DBOS, [Temporal][temporal] or [Hatchet][hatchet].
  Temporal and Hatchet need their own servers.
- To manage long programs such as crawlers on one host, consider systemd.

## Fronta on PostgreSQL and SQLite

Use PostgreSQL to run workers on several machines. With [SQLite](REFERENCE.md#sqlite), keep the file on a
local disk. Several worker processes can use it. SQLite allows one writer at a time. Keep transactions short.

The authors of Fronta ran tasks that do no work on one quiet computer (i5-13500T, PostgreSQL 18).
[Script](benchmarks/bench.py) · [Results and method](benchmarks/RESULTS.md)

| Measure | PostgreSQL | SQLite |
|---|---|---|
| Enqueue to start, median | 11 to 13 ms | 21 to 33 ms |
| Tasks per second, 16 workers with concurrency 64 | 46,500 | 2,100 |
| Enqueues per second with `enqueue_many` | 50,800 | 47,500 |

On PostgreSQL, 16 workers ran 41,700 tasks per second with 1,000,000 finished tasks and 100,000 waiting.
With a limit for each of 100 keys, 4 workers ran 6,200 tasks per second. Without the limit, they ran 19,000.
An idle worker used 0.5% of a CPU core.

## A first task

Use Python 3.12 or later on Linux or macOS. Install Fronta with `pip install fronta`.
Save this file as `words.py` and run `python words.py`. It prints `{'words': 2}`.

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

A task takes a Pydantic model and returns JSON. `ctx` gives you `task_id`, `attempt` (starts at 1) and `log`.
Use `ctx.client` for SQL and new tasks. Call `await ctx.progress({"page": 3})` to report progress while the task runs.

## The same on PostgreSQL

Replace the client line in `words.py`. The client now reads `FRONTA_DSN`.

```python
client = fronta.Client()
```

In production, run workers as separate processes.

```bash
export FRONTA_DSN=postgresql://user:password@localhost/app  # PostgreSQL 16 or later, or sqlite:///words.db
fronta db init              # once for each database, in place of client.init()
fronta worker words:worker  # in a second terminal; as many as you want
fronta stats                # what runs, what waits and why
```

Open the client when your application starts (`async with client:`). Use it to enqueue tasks.
`await client.get_task(task_id)` returns the state, progress, result and error.

## Your tables hold the state

Insert a document and enqueue its task in one transaction. In `tx.conn`, use `%s` on PostgreSQL and `?` on SQLite.

```python
async with client.transaction() as tx:
    await tx.conn.execute("INSERT INTO documents (body) VALUES (%s)", ("hello world",))
    await tx.enqueue(word_count, Text(text="hello world"))
```

To use an existing transaction, call `await client.bind(conn).enqueue(...)` and commit it yourself.
Pass a `psycopg.AsyncConnection`, a `sqlite3` or `aiosqlite` connection, or the driver connection of a
SQLAlchemy session. See [Transactions](REFERENCE.md#transactions).

- For a short task, pass a row ID. Read the row, do the work and commit the result with the next tasks.
- To wait for approval, store the pending decision in a row. Enqueue the next task when the answer comes.
  You can deploy new code while you wait. See [the shop example](examples/shop/shop.py).
- For an agent, store the chat and messages in your tables. Your API runs each turn and streams the answer.
  A task can run a slow tool and add a message when it finishes.

## Test your application

Use `sqlite://` for a temporary database that belongs to the client.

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

Set `FRONTA_BACKOFF_S=0` to skip the wait between retries in tests. See [Tests](REFERENCE.md#test-your-application).

## Retries, limits and schedules

```python
class Page(BaseModel):
    url: str


@fronta.task("fetch", input=Page, limit="website", tags=["external"])
async def fetch(ctx: fronta.Context, page: Page) -> None: ...


await client.set_limit("website", rate=50, running_per_key=3)  # once, in a deployment script
await client.enqueue(fetch, Page(url="https://example.com"), retries=4, limit_key="customer-7")
```

**Make each task safe to repeat.** Set retries on a call or with `@fronta.task(..., retries=4)`.
Fronta allows up to `1 + retries` attempts. The delay grows with each retry after an error.
With the default of 0 retries, the task fails if it raises an error or its worker dies.
If a shutdown interrupts a task, that attempt does not count. Another worker starts the task again.
Raise `fronta.NonRetryableError` to prevent a retry. Check [`task.reason`](REFERENCE.md#retries-and-reasons)
after a failure. `await client.requeue(task_id)` gives the task one more start.

**Tasks wait until you set their named limit.** Change limits in the database at run time.
Here `rate` allows 50 starts per second. After a quiet period, up to 5 can start together (`burst=`).
`running_per_key` allows 3 tasks at once per customer. Use `running` to cap the total across all workers.
Each update replaces all values. This also applies to `fronta limit set website --rate 20 --running-per-key 3`.

Pause by tag with `fronta pause --tag external` or by task with `await client.pause(task="fetch")`.
Workers stop taking matching tasks until `resume`.

Workers run cron schedules from the database. You can set a time zone and jitter. No scheduler process is necessary.
Repeat this call at each deployment. A change takes effect at once.

```python
await client.set_schedule("front-page", "0 3 * * mon-fri", fetch, Page(url="https://example.com"))
```

Each [schedule](REFERENCE.md#schedules) runs one task at a time. After downtime, workers run one missed task.

Use `run_at` for a `datetime` with a time zone and `priority` to run higher values first.
If a task with the same `key` waits or runs, `enqueue` returns its ID without adding a task.
`enqueue_many` adds tasks in one commit. See [Tasks](REFERENCE.md#tasks).

## Workflows

A task can enqueue the next task. When several results determine what comes next, use a workflow.
`client.run` opens a run with its own state and tasks. A worker calls `on_events` when tasks finish.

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

- Fronta commits the events, state, new tasks and your SQL on `run.conn` together. Each result counts once.
  **Fronta can call `on_events` again for the same events.** Enqueue a task to call an external service.
  Never call it in `on_events`.
- Use `run.retry` to repeat a task. You can also cancel the rest or delay starts with `decide_start`.
  Use `tx.run` to open a run in your transaction.
- Fronta deletes a run after 90 days without activity. Keep permanent data in your tables.

For tasks outside a [workflow](REFERENCE.md#workflow-runs), read the [event feed](REFERENCE.md#event-feed).

## A program in a sandbox

You set the command. The caller supplies the input. The program reads JSON from standard input.

```python
uppercase = fronta.process_task(
    "uppercase",
    ["/usr/bin/jq", "-r", ".text | ascii_upcase"],
    input=Text,
    sandbox=fronta.Sandbox(max_seconds=10, memory=128 << 20, network=["api.example.com:443"]),
)
```

Register the process task with the `Worker` and enqueue it like a function.
The result includes `exit_code`, `stdout`, `stderr` and `truncated`. A nonzero exit code means failure.

Install `bwrap` from the Linux package `bubblewrap`. Each task gets a new sandbox. It can read system directories.
It writes to private directories in memory. Fronta discards the files at the end.
The program has no network access by default. The proxy in `HTTPS_PROXY` restricts access to listed hosts.
The sandbox [limits](REFERENCE.md#limits-of-a-sandbox) memory, time, processes and output.

**The sandbox shares the host kernel.** Read [its limits](REFERENCE.md#what-the-sandbox-does-not-do)
before you run hostile code. Functions (`@fronta.task`) run without a sandbox.

## A machine for each chat

**Experimental.** Give an agent a Linux shell and files that persist for months. The machine stops when idle.
Use Docker locally. In production, use a Cloudflare virtual machine or Docker with gVisor on your server.
The call to `machines.run` stays the same. On Cloudflare, Fronta copies `/work` to your R2 bucket.

```python
from fronta.machines.docker import DockerMachines

# On your computer. In production: CloudflareMachines(url, token)
machines = DockerMachines("my-agent-image")


async def shell(chat_id: str, command: str, send: fronta.machines.OnOutput) -> str:
    """The tool of the agent. `chat_id` is a uuid4; `send` gets the output while it runs."""
    result = await machines.run(chat_id, command, timeout_s=60, on_output=send)
    return f"{result.output}\n[exit code {result.exit_code}]"
```

Your API can call the machine directly without a queue. Use tasks for slow commands.
When you delete a chat, commit the task to delete its machine in the same transaction.
See [Machines for agents](REFERENCE.md#machines-for-agents).

## Dashboard and API

```bash
pip install 'fronta[server]'          # or 'fronta[mcp]': also an MCP endpoint for agents
export FRONTA_SERVER_TOKEN=...        # a secret of your choice
fronta server                         # http://127.0.0.1:8000
```

The dashboard shows system health and what blocks tasks. Inspect tasks, runs and limits.
You can cancel, repeat or pause work. You can also use [REST and MCP](REFERENCE.md#server).
Use `fronta --help` for terminal commands.

## Before production

- Let systemd or your container platform restart workers. After SIGTERM, a worker gives tasks 30 s to finish.
  Check [how long a stop can take](REFERENCE.md#stop-a-worker).
- If a worker dies, others find its tasks within 20 s. They restart a task if it has a retry left.
- All functions in a worker share one event loop. Put blocking calls in `asyncio.to_thread`.
  Let `asyncio.CancelledError` pass.
- Fronta deletes finished tasks after 7 days. Use `FRONTA_*` variables for [settings](REFERENCE.md#configuration).
- A release that changes the tables needs a new, empty database. It does not carry over tasks.
  Follow the [upgrade instructions](REFERENCE.md#initialization-and-upgrades).

## Development

Run `uv sync --all-extras`, then `make check` for a quick check and `make checkall` for all tests.
The tests start PostgreSQL in Docker or use the server in `FRONTA_TEST_DSN`.

[Reference](REFERENCE.md) · [Changelog](CHANGELOG.md) · [Benchmarks](benchmarks/RESULTS.md)

Fronta uses the MIT license. The dashboard includes Alpine.js ([notice](THIRD_PARTY_NOTICES.md)).
Report vulnerabilities privately to the maintainer in `pyproject.toml`.

[pgq]: https://janbjorge.github.io/pgqueuer/
[pro]: https://procrastinate.readthedocs.io/
[dbos]: https://docs.dbos.dev/
[celery]: https://docs.celeryq.dev/
[temporal]: https://docs.temporal.io/develop/python
[hatchet]: https://docs.hatchet.run/
