# Fronta

```text
    ______                 __
   / ____/________  ____  / /_____ _
  / /_  / ___/ __ \/ __ \/ __/ __ `/
 / __/ / /  / /_/ / / / / /_/ /_/ /
/_/   /_/   \____/_/ /_/\__/\__,_/     background jobs in the database you already have
```

[![PyPI](https://img.shields.io/pypi/v/fronta)](https://pypi.org/project/fronta/)
[![CI](https://github.com/dreo/fronta/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dreo/fronta/actions/workflows/ci.yml)
[![Python](https://img.shields.io/pypi/pyversions/fronta)](https://pypi.org/project/fronta/)
[![License: MIT](https://img.shields.io/pypi/l/fronta)][license]

[Install](#install) · [Quick start](#quick-start) · [Examples](#examples) · [Comparison](#comparison) ·
[Performance](#performance) · [Reference][reference]

Your web application should answer fast. Slow work belongs in the background: sending a mail, calling an AI model,
converting a file. **Fronta is a Python library that saves this work as tasks in your PostgreSQL or SQLite database
and runs them in worker processes**, with retries, limits, schedules and a dashboard. You need no Redis, no RabbitMQ
and no other server.

Because the tasks are in the same database as your data, you can save both in one step:

```python
async def buy(email: str, item: str) -> None:
    async with client.transaction() as tx:
        await tx.conn.execute("INSERT INTO orders (email, item) VALUES (%s, %s)", (email, item))
        await tx.enqueue(send_receipt, Receipt(email=email, item=item))
    # Both are saved, or neither: no order without a receipt, no receipt without an order.
```

```text
   your application                your database                  your workers
                               (PostgreSQL or SQLite)          (as many as you like)

 +------------------+          +--------------------+         +------------------------+
 |  save the order  |          |  orders, users ... |         |  async functions       |
 |        +         |  ----->  |                    |  ---->  |  untrusted programs    |
 |  save its task   |   one    |  tasks, limits,    |  wake   |    in a sandbox        |
 |                  |  commit  |  schedules         |   up    |  computers for agents  |
 +------------------+          +--------------------+         +------------------------+
```

> **Fronta is alpha.** It has many tests, but one maintainer and few users. A new version can change the API, and it
> can need a new, empty task database. Pin the version.

## Why Fronta?

- **Data and tasks never disagree.** They are saved in one transaction, also through your own SQLAlchemy, psycopg,
  `sqlite3` or `aiosqlite` connection. With a separate broker, a crash between the two saves loses one of them.
- **Limits that all workers share.** "At most 50 calls per second to this API, and at most 3 at once for each customer."
  A customer with 10,000 waiting tasks does not block the others.
- **SQLite and PostgreSQL do the same.** Test your real tasks in memory, without a server or mocks. Run a small
  application from one file, and move to PostgreSQL when you need more machines.
- **A crash loses no task.** If a worker dies, another one starts its tasks again within 20 seconds, if you permit
  retries.
- **Your code stays normal.** A task is an `async def` function. There are no steps to save and no special rules.
- **A safe place for risky code.** Run a program from a stranger in a sandbox, or give each AI agent its own small
  Linux computer.
- **The rest is in the package:** schedules with time zones, workflows, a dashboard, a REST API, MCP and a command line.

### Is it for you?

**Yes, if** you write an async Python application (FastAPI, Starlette, a bot ...), your data is in PostgreSQL or
SQLite, and you can accept alpha software.

**Take something else, if** one of these is important for you:

| You need | Look at |
|---|---|
| a mature library with many users | [Procrastinate] or [PgQueuer] on PostgreSQL, [Celery] on Redis or RabbitMQ |
| functions that continue in the middle after a crash | [DBOS], [Temporal] or [Hatchet] |
| tasks in normal `def` functions | [Celery], [Huey] or [Procrastinate] |
| workers in several languages | [Hatchet] or [Temporal] |

## Install

```bash
pip install fronta        # or: uv add fronta
```

This is all you need for tasks, workers, limits, schedules and workflows, on SQLite and on PostgreSQL. You need
Python 3.12 or later on Linux or macOS (not Windows). SQLite comes with Python. PostgreSQL must be version 16 or later.

Some features need more. Install an extra only when you want its feature:

| You want | Install |
|---|---|
| the [dashboard](#dashboard) and the REST API | `pip install 'fronta[server]'` |
| the same, and MCP, so that an AI assistant can look at your tasks and control them | `pip install 'fronta[mcp]'` |
| [computers for agents](#give-each-ai-agent-its-own-computer) at Cloudflare | `pip install 'fronta[cloudflare]'` |
| computers for agents on your own machine or server | no extra, only [Docker](https://docs.docker.com/get-started/) |
| [untrusted programs in a sandbox](#run-code-that-you-do-not-trust) (only Linux) | no extra, only `apt install bubblewrap` |

You can combine them: `pip install 'fronta[mcp,cloudflare]'`.

## Quick start

Save this as `tasks.py`. It needs no server, only a file for SQLite:

```python
# tasks.py
import asyncio

import fronta
from pydantic import BaseModel

client = fronta.Client("sqlite:///app.db")  # or "postgresql://user:password@localhost/app"


class Welcome(BaseModel):
    email: str


@fronta.task("send_welcome", input=Welcome, retries=3)
async def send_welcome(ctx: fronta.Context, job: Welcome) -> None:
    print("sending a mail to", job.email)  # call your mail service here


worker = fronta.Worker(client, [send_welcome])


async def main() -> None:
    async with client:
        await client.init()  # creates the tables of Fronta, if they do not exist
        await client.enqueue(send_welcome, Welcome(email="ada@example.com"))


if __name__ == "__main__":
    asyncio.run(main())
```

Add a task, then start a worker:

```bash
python tasks.py               # saves the task and ends
fronta worker tasks:worker    # prints: sending a mail to ada@example.com
```

The worker keeps running and starts each new task some milliseconds after it is saved. Start as many workers as you
like. If `send_welcome` raises an error, Fronta tries again up to 3 times, with a longer pause each time.

In a web application, open the client once at the start (`async with client:`) and call `client.enqueue` in your
endpoints.

## Examples

They continue the file from the quick start. Two complete applications with tests are in
[examples][examples]: a [web shop][shop] (FastAPI, SQLAlchemy, payments, approval by a person) and a
[document pipeline][pipeline] (one SQLite file, untrusted files in a sandbox).

### Save a task together with your data

The example [at the top](#fronta) uses a connection of Fronta (on SQLite, write `?` in place of `%s`). If your
application has its own connection, for example a session of SQLAlchemy, give that one to Fronta. You commit, as always:

```python
async def sign_up(session: AsyncSession, email: str) -> None:
    session.add(User(email=email))
    connection = await (await session.connection()).get_raw_connection()
    await client.bind(connection.driver_connection).enqueue(send_welcome, Welcome(email=email))
    await session.commit()  # saves the user and the task
```

### Respect the limits of an API

An AI service permits 50 calls per second, and no customer should take them all:

```python
class Document(BaseModel):
    id: int


@fronta.task("summarize", input=Document, limit="ai-service", retries=4, timeout_s=120)
async def summarize(ctx: fronta.Context, document: Document) -> dict[str, str]:
    return {"summary": await ask_the_model(document.id)}


# In your deployment script. You can change it later, while the workers run.
await client.set_limit("ai-service", rate=50, running_per_key=3)

# In your application
await client.enqueue(summarize, Document(id=7), limit_key="customer-42")
```

Over all workers, at most 50 tasks start per second, and at most 3 run at once for `customer-42`. If the service is
down, stop its tasks with `await client.pause(task="summarize")` and continue later with `resume`.

### Run a task every night

```python
class Cleanup(BaseModel):
    older_than_days: int


@fronta.task("cleanup", input=Cleanup)
async def cleanup(ctx: fronta.Context, job: Cleanup) -> None: ...


await client.set_schedule(
    "nightly-cleanup", "0 3 * * *", cleanup, Cleanup(older_than_days=30), timezone="Europe/Prague"
)
```

The schedule is in the database, so any worker can start it, and it starts once, not once for each worker. With
`jitter=600`, each start is up to 10 minutes later, at random.

### Split work, then join the results

Summarize all documents of a customer at the same time. When the last one is ready, send one report:

```python
class Customer(BaseModel):
    id: str


@fronta.task("send_report", input=Customer, retries=5)
async def send_report(ctx: fronta.Context, customer: Customer) -> None: ...


class Report:
    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:  # tasks that have ended
            if event.type == "summarize":
                run.state["open"] -= 1
                if run.state["open"] == 0:
                    await run.enqueue(send_report, Customer(id=run.id))


async def start_report(customer_id: str, documents: list[Document]) -> None:
    async with client.run(Report(), customer_id) as run:
        if not run.state:  # a second call changes nothing
            run.state["open"] = len(documents)
            await run.enqueue_many(summarize, documents, limit_key=customer_id)


worker = fronta.Worker(client, [summarize, send_report], workflows=[Report()])
```

A workflow is a normal class. Fronta saves its state together with the new tasks, so each result counts once, also if
a worker crashes in the middle. The [reference][workflows] shows retries for one step, and a person who must approve.

### Run code that you do not trust

A user, or an AI model, wrote some Python code. Run it in a sandbox:

```python
class Script(BaseModel):
    code: str


run_python = fronta.process_task(
    "run_python",
    ["/usr/bin/python3", "-I", "-c", "import json, sys; exec(json.load(sys.stdin)['code'])"],
    input=Script,
    sandbox=fronta.Sandbox(max_seconds=10, memory=256 << 20, network=["pypi.org:443"]),
)
```

Add `run_python` to your worker and enqueue it like each other task: `Script(code="print(6 * 7)")` gives the result
`{"stdout": "42\n", "exit_code": 0, ...}`. The program sees the system (`/usr`), but not your files, your
environment or your database. It reaches only the hosts in the list, and it stops at its limits. You can run any program
in this way, not only Python.

The sandbox uses `bubblewrap` and shares the kernel of the computer. Read [what it does not protect from][sandbox]
before you run code from strangers.

### Give each AI agent its own computer

*Experimental.* An agent that works with a shell needs files that stay. Give each chat a small Linux machine:

```python
from fronta.machines.docker import DockerMachines

machines = DockerMachines("my-agent-image")  # in production: CloudflareMachines(url, token)


async def shopping_list(chat_id: str) -> str:
    await machines.run(chat_id, "echo milk >> list.txt")
    # ... the user comes back two months later:
    result = await machines.run(chat_id, "cat list.txt")
    return result.output  # "milk\n"
```

The machine starts with the first command and stops when nobody uses it. Its files stay. On your laptop it is a
Docker container. In production it is a small virtual machine at Cloudflare, or a container on your own server. See
[how to set it up][machines].

### Test without a server

`sqlite://` is a database in memory. Your tasks run in the test as they do in production:

```python
# test_tasks.py (with pytest-asyncio)
import fronta
import pytest

from tasks import Welcome, send_welcome


@pytest.mark.asyncio
async def test_send_welcome() -> None:
    async with fronta.Client("sqlite://") as client:
        await client.init()
        task_id = await client.enqueue(send_welcome, Welcome(email="ada@example.com"))
        await fronta.Worker(client, [send_welcome]).run(until_idle=True)  # until no task is left
        assert (await client.get_task(task_id)).state == "succeeded"
```

## Comparison

All of these are good open source projects. They solve different problems:

| | Fronta | [PgQueuer] | [Procrastinate] | [Huey] | [Celery] | [DBOS] | [Hatchet] |
|---|---|---|---|---|---|---|---|
| Maturity | alpha | stable | stable | stable | stable | stable | stable |
| Tasks are in | Postgres, SQLite | Postgres | Postgres | Redis, Postgres, SQLite | Redis, RabbitMQ | Postgres, SQLite | Postgres |
| No extra server | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ❌ |
| `async def` tasks | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ | ✅ |
| Saves a task in your transaction | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ (1) | ❌ |
| Starts per second, over all workers | ✅ | ❌ | ❌ | ✅ | ❌ | ✅ | ✅ |
| Tasks at once for each customer | any | ❌ | one | one | ❌ | any | any |
| Starts a task again if its worker dies | ✅ | ✅ | (2) | ❌ | (3) | (4) | ✅ |
| Continues in the middle of a function | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ |
| Schedules (cron) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Dashboard | ✅ | ✅ | Django | Django | Flower | (4) | ✅ |
| Sandbox for untrusted programs | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | (5) |

(1) With a synchronous SQLAlchemy connection. (2) With a periodic task that you write. (3) With the option `acks_late`.
(4) With Conductor, a separate product; tasks also start again when the same process restarts. (5) At a sandbox provider
of your choice.

**In short:** take **Celery** for the largest community, **Procrastinate** or **PgQueuer** for a proven queue on
PostgreSQL, **Huey** for small synchronous applications, **DBOS** if long functions must survive a crash in the middle,
and **Hatchet** if you want a complete platform. Take **Fronta** if you want tasks and data in one transaction,
limits for each customer, SQLite for tests, and a sandbox, in one small library.

From the documentation of each project, December 2026: PgQueuer 2.4, Procrastinate 3.12, Huey 3.5, Celery 5.7,
DBOS 3.9, Hatchet 2.2. Is something wrong? Please [open an issue](https://github.com/dreo/fronta/issues).

## Performance

A queue should cost little compared with the work in your tasks. These are the costs of Fronta, with tasks that do
nothing, on one desktop computer (Intel i5-13500T, PostgreSQL 18):

| | PostgreSQL | SQLite |
|---|---|---|
| A saved task starts after (median) | 11 to 13 ms | 21 to 33 ms |
| Tasks per second, 16 worker processes | 46,500 | 2,100 |
| The same with 1,000,000 old and 100,000 waiting tasks in the table | 41,700 | – |
| Tasks per second, 4 worker processes | 18,500 | – |
| The same with a limit for each of 100 customers | 6,200 | – |
| Tasks added per second, 1,000 in each call | 50,800 | 47,500 |
| CPU of a worker that waits | 0.5% of a core | 1% of a core |

**Other libraries:** do not choose Fronta for its speed. In our runs, PgQueuer was about as fast, and faster when it
adds many tasks at once. There is a difference after a crash: when we killed a worker (`kill -9`), its task started
again after 14 s with Fronta and after 26 s with PgQueuer (default settings, median of 5 runs).

Measure it yourself: [all results and the method][results], [the comparison and its script][compared].

## Dashboard

```bash
pip install 'fronta[server]'
export FRONTA_DSN=sqlite:///app.db FRONTA_SERVER_TOKEN=choose-a-secret
fronta server                 # http://127.0.0.1:8000
```

![The dashboard shows what runs, what waits and why](https://raw.githubusercontent.com/dreo/fronta/main/docs/dashboard.png)

It shows what runs, what waits and why, and what failed. You can cancel tasks, start them again, and change limits. The
same is possible with the [REST API and MCP][server], and in the terminal with `fronta stats` and `fronta --help`.

## In production

- **Write tasks that can run twice.** After a crash or an error, a task starts again from its first line. For example,
  give a payment service an idempotency key.
- **Set `retries`.** The default is 0: a task that fails or loses its worker is not tried again.
- **Set each limit that you name.** Tasks with `limit="ai-service"` wait until you call `set_limit`.
- **Do not block the event loop.** Put slow synchronous code into `await asyncio.to_thread(...)`.
- **Let systemd, Docker or Kubernetes restart your workers.** At SIGTERM, a worker has 30 s to finish its tasks.
- **Create the tables once** with `fronta db init`. The settings are [environment variables][configuration].
- **Keep results that you need** in your own tables: finished tasks are deleted after 7 days.

## Documentation

- [Reference][reference]: all functions, rules and promises
- [Examples][examples]: two complete applications with tests
- [Benchmarks][results] and [comparison with other libraries][compared]: method and all numbers
- [Changelog][changelog]

**Work on Fronta:** `uv sync --all-extras`, then `make check` (fast) or `make checkall` (all tests, with PostgreSQL in
Docker). Report a security problem to the maintainer by mail (see `pyproject.toml`), not in an issue.

Fronta has the [MIT license][license]. The dashboard contains [Alpine.js][notices].

[Procrastinate]: https://procrastinate.readthedocs.io/
[PgQueuer]: https://janbjorge.github.io/pgqueuer/
[Celery]: https://docs.celeryq.dev/
[Huey]: https://huey.readthedocs.io/
[DBOS]: https://docs.dbos.dev/
[Hatchet]: https://docs.hatchet.run/
[Temporal]: https://docs.temporal.io/develop/python
[reference]: https://github.com/dreo/fronta/blob/main/REFERENCE.md
[workflows]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#workflow-runs
[sandbox]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#what-the-sandbox-does-not-do
[machines]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#machines-for-agents
[server]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#server
[configuration]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#configuration
[examples]: https://github.com/dreo/fronta/tree/main/examples
[shop]: https://github.com/dreo/fronta/blob/main/examples/shop/shop.py
[pipeline]: https://github.com/dreo/fronta/blob/main/examples/pipeline/pipeline.py
[results]: https://github.com/dreo/fronta/blob/main/benchmarks/RESULTS.md
[compared]: https://github.com/dreo/fronta/blob/main/benchmarks/COMPARISON.md
[changelog]: https://github.com/dreo/fronta/blob/main/CHANGELOG.md
[license]: https://github.com/dreo/fronta/blob/main/LICENSE
[notices]: https://github.com/dreo/fronta/blob/main/THIRD_PARTY_NOTICES.md
