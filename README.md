# Fronta

```text
               .---------.  .---------.  .---------.  .---------.  .---------.  .---------.
               |   ___   |  |   ___   |  |   ___   |  |   _  _  |  |  _____  |  |    _    |
               |  | __|  |  |  | _ \  |  |  / _ \  |  |  | \| | |  | |_   _| |  |   /_\   |
      next!    |  | _|   |  |  |   /  |  | | (_) | |  |  | .` | |  |   | |   |  |  / _ \  |
        o      |  |_|    |  |  |_|_\  |  |  \___/  |  |  |_|\_| |  |   |_|   |  | /_/ \_\ |
       /|\     '----.----'  '----.----'  '----.----'  '----.----'  '----.----'  '----.----'
   .---------.      | o          | o          | o          | o          | o          | o
   | worker  |      |/|\         |/|\         |/|\         |/|\         |/|\         |/|\
   |         |       / \          / \          / \          / \          / \          / \
  =========================================================================================
```

**Background tasks for Python applications that do slow work for many customers.** Fronta keeps the tasks in the
PostgreSQL or SQLite database that you already have. There is no broker and no other server to run. (*Fronta* is the
Czech word for a queue.)

[![PyPI](https://img.shields.io/pypi/v/fronta)](https://pypi.org/project/fronta/)
[![CI](https://github.com/dreo/fronta/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dreo/fronta/actions/workflows/ci.yml)
[![Python](https://img.shields.io/pypi/pyversions/fronta)](https://pypi.org/project/fronta/)
[![License: MIT](https://img.shields.io/pypi/l/fronta)][license]

[Why](#why-fronta-exists) · [See it work](#see-it-work) · [Should you use it?](#should-you-use-it) ·
[Use it in your application](#use-it-in-your-application) · [What else it can do](#what-else-it-can-do) ·
[Install](#install) · [Reference][reference]

> **Status: alpha.** One maintainer, few users. A new version can change the API and the tables of Fronta, as 0.7 does.
> There is no migration: you let the workers finish the waiting tasks, then you create the tables again. Your own tables
> are never touched.

## Why Fronta exists

To run a function later is easy. It gets hard when you have many customers, and each task calls a slow service that
limits you. Take an application where customers upload documents and an AI model summarizes them. Three things go wrong:

| What goes wrong | What Fronta does |
|---|---|
| **1. The summary never comes.** Your application saves the document, then crashes before it sends the task to Redis. Nobody notices until the customer asks. | It saves the document and its task in one transaction, in your database: both are there, or neither. |
| **2. "429 Too Many Requests".** The AI service permits 50 calls per second. You run eight workers, and none of them knows what the others do. | It counts for all workers together. 50 tasks per second are 50, with any number of workers. |
| **3. One customer blocks all others.** Somebody uploads 10,000 documents. The next customer uploads one page and waits for hours. | It limits each customer, for example to 3 tasks at once. The tasks of the others go past those that wait. |

Each problem has a known solution. But we found no open source library that solves all three for normal `async def`
functions and without another server ([comparison](#compared-with-other-libraries)). **That is why Fronta exists.**

It also runs on SQLite, with the same behavior. So your tests can use the real queue in memory, and a small
application needs no database server at all.

## See it work

This program shows problem 3. The customer `big` adds nine documents. After that, `small` adds one:

```python
# demo.py
import asyncio
import time

import fronta
from pydantic import BaseModel


class Document(BaseModel):
    customer: str
    name: str


@fronta.task("summarize", input=Document, limit="ai")
async def summarize(ctx: fronta.Context, document: Document) -> None:
    await asyncio.sleep(1)  # in place of a slow call to an AI model
    print(f"{time.monotonic() - START:.0f} s  {document.customer}: {document.name} is ready")


async def main() -> None:
    async with fronta.Client("sqlite://") as client:  # a database in memory
        await client.init()
        # 50 starts per second in total, and 3 tasks at once for each customer
        await client.set_limit("ai", rate=50, running_per_key=3)

        many = [Document(customer="big", name=f"{n}.pdf") for n in range(1, 10)]
        await client.enqueue_many(summarize, many, limit_key="big")
        one = Document(customer="small", name="cv.pdf")
        await client.enqueue(summarize, one, limit_key="small")

        await fronta.Worker(client, [summarize]).run(until_idle=True)  # until all are done


START = time.monotonic()
asyncio.run(main())
```

```console
$ pip install fronta
$ python demo.py
1 s  big: 1.pdf is ready
1 s  big: 2.pdf is ready
1 s  big: 3.pdf is ready
1 s  small: cv.pdf is ready      <- added last, but it did not wait for the other nine
2 s  big: 4.pdf is ready
...
3 s  big: 9.pdf is ready
```

With PostgreSQL and workers on ten computers, the limits are still the same: 50 starts per second and 3 tasks for each
customer, all workers together.

## Should you use it?

**Yes, if** all of this is true:

- You have problem 2 or 3. (With problem 1 alone, [Procrastinate] or [PgQueuer] are the more mature choice.)
- Your application is `async` Python: FastAPI, Starlette, a bot ...
- Your data is in SQLite, or in PostgreSQL 16 or later with the driver psycopg 3, also below SQLAlchemy. With
  asyncpg, Fronta cannot save a task in your transaction.
- You can live with alpha software.

**No, if** one of this is true:

- **Your functions run for hours and must continue in the middle after a crash.** Fronta starts a task again from its
  first line. [DBOS], [Temporal] and [Hatchet] save each step.
- **Your code is not `async`,** for example FastAPI with `def` endpoints and the normal `Session` of SQLAlchemy. Take
  [Celery], [Huey] or [Procrastinate].
- **You may lose the work,** for example a statistics call. The [BackgroundTasks] of FastAPI are enough.

### Compared with other libraries

The first three columns are the problems from above:

| | 1. Task saved with your data | 2. One rate for all workers | 3. Limit for each customer | Runs on SQLite | Your code | You also run |
|---|---|---|---|---|---|---|
| **Fronta** | ✅ | ✅ | ✅ | ✅ | `async` functions | nothing |
| [Oban] for Python | ✅ | paid | paid | ❌ | `async` functions | nothing |
| [Chancy] | ✅ | ✅ | ❌ | ❌ | functions | nothing |
| [Procrastinate] | ✅ | ❌ | only "one at a time" | ❌ | functions | nothing |
| [PgQueuer] | ✅ | ❌ | ❌ | ❌ | functions | nothing |
| [DBOS] | only in code without `async` | ✅ | ✅ | ✅ | workflows with steps | nothing |
| [Hatchet] | ❌ | ✅ | ✅ | ❌ | functions | the Hatchet server |
| [Celery] | ❌ | ❌ | ❌ | only for development | functions | Redis or RabbitMQ |
| [Huey] | ❌ | ✅ | only "one at a time" | ✅ | `def` functions | nothing, or Redis |

- **Oban, Chancy, Procrastinate and PgQueuer** are the nearest relatives: tasks in your PostgreSQL, saved with your
  data. Procrastinate and PgQueuer are mature, Oban and Chancy are beta. Oban has the limits only in Oban Pro, which
  needs a paid license.
- **DBOS** is the strongest alternative. It also has both limits, and it does more: a function continues where it
  stopped. In return, you divide it into steps, and it must take the same way each time it runs. Choose it for long
  processes with many steps.
- **Hatchet** is a complete platform, for several languages and teams. In return, you run its server.
- **Celery** has the largest community. But its tasks are in a broker, not with your data, and its rate limit counts for
  each worker alone.
- **Huey** is small and pleasant, for applications without `async`.

All of them, also Fronta, have retries and schedules. We took this from their documentation in December 2026. If
something is wrong, please [open an issue](https://github.com/dreo/fronta/issues).

## How it works

```text
 YOUR APPLICATION           YOUR DATABASE                   YOUR WORKERS

 .---------------.        .-----------------------.
 | save document |        | documents, users, ... |
 |       +       |  one   |-----------------------|    50 starts per second, in total
 | save its task | -----> | waiting tasks         |    .-------------------------.
 '---------------' commit |                       |    |                         |
                          | big    [4][5][6][7].. | -> | [1][2][3]  3 at once    | -> AI
                          | small                 | -> | [1]        did not wait |    service
                          '-----------------------'    '-------------------------'
```

- A **task** is an `async def` function with a name and a Pydantic model as its input.
- The **client** saves tasks in the database. You use it in your web application.
- A **worker** is a process that runs tasks, 10 at once if you do not change it. Start as many as you like, on any
  computer that reaches the database. The database wakes them, so a task starts some milliseconds after it is saved.
- A **limit** has a name, and its numbers are in the database: you can change them while the workers run. The
  `limit_key` of a task says for whom it counts, for example the id of a customer. Limits count tasks, not calls or
  tokens, so make one call in each task.

**What happens if something fails?** A task stays in the database until it has ended, also if all workers die. If it
raises an error (for example because the service still says 429), Fronta starts it again after a pause, which gets
longer each time. If its worker dies, another worker starts it again within 20 s. **For both, you must set `retries`:**
the default is 0, and then the task ends as `failed`, and you see it in the dashboard.

**Can a task run twice?** Yes, for example if a worker dies just before the end. This is so in all libraries of this
kind. Write tasks so that a repetition does no harm: give a payment service an idempotency key.

## Use it in your application

**1. Write the task** in a module that your web application and your workers import:

```python
# tasks.py
import fronta
from pydantic import BaseModel

from my_app import ask_the_model, load_text, save_summary  # your own code

client = fronta.Client()  # later, it reads the address of the database from FRONTA_DSN


class Document(BaseModel):
    id: int


@fronta.task("summarize", input=Document, limit="ai", retries=4, timeout_s=120)
async def summarize(ctx: fronta.Context, document: Document) -> None:
    text = await load_text(document.id)
    summary = await ask_the_model(text)
    await save_summary(document.id, summary)


worker = fronta.Worker(client, [summarize])
```

A task is normal code: it uses your functions and your database sessions, as your endpoints do.

**2. Save it together with your data.** In FastAPI, with a connection of Fronta (on SQLite, write `?` for `%s`):

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with client:  # open it once, for the whole life of the application
        yield


app = FastAPI(lifespan=lifespan)


@app.post("/documents")
async def upload(customer: str, text: str) -> dict[str, int]:
    async with client.transaction() as tx:
        rows = await tx.conn.execute(
            "INSERT INTO documents (text) VALUES (%s) RETURNING id", (text,)
        )
        (id,) = await rows.fetchone()
        await tx.enqueue(summarize, Document(id=id), limit_key=customer)
    return {"id": id}  # now both are saved
```

Or with your own connection: an `AsyncConnection` of psycopg, or one of `sqlite3` or `aiosqlite`. With SQLAlchemy, it
is below the `AsyncSession`. The client must be open here too:

```python
async def save(session: AsyncSession, customer: str, text: str) -> None:
    document = UploadedDocument(text=text)
    session.add(document)
    await session.flush()  # gives the document its id
    connection = await (await session.connection()).get_raw_connection()
    tasks = client.bind(connection.driver_connection)
    await tasks.enqueue(summarize, Document(id=document.id), limit_key=customer)
    await session.commit()  # saves both
```

**3. Create the tables, set the limit, and start the workers:**

```bash
export FRONTA_DSN=postgresql://user:password@localhost/app  # or sqlite:///app.db

fronta db init                                     # once
fronta limit set ai --rate 50 --running-per-key 3  # once; change it whenever you like
fronta worker tasks:worker                         # as many as you need
```

On PostgreSQL, the tables of Fronta are in a schema of their own (`fronta`), so they do not mix with yours. Do not
forget the limit: until it is set, its tasks wait.

**4. Test it** with the real queue, in memory:

```python
# test_tasks.py (with pytest-asyncio)
import fronta
import pytest

from tasks import Document, summarize


@pytest.mark.asyncio
async def test_a_document_gets_its_summary() -> None:
    async with fronta.Client("sqlite://") as client:
        await client.init()
        await client.set_limit("ai")  # without numbers: nothing waits in this test
        task_id = await client.enqueue(summarize, Document(id=1))
        await fronta.Worker(client, [summarize]).run(until_idle=True)
        assert (await client.get_task(task_id)).state == "succeeded"
```

**Before you go to production:**

- **Set `retries`** for each task that must succeed, and `timeout_s` for each that can hang.
- **Do not block the event loop.** Put slow synchronous code into `await asyncio.to_thread(...)`.
- **Let systemd, Docker or Kubernetes restart the workers.** At SIGTERM, a worker has 30 s to finish its tasks.
- **Keep results that you need in your own tables.** Fronta deletes finished tasks after 7 days.

Two complete applications with tests are in [examples][examples]: a [web shop][shop] (FastAPI, SQLAlchemy, payments,
approval by a person) and a [document pipeline][pipeline] (one SQLite file, untrusted files in a sandbox).

## What else it can do

### See and control everything

```bash
pip install 'fronta[server]'
FRONTA_SERVER_TOKEN=choose-a-secret fronta server     # http://127.0.0.1:8000
```

![The dashboard shows what runs, what waits and why](https://raw.githubusercontent.com/dreo/fronta/775b72c/docs/dashboard.png)

The dashboard shows what runs, what failed, and why a task waits. You can cancel tasks, start them again, pause a type
and change limits. The same is possible with the [REST API][server], with MCP from an AI assistant, and in the terminal
(`fronta --help`).

### Run a task every night

```python
class Cleanup(BaseModel):
    older_than_days: int


@fronta.task("cleanup", input=Cleanup)
async def cleanup(ctx: fronta.Context, job: Cleanup) -> None: ...


await client.set_schedule(
    "nightly-cleanup",
    "0 3 * * *",
    cleanup,
    Cleanup(older_than_days=30),
    timezone="Europe/Prague",
)
```

It starts once each night, not once for each worker. With `jitter=600`, it starts up to 10 minutes later, at random.

### Split work, then join the results

Summarize all documents of a customer at the same time. When the last one is ready, send one report. For this, Fronta
keeps a *run*: an id and a small state, which your class changes each time a task of the run ends:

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
        if not run.state:  # this id is new; a second call changes nothing
            run.state["open"] = len(documents)
            await run.enqueue_many(summarize, documents, limit_key=customer_id)


worker = fronta.Worker(client, [summarize, send_report], workflows=[Report()])
```

Fronta saves `run.state` together with the new tasks, so each result counts once, also if a worker crashes. The
[reference][workflows] shows more, for example a person who must approve.

### Show the result while the task writes it

An AI model answers word by word. The task runs in a worker, but the browser of the user is connected to your web
application. `ctx.stream` brings the text from one to the other, through your database:

```python
@fronta.task("answer", input=Question)
async def answer(ctx: fronta.Context, question: Question) -> None:
    text = ""
    async for piece in ask_model(question.text):
        await ctx.stream(piece)
        text += piece
    ...  # save the complete text in your own table


@app.get("/answers/{task_id}")
async def live(task_id: int) -> StreamingResponse:  # check first that this user may see it
    return StreamingResponse(chunk.text async for chunk in client.stream(task_id))
```

New text comes after about 0.3 s, and a user who opens the page later sees all of it. A task that writes without end
does not harm the database: Fronta writes in small batches and keeps only the newest text. [More about it][live].

### Run a program, also one that you do not trust

A task can run any program: `ffmpeg`, a script, or code that a user or an AI model wrote. This one runs in a sandbox:

```python
class Script(BaseModel):
    code: str


SANDBOX = fronta.Sandbox(memory=256 << 20, network=["pypi.org:443"])


@fronta.task("run_python", input=Script, timeout_s=10)
async def run_python(ctx: fronta.Context, script: Script) -> str:
    result = await ctx.execute(["/usr/bin/python3", "-I", "-"], stdin=script.code, sandbox=SANDBOX)
    return result.stdout.decode()
```

The program sees the system in `/usr`, but not your files, your secrets or your database, and it reaches only the hosts
in the list. When the task ends, is cancelled or takes too long, all processes of the program are dead.

The sandbox is [gVisor](https://gvisor.dev), which gives each program its own kernel. It needs Linux and no root, and
works on a small virtual server and in Docker. For programs of your own, `sandbox=None` starts an ordinary process.

### Run an AI agent like Claude Code or Codex

Such an agent runs commands and reads what strangers wrote, so it belongs in the sandbox. Give each chat a folder: its
files and the memory of the agent stay there, for the next message in two hours or in two months.

```python
@fronta.task("chat", input=Message, timeout_s=900)
async def chat(ctx: fronta.Context, message: Message) -> str:
    result = await ctx.execute(
        ["claude", "--print", "--dangerously-skip-permissions", "--resume", message.chat_id],
        stdin=message.text,
        folder=f"/srv/chats/{message.chat_id}",  # the agent sees it as /work
        sandbox=AGENT_SANDBOX,
        on_stdout=ctx.stream,
    )
    return result.stdout.decode()
```

A chat that nobody continues costs only the space of its folder. [`examples/agents`][agents] is complete: a worker in
Docker Compose, live output, and a proxy that keeps your API key out of the sandbox. [Rules for agents][agent-rules].

## Install

```bash
pip install fronta        # or: uv add fronta
```

You need Python 3.12 or later on Linux or macOS (not Windows), and PostgreSQL 16 or later or SQLite, which comes with
Python. That is enough for tasks, workers, limits, schedules and workflows. Only these features need more:

| You want | Install |
|---|---|
| the dashboard and the REST API | `pip install 'fronta[server]'` |
| the same, and MCP for AI assistants | `pip install 'fronta[mcp]'` |
| the sandbox for programs (only on Linux) | no extra, only [gVisor](https://gvisor.dev/docs/user_guide/install/) |

## Performance

Do not choose Fronta for its speed, but it will hardly be your bottleneck. With tasks that do nothing, on one desktop
computer (Intel i5-13500T, PostgreSQL 18):

| | PostgreSQL | SQLite |
|---|---|---|
| A saved task starts after (median) | 11 to 13 ms | 21 to 33 ms |
| Tasks per second, 16 worker processes | 46,500 | 2,100 |
| Tasks per second, 4 worker processes | 18,500 | – |
| Tasks per second, 4 worker processes, with a limit for each of 100 customers | 6,200 | – |
| Tasks added per second, 1,000 in each call | 50,800 | 47,500 |

After `kill -9` of a worker, its task started again after 14 s. With PgQueuer it was 26 s (default settings, median of 5
runs). See [all results and the method][results], and [the comparison and its script][compared].

## Documentation

- [Reference][reference]: all functions, rules, settings and promises
- [Examples][examples]: three complete applications
- [Changelog][changelog]

**Work on Fronta:** `uv sync --all-extras`, then `make check` (fast) or `make checkall` (all tests, with PostgreSQL in
Docker). Report a security problem to the maintainer by mail (see `pyproject.toml`), not in an issue.

Fronta has the [MIT license][license]. The dashboard contains [Alpine.js][notices].

[Oban]: https://github.com/oban-bg/oban-py
[Chancy]: https://github.com/TkTech/chancy
[Procrastinate]: https://procrastinate.readthedocs.io/
[PgQueuer]: https://janbjorge.github.io/pgqueuer/
[Celery]: https://docs.celeryq.dev/
[Huey]: https://huey.readthedocs.io/
[DBOS]: https://docs.dbos.dev/
[Hatchet]: https://docs.hatchet.run/
[Temporal]: https://docs.temporal.io/develop/python
[BackgroundTasks]: https://fastapi.tiangolo.com/tutorial/background-tasks/
[reference]: https://github.com/dreo/fronta/blob/main/REFERENCE.md
[workflows]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#workflow-runs
[sandbox]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#what-the-sandbox-does-not-do
[live]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#live-output
[agent-rules]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#agents
[agents]: https://github.com/dreo/fronta/tree/main/examples/agents
[server]: https://github.com/dreo/fronta/blob/main/REFERENCE.md#server
[examples]: https://github.com/dreo/fronta/tree/main/examples
[shop]: https://github.com/dreo/fronta/blob/main/examples/shop/shop.py
[pipeline]: https://github.com/dreo/fronta/blob/main/examples/pipeline/pipeline.py
[results]: https://github.com/dreo/fronta/blob/main/benchmarks/RESULTS.md
[compared]: https://github.com/dreo/fronta/blob/main/benchmarks/COMPARISON.md
[changelog]: https://github.com/dreo/fronta/blob/main/CHANGELOG.md
[license]: https://github.com/dreo/fronta/blob/main/LICENSE
[notices]: https://github.com/dreo/fronta/blob/main/THIRD_PARTY_NOTICES.md
