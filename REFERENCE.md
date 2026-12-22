# Fronta reference

The rules behind the [README](README.md). Before 1.0, each release can change them: see the
[changelog](CHANGELOG.md). The SQL in the examples is for PostgreSQL; [SQLite](#sqlite) needs `?` for `%s`.

Many examples use this file:

```python
# words.py
import fronta
from pydantic import BaseModel

client = fronta.Client()  # the database in FRONTA_DSN


class Text(BaseModel):
    text: str


@fronta.task("word_count", input=Text)
async def word_count(ctx: fronta.Context, job: Text) -> dict[str, int]:
    return {"words": len(job.text.split())}
```

## Scope

- The client, the server and workers for functions run on Linux and macOS, workers with
  [process tasks](#sandboxed-processes) only on Linux. Python 3.12 or later. Windows is not supported.
- The database is PostgreSQL 16 or later (18 is recommended) or [SQLite](#sqlite). Nothing else is necessary.
- A task goes to any worker that has its type. There are no other queue names.
- Fronta does not have: replay of workflow code, an end time for waiting tasks, a higher priority for old tasks,
  cancellation of the tasks that a task has added, streaming of results, a global order, separate
  tenants. It cannot make effects outside of the database happen exactly once.

## Promises

Fronta keeps these in every case. A break is a bug:

- An enqueue in your transaction is stored if and only if your transaction commits.
- A worker that has lost its lease cannot store a result: each attempt has a token.
- `running`, `running_per_key` and `rate` of a [limit](#limits) are never exceeded.
- After `pause()` returns, no claim of a paused type commits until `resume()`. A handler whose claim
  committed before can still begin.
- The state of a [run](#workflow-runs), its new tasks, retries and cancels commit together, or nothing.
- Fronta does not lose a task. A handler runs again only by a [retry rule](#retries-and-reasons), after a
  shutdown, or after a lost lease.
- On PostgreSQL, results, starts and lease renewals of workers never wait for your code: your open
  transaction holds no row of a queued or running task, except one that `run.retry` queues again, and no
  statement of Fronta waits for that one.

These are the limits:

- A [cancel](#cancel-and-timeout) in a transaction takes effect at its commit. Until then the task can
  start or end, and its `key` stays taken. A running task gets a request; it can still succeed if it ends
  first.
- A keyed task cannot be replaced in the same transaction: an enqueue with the key of a task that the
  transaction cancels raises `KeyInUse`. Use a new key, or no key and the id in `run.state`, or enqueue the
  new task when the event of the old one comes.
- The start order is best effort: by priority, then `run_at`, then id.
- A keyed enqueue that is not committed makes another transaction with the same key wait. If that one is a
  workflow method and yours then opens the same run, PostgreSQL ends one of them with a deadlock error.
  Open the run before you enqueue with a key.
- A run that your transaction holds (`client.run`, `tx.run`) delays `decide_start` of its tasks until your
  commit (at most `FRONTA_WORKFLOW_TIMEOUT_S`, then the question comes again); `on_events` comes back later.
- [SQLite](#sqlite) has one writer: your open transaction stops all other writers.
- Your SQL may read the tables of Fronta, but must not change or lock their rows.

## Client

`fronta.Client(dsn=None, *, settings=None)` is one database. Nothing is global, so one process can have
clients for several databases. Without `settings`, the client reads the `FRONTA_*` variables when it is first
used, so a module can create it at import; `dsn` replaces the address in them.

- `async with client:`, or `await client.open()` and `await client.close()`. Every `open()` needs its
  `close()`: the client stays connected until the last of its users has closed it, so an application and its
  `Worker` can share one. It can be opened again, also on another event loop. While it is not open, its calls
  raise `RuntimeError`, also `bind`.
- `open()` raises if the database cannot be reached within `connect_timeout_s`. It can need five seconds more
  for the end of its last try.
- `close()` lets calls and transactions that have a connection finish; calls that wait for one fail. It sends
  the waiting [hints](#wake-up) first, for at most five seconds, and with `immediate=True` not at all.
- If the database closes the connections, for example at a restart, each call that has one of them raises
  `psycopg.OperationalError`. Repeat the call. Workers repeat their own calls.
- A worker that shares the client also shares its connections. Give a busy worker its own client or a larger
  `pool_size`.
- `await client.init()` creates the tables, like [`fronta db init`](#initialization-and-upgrades). Without them,
  each call raises `ConfigurationError`.

## Tasks

### Definitions

```python
class Image(BaseModel):
    name: str


class Size(BaseModel):
    width: int
    height: int


@fronta.task("resize", input=Image, output=Size, limit="disk", tags=["images"])
async def resize(ctx: fronta.Context[Path], image: Image) -> Size:
    ctx.log.info("resize %s in %s", image.name, ctx.state)
    return Size(width=100, height=80)


@contextlib.asynccontextmanager
async def resources(worker: fronta.Worker) -> AsyncIterator[Path]:
    with tempfile.TemporaryDirectory() as folder:  # or a connection pool, a model ...
        yield Path(folder)  # this is ctx.state


worker = fronta.Worker(client, [resize], lifespan=resources)
```

- The handler is an `async def`, or anything else that returns an awaitable. A plain `def` raises `TypeError` when
  its module is imported.
- `input` is a Pydantic model. `output` is one too, or left out: then each JSON value is a result.
- `limit` names a [limit](#limits), and `tags` are names for [`pause`](#pauses).
- `retries=2` counts for each task that is added without its own [`retries`](#retries-and-reasons). The default
  is 0. A new number does not change tasks that wait already.
- `timeout_s=120` is the time limit of [one attempt](#cancel-and-timeout). Without it, the
  [setting](#configuration) `FRONTA_ATTEMPT_TIMEOUT_S` of the worker counts.
- `fronta.process_task(name, argv, input=, sandbox=, limit=, tags=, retries=)` runs a
  [program](#sandboxed-processes). Its time limit is `Sandbox(max_seconds=)`.
- A worker has only the types in its list. At its start, after its checks and its `lifespan` have succeeded, it
  stores each definition in the database (name, JSON schemas, tags, limit, retries), where the server and the limits use
  it. If two workers have different definitions with the same name, the last start counts, also for its limit,
  and the log has a warning. A worker that fails before stores nothing.
- `lifespan` is optional. It opens what all tasks of a worker share, and closes it after the last one.
- To change the input of a task in a way that old workers do not understand, give it a new name
  (`resize_v2`), start workers for it, then change the callers. `key` and `limit_key` do not connect the two.

The handler gets `ctx` with:

| | |
|---|---|
| `task_id`, `attempt`, `metadata` | of this task; the first attempt is 1 |
| `state` | the object of the `lifespan` |
| `log` | a logger that puts the id, the attempt and the type in front of each line |
| `client` | the client of the worker. A task that it enqueues does not depend on the end of this one, so a second attempt adds it again: give it a `key` |
| `await progress(value)` | stores a JSON value that `get_task` shows |
| `cancelled` | an `asyncio.Event`, set after a cancel request |

A handler must let `asyncio.CancelledError` pass after its cleanup, and it must not block the event loop: put
blocking calls into `asyncio.to_thread`.

### Inputs and results

- The database stores the JSON of the input model with its aliases. The worker validates it again and also
  accepts the field names. `enqueue` makes the same check, so an input that the worker could not read raises
  `InvalidInput` at once. A process task gets this JSON on stdin.
- A result is checked against the JSON schema of `output`. Without `output` it can be any JSON value.
- A value that cannot be stored is an error: not JSON, not finite, circular, more than 200 levels deep, with a
  NUL character or a lone surrogate. In error messages and in the output of programs, these characters become
  U+FFFD, so the end of a task can always be stored.
- JSON schema formats are checked (`date-time`, `uri`, `uuid` ...), except `iri` and `iri-reference`: for these
  two, install `rfc3987-syntax`.
- PostgreSQL keeps the value of a number, not its form: `1e20` comes back as the integer
  `100000000000000000000` (a field `int | float` gets an `int`), and its JSON is longer. So a
  [`run.state`](#workflow-runs) near its limit can grow above it when the run opens again, without a change: keep
  such numbers as text there. SQLite keeps the text.

| Value | Limit (UTF-8 bytes of the JSON) | Too large |
|---|---|---|
| input | 1 MiB (`FRONTA_PAYLOAD_CAP`) | `PayloadTooLarge` at the call |
| result | 1 MiB (`FRONTA_RESULT_CAP`) | the task fails with `invalid_result` |
| progress | 64 KiB (`FRONTA_PROGRESS_CAP`) | `ProgressTooLarge` in the handler |
| metadata | as progress | `PayloadTooLarge` at the call |
| error | 64 KiB (`FRONTA_ERROR_CAP`) | is cut |

### Enqueue

```python
task_id = await client.enqueue(
    send_mail,
    Mail(to="a@example.com"),
    retries=4,
    priority=5,
    run_at=datetime.now(UTC) + timedelta(hours=1),
    key="welcome:a@example.com",
    limit_key="customer-7",
    metadata={"source": "signup"},
)
```

The call commits the task and returns its id. The input is an object of the model or a mapping.

| Option | Default | |
|---|---|---|
| `retries` | of the definition | 0 to 2147483646 [more starts](#retries-and-reasons) |
| `priority` | 0 | a 32-bit integer, higher first. Use few different values: 1,000 of them make a claim 3 to 10 times slower, so a time stamp is a bad priority |
| `run_at` | now | a `datetime` with a time zone, from 0001-01-02 to 9999-12-31 UTC |
| `key` | None | 1 to 1024 bytes. While a task of this type with this key is queued or running, the call changes nothing and returns its id. After its end, the same key adds a new task |
| `limit_key` | None | 1 to 1024 bytes, for [`running_per_key`](#limits) |
| `metadata` | None | a JSON value, in `ctx.metadata` and `get_task` |

**A `key` does not stop a double click:** a fast task can end before the second click, and then its key is free
again. Use a unique column in a table of yours, and store the row and the task in one
[transaction](#transactions), here or as in [this web shop](examples/shop/shop.py) with SQLAlchemy:

```python
async with client.transaction() as tx:
    new = await tx.conn.execute(
        "INSERT INTO customers VALUES (%s) ON CONFLICT DO NOTHING", ("b@example.com",)
    )
    if new.rowcount:  # 0 for the second click
        await tx.enqueue(send_mail, Mail(to="b@example.com"))
```

A wrong argument raises `InvalidInput`, which is also a `ValueError`. Names of types, limits and tags have 1 to
255 bytes.

**After an error, nothing is stored, with two exceptions:** the call was cancelled, also by an
`asyncio.timeout`, or the database did not answer to the commit. Then nobody knows it. Repeat such a call only
if its tasks have a `key`. This is true for `enqueue`, `enqueue_many` and the end of a `transaction()`.

`await client.enqueue_many(task, inputs, ...)` adds one task for each input in one commit, all or none, and
returns the ids in the same order. Tasks of one priority also start in this order, as far as the
[start order](#why-a-task-waits) goes.

- `key` and `limit_key` are one value for all, or a sequence with one value or None for each input. If a key
  is taken, also by an input before it in the same call, its id comes back. In a race, this task can have
  ended when the call returns.
- A wrong input raises the error with its position (`inputs[17]: ...`), and nothing is stored.
- One call takes up to 256 MiB of JSON, which the client holds in memory. For more, use several calls in one
  `transaction()`.
- Two calls with the same keys do not block each other for ever. Two transactions with several such calls
  can: then PostgreSQL ends one of them with an error. Use the same order of keys in both.

### Schedules

```python
class Clean(BaseModel):
    days: int


@fronta.task("clean", input=Clean, retries=2)
async def clean(ctx: fronta.Context, job: Clean) -> None: ...


# In your deployment script, like `set_limit`:
await client.set_schedule("clean", "0 3 * * *", clean, Clean(days=30), timezone="Europe/Prague")
await client.remove_schedule("old-report")  # no error if there is none
```

- **A schedule is data in the database**, known by its name. Only `set_schedule` changes it: the start of a worker
  does nothing. The same values again change nothing. New values replace the task that waits. If that one was due
  already, the new one starts in its place. A task that runs goes on.
- **One task at a time.** The next task waits in the queue with its `run_at`, so you see it like each other
  task. When it has ended for good, also after a failure or a cancel, a worker plans the next one, up to about
  `FRONTA_REAPER_INTERVAL_S` later. Times that pass until then are left out.
- **If no worker runs at a time, the task starts once, later.** Times are not made up for one by one.
- `remove_schedule` cancels the task that waits, but not one that runs.
- Any worker can plan the next task, also one that does not have its type.
- `cron` has the five fields minute, hour, day, month and weekday, with `*`, `1-5`, `*/15`, `8-18/2` and `1,15`. Months
  can be `jan` to `dec`, and weekdays `sun` to `sat`; 0 and 7 are Sunday. If day and weekday are both restricted,
  one of them is enough. The shortest interval is a minute.
- `timezone` is an IANA name, by default `UTC`. When the clocks change, a time that the day does not have moves by the
  change (02:30 becomes 03:30), and one that comes twice counts once. An expression with `*` for the hour goes by the
  real time. A system without time zone data needs the package `tzdata`.
- `jitter=600` (seconds or a `timedelta`, at most a day) delays each start by a new random time of up to 10 minutes. Use
  it if many schedules have the same expression. Keep it shorter than the interval: a time that passes meanwhile is
  left out.
- The other options are `retries`, `priority`, `limit_key` and `metadata` of [`enqueue`](#enqueue). The input and the
  metadata must fit into `FRONTA_RUN_STATE_CAP`.
- Each schedule is a [run](#look-at-a-run) of the workflow `fronta.schedule`; its state has the values and the next
  time. To cancel this run removes the schedule, until `set_schedule` creates it again. To stop the tasks for a
  time, [pause](#pauses) the type.
- With a schedule for one of its types, `until_idle=True` does not end: a task always waits.

### Transactions

| Call | Who commits | `conn` |
|---|---|---|
| `client.enqueue(...)` | Fronta, at once | |
| `async with client.transaction() as tx:` | Fronta, at the end of the block; after an exception nothing is stored | a connection of the client, beside those for its other calls |
| `tx = client.bind(conn)` | you | yours |
| `batch` of a [feed](#event-feed) | `batch.ack()` | the one of the feed |

The last three have `enqueue`, `enqueue_many`, [`run`](#workflow-runs) and `conn`, the connection for your own
SQL. Use them only until the block ends, and do not commit or roll back the `conn` of a `transaction()` or a
batch yourself. On PostgreSQL these two are in the mode `READ COMMITTED`.

After a failed statement, PostgreSQL stores nothing of the transaction. If you catch the error and go on, the
end of the block or `ack()` raises `psycopg.errors.InFailedSqlTransaction`. Put a statement that may fail into
a savepoint:

```python
async with client.transaction() as tx:
    await tx.enqueue(send_mail, Mail(to="a@example.com"))
    with contextlib.suppress(psycopg.errors.UniqueViolation):
        async with tx.conn.transaction():
            await tx.conn.execute("INSERT INTO customers VALUES (%s)", ("a@example.com",))
```

`bind(conn)` takes a `psycopg.AsyncConnection` to the database of the client, with any row factory. The client
must be open, on the same event loop. Fronta only inserts the task: it never commits, rolls back or closes
`conn`. If `conn` is in autocommit mode and not in a `conn.transaction()`, each enqueue commits by itself. The
role of your connection needs the rights for the tables in the schema `fronta` and `USAGE` on the sequence
`fronta.tasks_id_seq`.

With SQLAlchemy (`postgresql+psycopg://`), pass the driver connection of the session:

```python
async with AsyncSession(engine) as session, session.begin():
    session.add(Document(body="hello world"))
    raw = await (await session.connection()).get_raw_connection()
    await client.bind(raw.driver_connection).enqueue(word_count, Text(text="hello world"))
```

### Wake-up

A worker that waits starts a new task some milliseconds after the commit, and a scheduled one or a retry at its
time, by the clock of the database.

- After a commit, the client sends a hint with NOTIFY from a connection of its own, and nobody waits for it.
  Workers that share the client need no NOTIFY.
- After `bind(conn)`, nobody tells the client about your commit. It looks at the state of the connection, so
  the task starts later by at most a tenth of the time since the enqueue. If a pool gives `conn` to its next
  user at once, or your code blocks the event loop after the commit, it can be 0.25 s or the time of the block.
- A hint can get lost, for example in a crash. Then the task starts at most about one second later: each worker
  looks at least once per second. The same is true for the events of runs. A running task hears of a lost cancel
  request after at most `heartbeat_s`.

### Lifecycle

A task is `queued`, then `running`, then `succeeded`, `failed` or `cancelled`. A worker *claims* queued tasks
and gets a lease of `lease_s` for each, which it renews at least every `heartbeat_s`. The claim counts as the start:
`attempt` goes up by one before the first line of the handler runs. A retry is the same row.

Each change of a state is one transaction, and the first one wins. A worker that has lost its lease cannot store
anything for this task any more.

#### Retries and reasons

**A task starts at most `1 + retries` times, plus once for each [`requeue`](#operator-actions) and each
shutdown that stopped it.** With the default of 0 only a shutdown starts it again. `reason` in the row says how the
last attempt ended:

| `reason` | The attempt ended because | Next state |
|---|---|---|
| null | the handler returned, or the program ended with exit code 0 | `succeeded` |
| `error` | the handler raised, the program had another exit code, or its sandbox could not start | `queued` after the backoff if a start is left, else `failed` |
| `timeout` | it took longer than `FRONTA_ATTEMPT_TIMEOUT_S`, or `max_seconds` of its sandbox | as `error` |
| `shutdown` | the worker stopped, and the grace period was too short | `queued` at once, and the attempt does not count |
| `worker_lost` | its lease ended | `queued` at once if a start is left, else `failed` |
| `non_retryable` | the handler raised `fronta.NonRetryableError` | `failed` |
| `invalid_input` | the stored input does not match the model of this worker | `failed` |
| `invalid_result` | the result does not match `output`, is too large or cannot be stored | `failed` |
| `cancelled` | somebody cancelled the task | `cancelled` |
| `stopped` | [`decide_start`](#decide_start) returned `Stop` | `cancelled` |

- **A shutdown is no failure of the task.** After a deploy, the task starts again on the next worker, also
  without retries, and its [workflow](#workflow-runs) gets no event. So a task that each deploy stops, because it
  runs longer than the time between deploys, starts again at each deploy without end.
- **`worker_lost` means "perhaps it ran".** The worker was killed, blocked its event loop, or did not reach the
  database for longer than its lease. The handler may have not begun, stopped in the middle, or finished.
  Look at its effects outside before you call `requeue`.
- With retries, two attempts of a task can overlap: a worker that has lost its lease can still run for a
  moment. So a repetition must do no harm.
- The backoff before retry `n` is `FRONTA_BACKOFF_S * 2**(n-1)`, at most one hour, and by chance between the half
  and the whole of it.
- A program cannot say that a repetition makes no sense: each exit code other than 0 is an `error`.
- `error` in the row has `type`, `message` and a `traceback` that can be cut. It stays there after a later
  success.
- If a worker claims a task but does not start its handler, for example at a shutdown, the task goes back and
  no attempt is counted.

#### Cancel and timeout

`await client.cancel(id)` ends a queued task at once. A running one gets a request. A success or a final error
that comes first stays; any other end of the attempt becomes `cancelled`. A queued task that waited for a
[`running_per_key`](#limits) slot lets the next one of its key start. `NotCancellable`: the task has already ended.
A cancel in a [run](#workflow-runs) takes effect at the commit of its transaction.

To stop an attempt after a cancel request, a timeout or at a shutdown, the worker cancels the handler
(`asyncio.CancelledError`) or sends SIGTERM to the program, and waits for `grace_s`. Then it kills the program.
It cannot kill a handler: if this one still runs after `grace_s + kill_timeout_s`, the worker ends its other
tasks and [exits](#stop-a-worker) with status 70.

If the worker cannot renew a lease, it stops the attempt `heartbeat_s / 4` before the lease ends, so that it is
over before another worker starts the task. A program gets SIGKILL at this moment. A handler whose cleanup
takes longer overlaps with the next attempt.

### Limits

A task type names a limit with `limit=`. The numbers are in the database:

```python
await client.set_limit(
    "website", rate=50, per=timedelta(seconds=1), burst=5, running=10, running_per_key=3
)
```

| | |
|---|---|
| `rate`, `per` | `rate` tasks start in each period. In any time `t`, at most `rate * t / per + burst` tasks start |
| `burst` | tasks that can start at the same moment after a quiet time; default: 100 ms of the rate, at least 1 |
| `running` | tasks that run at once |
| `running_per_key` | tasks that run at once for each `limit_key`; a task without one is not counted here |

- All numbers count over all workers and all types that name the limit. The same `limit_key` under two limits
  is two keys.
- **Until somebody sets the limit, its tasks wait.** So a wrong name cannot start tasks without their limit.
  The worker warns at its start.
- **Each call replaces all numbers**, also `fronta limit set`: what you leave out is no limit any more. A limit
  without numbers holds nothing back.
- Call it from a deployment script, or use `fronta limit set website --rate 50 --per 1 --burst 5 --running 10
  --running-per-key 3`. At each start of the application it would overwrite what an operator has changed.
- A change is exact from the return of the call. It stops no running tasks.
- **Limits count claims.** Each claim uses one start of the `rate`, also a retry, and also a claim whose task then
  waits or stops in [`decide_start`](#decide_start) or goes back before its start (a pause, a shutdown). A handler
  begins some milliseconds after its claim. So a service can see a few calls more than the rate permits: at 300 per
  second up to 8, at 50 at most one. If it counts strictly, use a lower rate. `running` counts leases: a worker that stalled for longer than its
  lease can still run a task that is not counted.
- One worker at a time claims tasks of a limit, up to 256 in one claim. To start many short tasks under one
  limit, use few workers with a high `FRONTA_CONCURRENCY`.
- Many waiting tasks of one busy `limit_key` do not slow down the others. With many types (20) under one
  `running_per_key`, each task costs clearly more writes.

`await client.limits()` returns all limits, also those that a type names and nobody has set (`is_set` is
false), with their use: `running_now`, `full_keys` (keys that have reached `running_per_key`) and `next_start_s`
(seconds until the rate permits a start).

### Pauses

`await client.pause(task=name)` or `pause(tag=name)`: after the call, no worker starts a task of this type, or of
any type with this tag, also of a type that is published later. Running tasks go on. `resume` with the same
argument ends this pause; a type starts again when neither its name nor one of its tags is paused. A name that
no type has is accepted, with a warning in the log. `fronta pause` and `fronta resume` do the same.

A change of a pause, of a limit, or of a task type by a deployment waits for the starts that have begun. Until it has
finished, some milliseconds later, no worker starts another task, also of other types. A task that waits for
[`decide_start`](#decide_start) at this moment goes back to its place in the queue, and `resume` brings the question
again.

### Why a task waits

`waiting` in `get_task` says what holds a queued task at this moment, and `stats()` says it for each type:

| `waiting` | |
|---|---|
| `not_published` | no worker has ever had this type: none has started yet, or the name is wrong |
| `scheduled` | `run_at` is in the future (only for a task) |
| `paused` | the type or one of its tags is paused |
| `limit_not_set` | nobody has set its limit |
| `key_limit` | `running_per_key` tasks with its key run. For a type: this holds all its due tasks |
| `parallel_limit` | `running` tasks of the limit run |
| `rate_limit` | the rate permits the next start later |
| `workflow` | it waits for a worker that has the class of its workflow, because of `decide_start` |
| `no_starts` | only for a type: nothing above holds it, but a task is due for more than a minute and none has started in the last minute. Nearly always no worker has the type, or all are busy with long tasks |
| null | it waits for a free place in a worker that has the type. For a type: one may start now, or none is due |

Due tasks start by priority, then by `run_at`, then by id. This order is best effort: it is approximate between
tasks of different limits and between workers, and rarely also within one `limit_key`, after an error at the end of a
task of the key. A type that starts some tasks, but too few, has null: look at its
`oldest_due_age_s`.

### Operator actions

| Client | Terminal | |
|---|---|---|
| `get_task(id)` | `fronta task get ID` | the whole row; `TaskNotFound` if it does not exist or was deleted |
| `list_tasks(type=, state=, key=, run_id=, before=, limit=50)` | `fronta task list` | newest first, without input and result; `before` is the last id of the page before |
| `cancel(id)` | `fronta task cancel ID` | [cancels](#cancel-and-timeout) and returns the state; `NotCancellable` if the task has ended |
| `requeue(id)` | `fronta task requeue ID` | starts a failed or cancelled task once more, now and without retries; `NotRequeueable` in another state, if another active task has its `key`, or if it belongs to a [run](#workflow-runs) |
| `set_limit(...)`, `limits()` | `fronta limit set`, `fronta limit list` | [limits](#limits) |
| `pause(...)`, `resume(...)` | `fronta pause`, `fronta resume` | [pauses](#pauses) |
| `list_runs(...)`, `cancel_run(id)` | `fronta run list`, `get`, `cancel` | [runs](#look-at-a-run) |
| `stats()` | `fronta stats` | what runs, what waits and why |

The commands need the address of the database in `FRONTA_DSN` or `--dsn`. `stats()` reads everything at one moment:

- `types`: for each type `tags`, `limit`, `waiting`, `workflow`, `queued_due`, `queued_scheduled`,
  `queued_parked` (the part of `queued_due` whose key is full), `running`, `oldest_due_age_s`, and
  `lease_ended_s`, the age of the oldest lease that has ended. Every worker looks for such tasks, so if this grows
  over a minute, no worker runs.
- `pauses`, `subscriptions` (`backlog`, `oldest_event_age_s`, `backfill_pending`), and `workflows`
  ([runs](#errors-in-workflow-code)).
- `recent_failures` of the last 15 minutes, counted up to 1,000, and the five `last_failures`.

Its cost grows with the number of waiting tasks and events.

## Worker

`await worker.run()` opens the client, works until SIGTERM, SIGINT or `worker.request_shutdown()`, and returns the
exit status. `fronta worker module:attr` does the same for a `Worker` in your module. It must run in the main
thread. `FRONTA_CONCURRENCY` tasks run at once; one claim takes at most 256 tasks and 512 KiB of input JSON (a
larger input comes alone). With `until_idle=True` it ends by itself, for [tests](#test-your-application). The
object can run again, also on another event loop.

Each worker also looks for the tasks of dead workers, about every `FRONTA_REAPER_INTERVAL_S` and up to 100 each
time, so such a task ends as `worker_lost` up to 20 s after its worker with the default settings, and its place
under a limit is free again. As often, it plans the next tasks of [schedules](#schedules). And each worker deletes
[what is too old](#retention-and-transaction-hygiene).

`FRONTA_LEASE_S` decides how long this takes. A shorter lease helps sooner after a dead worker, a longer one
protects the tasks that run: they lose their attempt if the database is away, or if a handler blocks the event loop,
for longer than the lease. With the default, tasks went on after 10 s without PostgreSQL and were lost after 13 s.
If your database can be away for longer, set 30 and 10, or give the tasks `retries`.

### Stop a worker

1. After the first SIGTERM or SIGINT, the worker claims nothing more and waits for its tasks, for at most
   `FRONTA_GRACE_S`. A second signal ends this wait.
2. It stops what still runs (`shutdown`: the task goes back to the queue and uses no attempt) and stores the
   outcomes. If the database does not answer, it repeats this until 5 s after the grace period.
3. It ends at most about 15 s after the grace period, plus the time that the stopped tasks need
   ([at most](#cancel-and-timeout) `FRONTA_GRACE_S` and 6 times `FRONTA_KILL_TIMEOUT_S`). A name server that does not
   answer can add its own timeout. Let systemd or your container platform wait longer than this.

Run workers under a supervisor that starts them again:

| Status | |
|---|---|
| 0 | a normal stop |
| 70 | a handler ignored its cancellation, or blocked the event loop for longer than `FRONTA_LEASE_S`. After a blocked loop, all tasks of the worker end as `worker_lost` |
| 71 | a part of the worker failed unexpectedly; the log has the reason |
| 72 | the database did not confirm each outcome before the end. The log names the tasks; another worker repeats them or ends them as `worker_lost` |

## Workflow runs

```python
class Report:
    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:
            run.state["words"] += event.result["words"] if event.state == "succeeded" else 0


async with client.run(Report(), "monday") as run:  # opens the run, or creates it
    if not run.state:  # else a second start of this program would add the tasks twice
        run.state["words"] = 0
        await run.enqueue(word_count, Text(text="hello world"), retries=2)

worker = fronta.Worker(client, [word_count], workflows=[Report()])
```

A workflow is an object of your class with `async def on_events(self, run, events)`. The database stores the name
of the class; with `name = "report"` in the class you can rename it while it has open runs. A run is known by
the workflow and an id of yours (`run.id`, 1 to 1024 bytes). A worker can have tasks, workflows or both. Events wait
without a time limit for a worker that has the class; after a minute, the workers write a warning.

### The block and `on_events`

Both have the run for themselves, in one transaction: `run.state`, new tasks, retries and a cancellation commit
together at the end, or nothing after an error.

- `client.run(workflow, id)` opens the run or creates it. If somebody else has it open, it waits;
  `TimeoutError` comes after `statement_timeout_s`. Keep the block short, and do not open the same run in it
  again.
- `tx.run(workflow, id)` does the same in a `client.transaction()`, with `client.bind(conn)` or in a
  [feed batch](#event-feed). An error in the block undoes only the block, but the run stays locked until the
  transaction ends. Open several runs always in the same order: else two transactions can wait for each other
  until PostgreSQL ends one with an error. Also open the runs before you enqueue with a `key` or lock rows in the
  same transaction: a workflow method of the run can wait for these, and then one of the two gets the error.
  Use a transaction in one asyncio task at a time. While the block is open, a Fronta call on it from another task
  (also through another `bind` of the same connection, by any client) raises `RuntimeError`; a call that began
  before the block is not seen, and the block can undo its writes.
- `run.state` is a `dict` of JSON values with at most 64 KiB (`FRONTA_RUN_STATE_CAP`, else `StateTooLarge`). Keep
  ids and counters in it; the results are in the tasks.
- `run.enqueue(...)` and `run.enqueue_many(...)` have the options of [`client.enqueue`](#enqueue). If the `key`
  belongs to an active task outside of this run, they raise `KeyInUse`, because the run would never hear of
  its end. The same if this transaction cancels that task: its key is free only after the commit.
- `await run.retry(event or id, delay=0)` starts a failed or cancelled task of this run once more, without
  further retries. Use it if the class must decide; `retries=` in `run.enqueue` repeats without asking it. It
  returns False if the task already runs again or has ended again since this event.
  `NotRequeueable`: the task has succeeded. `TaskNotFound`: it is not of this run, or it was deleted after
  `retention_s`; then add a new task.
- `await run.cancel_task(event or id)` cancels one task of this run, [like `client.cancel`](#cancel-and-timeout), at
  the commit of the transaction; a rollback, also of a savepoint, undoes it. Until then the task can start or
  end, and its `key` stays taken. Then a queued task ends; a running one gets the request, so it can still
  succeed. The end is an event in both cases. True: the task was open, also if you call it again. False: it
  has already ended. `TaskNotFound` as above. A later `run.retry` of the task drops the cancel.
  [Example](#a-person-with-a-time-limit).
- `await run.cancel()` closes the run for good at once: `on_events` is not called any more, its waiting events
  are dropped, and new tasks and retries raise `RunClosed`. Its open tasks are cancelled at the commit, like
  `cancel_task`. `run.cancelled` says if this was done. A rollback, also of your own savepoint, undoes the
  cancel; then the next call on the run finds it open, and `run.cancelled` becomes False.
- With `client.bind(conn)`, `cancel_task` and `cancel` raise `CancelNeedsFronta`: the cancel must come right
  before a commit of Fronta, else the workers would wait for your code. Instead, enqueue a task in your
  transaction whose end tells the workflow (atomic, and the workflow decides what to undo); or use
  `client.transaction()` with your SQL on `tx.conn` (atomic); or call `client.cancel_run` or `client.cancel`
  after your commit (a crash between the two loses the cancel).
- `run.conn` is the connection of the transaction for your own SQL. Do not commit or roll back. On PostgreSQL, an
  error in your SQL undoes the whole call, also if you catch it, except inside
  `async with run.conn.transaction():`.

### Delivery

Each task of the run that ends for good, also one that `on_events` added, is one `RunEvent`: `id`, `type`, `state`, `reason`, `attempt`,
`finished_at`, `input`, `result`, `error`. Attempts that `retries=` repeats, or that a shutdown stops, are no events.

- **`on_events` can be called again for the same events, for example after an error or a crash. Only its changes
  in the database count once.** So do not call other services in it; enqueue a task that does.
- One call gets up to 256 events or 1 MiB of one run. A run has one call at a time. A worker works on up to
  `FRONTA_WORKFLOW_CONCURRENCY` runs at once and takes them in turns. The end of a task does not wait for them.
- A call can take `FRONTA_WORKFLOW_TIMEOUT_S`. If the method ignores its cancellation, the worker exits with
  [status 70](#stop-a-worker).
- `error` has `type` (the name of the exception class; `ProcessFailed` or `SandboxError` for a program), `message`
  and, from a handler, `traceback`, if the `reason` is `error`, `non_retryable`, `invalid_input` or
  `invalid_result`. After `timeout`, `worker_lost` and `stopped` it has only `message`. After
  `cancelled` it is None or the error of an attempt before, so look at `event.reason` first.

### A person with a time limit

A task that does nothing can be the timer. Its end is an event, and the answer of the person cancels it:

```python
class Order(BaseModel):
    id: str


@fronta.task("deadline", input=Order)
async def deadline(ctx: fronta.Context, order: Order) -> None:
    """Its end is the news."""


class Approval:
    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:  # of a cancelled timer too
            if event.type == "deadline" and event.state == "succeeded":
                run.state["answer"] = run.state["answer"] or "too late"


async def ask(order: Order) -> None:
    async with client.run(Approval(), order.id) as run:
        if not run.state:
            time = datetime.now(UTC) + timedelta(days=3)
            run.state.update(answer=None, timer=await run.enqueue(deadline, order, run_at=time))


async def answer(order: Order, text: str) -> bool:  # for example from your web page
    async with client.run(Approval(), order.id) as run:
        if run.state["answer"] is not None:
            return False  # too late, or the second click
        run.state["answer"] = text
        await run.cancel_task(run.state["timer"])
        return True
```

To start the timer again in the same block, enqueue the new one without the `key` of the old one.

### Errors in workflow code

After an error in `on_events`, or a state that cannot be stored, the same events come again after 0.5 s, 1 s, 2 s
and so on, at most 60 s. Other runs go on. The log has the error, and so have `list_runs` and the `workflows` of
`stats()`: `workflow`, `events`, `oldest_event_age_s`, `failing_runs`, `last_error`, `queued_due`,
`oldest_due_age_s`. After you have started workers with the repaired class, the runs go on by themselves.

### `decide_start`

If the class has this method, a worker calls it before each start of a task of its runs, also before a retry:

```python
from fronta import Run, RunAt, RunEvent, Stop, TaskRow


class Budget:
    async def decide_start(self, run: Run, task: TaskRow) -> RunAt | Stop | None:
        held, spent = run.state["held"], run.state["spent"]  # held: task id -> its reserved cost
        if spent + MOST > BUDGET:
            return Stop("the budget is used up")
        if str(task.id) not in held and spent + MOST * (len(held) + 1) > BUDGET:
            return RunAt(datetime.now(UTC) + timedelta(seconds=1))  # wait for the others
        held[str(task.id)] = MOST
        return None

    async def on_events(self, run: Run, events: list[RunEvent]) -> None:
        for event in events:
            run.state["held"].pop(str(event.id), None)
            if event.state == "succeeded":
                run.state["spent"] += event.result["cost"]
```

- None starts the task. `RunAt(time)` puts it back until this time (a `datetime` with a time zone), and then the
  question comes again. `Stop(text)` ends it as `cancelled` with the reason `stopped`, and `on_events` gets an event
  with the text in `error`. Waiting and stopping use no attempt, but the claim before the question used one start of
  a `rate`: a task that waits often uses up the rate of the others.
- `task` is the row, as from `get_task`. The method can change `run.state`, enqueue and cancel, with the rules of
  `on_events`. A task that an answer before or another transaction has cancelled is not asked; the cancel wins over
  all answers.
- **It can be asked more than once for one start**, for example if the worker dies after the answer, or if somebody
  has paused the type meanwhile. So do not count calls in `run.state`; reserve for each task id, as above.
- After an error, a wrong answer or `FRONTA_WORKFLOW_TIMEOUT_S`, the task waits 10 s with the error in its row,
  and the question comes again. It never starts without an answer.
- While the method decides, the task is `running` with `started_at` null, and uses a place of the worker and its
  limits.
- A worker asks in one transaction for all tasks of a run that it has claimed. So many small runs cost more
  than a large one. To hold many tasks for a long time, use [`pause`](#pauses).
- If a new release of your class gets the method, the tasks from before start without a question. If it loses
  the method, all tasks do.

### Look at a run

`await client.list_runs(workflow=, id=, before=, limit=50)` returns the runs, newest first, with `id`, `key`, `state`,
`cancelled_at`, `failures`, `error`, `not_before` and times. It locks and creates nothing. Here `key` is the id that
your code gave (`"monday"`), and `id` is the number of the row, as in the dashboard, REST, MCP and the terminal:
two workflows can use the same `key`. A run whose tasks have all ended stays `open`; nothing must close it.

`await client.cancel_run(id)` takes the number and does the same as `run.cancel()` in a transaction of its own, so
it also ends a run whose class is gone or fails. It waits for others who have the run open; after `statement_timeout_s` it raises
`TimeoutError` (REST: 503) and has changed nothing. An unknown number raises `RunNotFound`. Nothing else can change
a run from outside: only its own code starts a task again.

## Event feed

A feed tells one consumer, or several that share its name, what happens to tasks. It needs **two lines**: `async
with` opens the subscription, and `async for` reads it. With `async for` alone, Python raises `TypeError: 'async for'
requires an object with __aiter__`.

```python
async with client.subscribe("texts", types=["uppercase"], states=["succeeded"]) as feed:
    async for batch in feed:
        for event in batch.events:
            task = await client.get_task(event.id)
            await batch.enqueue(word_count, Text(text=task.result["stdout"]))
        await batch.ack()
```

- `subscribe(name, *, states=("succeeded", "failed", "cancelled"), types=None, backfill=None, batch_size=256)`
  stores the subscription under its name, so the events also collect while no consumer runs. `types=None` is
  every type. `batch_size` is 1 to 1,000. A call with the same name continues, and its filters replace the old
  ones for new events: consumers that share a name need the same filters.
- An event is a `TaskEvent(seq, id, type, state, attempt, reason)`. There is one for each new state: queued (also a
  retry and a `requeue`), running, and each end. There is none for progress, a cancel request to a running task,
  or an `enqueue` that found its `key` taken.
- **`await batch.ack()` deletes the events and commits** together with `batch.enqueue()`, `batch.enqueue_many()`,
  `batch.run()` and your SQL on `batch.conn`. Without it, and after an error or a crash, the same events come
  again. So your changes in the database happen once, and everything else can happen again.
- A batch holds locks until it ends: first read and do the slow work, then write, then call `ack()`. An event for
  which your code always raises comes again and again: catch the error, store it and go on.
- Several consumers with one name share the events. The order is not exact, also with one consumer.
- Events wait for at most `FRONTA_RETENTION_S`; then workers delete them, with a warning. Watch `backlog` and
  `oldest_event_age_s` in [`stats()`](#operator-actions).
- **If the database restarts, the loop ends with an error:** `psycopg.OperationalError`. On SQLite, a lock that others
  hold for longer than `FRONTA_STATEMENT_TIMEOUT_S` raises `sqlite3.OperationalError`. No event is lost. Let
  systemd or your container platform start the program again, or catch the error, wait a second and call
  `subscribe` again with the same name; the client can stay open.
- `await client.unsubscribe(name)` deletes the subscription and its events, and ends the loops of its consumers. It
  waits for open batches; after `statement_timeout_s` it raises, and you can repeat it. Do not call it at a
  normal restart.
- If you enqueue with `bind` in a transaction with `REPEATABLE READ`, the events follow the filters from the begin of
  this transaction.

A [workflow](#workflow-runs) gets only events of its own tasks. To give it the tasks of others, open its run in a
batch:

```python
async with client.subscribe("reports", types=["uppercase"], states=["succeeded"]) as feed:
    async for batch in feed:
        tasks = [await client.get_task(event.id) for event in batch.events]
        for task in sorted(tasks, key=lambda task: task.metadata["report"]):
            async with batch.run(Report(), task.metadata["report"]) as run:
                run.state.setdefault("words", 0)
                await run.enqueue(word_count, Text(text=task.result["stdout"]))
        await batch.ack()
```

Call `ack()` after the block of `batch.run`. `sorted` gives all consumers one [order of the
runs](#the-block-and-on_events).

### Backfill at registration

A new subscription gets only what happens from now on. `backfill` adds the tasks that are in the database, once,
when the call creates the subscription:

| `backfill` | |
|---|---|
| None or False | nothing |
| True | each task that matches `states` and `types` |
| seconds or a `timedelta`, also 0 | tasks that have ended since then, and all matching queued and running ones |

- It is the state of now, one event for each task, not the history. A live event and a backfill event can tell the
  same: look at `(id, attempt, state)`.
- On PostgreSQL, the first batch waits until all older transactions of this database have ended, also open ones
  of your own process. The log names them every five seconds. Other consumers and workers do not wait. Prepared
  transactions (two-phase commit) are not seen.
- If the consumer stops during a backfill, the next call with this name continues it, also without the argument.
- For another filter with a backfill, call `unsubscribe` first. Tasks that are deleted before the backfill reads
  them are missing.

## Test your application

`sqlite://` is a temporary database of one client, on which everything works as in production:

```python
async def test_page_is_fetched_again() -> None:
    settings = fronta.Settings(dsn="sqlite://", backoff_s=0)
    async with fronta.Client(settings=settings) as client:
        await client.init()
        await client.set_limit("website")  # no numbers: nothing waits
        task_id = await client.enqueue(fetch, Page(url="https://example.com"), retries=1)
        async with asyncio.timeout(10):
            await fronta.Worker(client, [fetch]).run(until_idle=True)
        task = await client.get_task(task_id)
        assert (task.state, task.attempt) == ("succeeded", 2)
```

- `run(until_idle=True)` returns when no task of its types is open and its workflows have all their events. It also
  waits for retries and for tasks with a `run_at`, so set `backoff_s=0`, and do not enqueue for tomorrow. It
  raises `ConfigurationError` if only work remains that cannot go on: a paused type, a limit that nobody has set, an
  `on_events` or a `decide_start` that raises, or a task that needs the `decide_start` of a workflow class that this
  worker does not have. Tasks of types that this worker does not have stay `queued`.
- A task that fails does not raise in the test: look at `state`, `reason` and `error`.
- Workflows: `Worker(client, [fetch], workflows=[Report()])`, then look at `(await client.list_runs())[0].state`.
- The database belongs to the `Client` object, so make a new one for each test. If your code uses the client of its
  module, set `FRONTA_DSN=sqlite://` before its first use; then all tests of the process share one database.
- `run()` needs the main thread, because it handles signals. `asyncio.run`, pytest-asyncio and anyio are fine.
- Your own SQL in `tx.conn` is not the same on both databases. Run the tests that have some on PostgreSQL too:
  create an empty database for them, give its address, and call `client.init()`.
- Process tasks need Linux with `bwrap`, also in tests.

## Sandboxed processes

```python
review = fronta.process_task(
    "review",
    ["/usr/bin/python3", "/opt/tools/review.py"],
    input=Text,
    sandbox=fronta.Sandbox(
        network=["api.example.com:443", "*.example.org:443"],  # default None: no network; or "full"
        max_seconds=600,  # replaces FRONTA_ATTEMPT_TIMEOUT_S; default None
        cpu_seconds=3600,  # this and the next four are the defaults
        memory=2 << 30,  # bytes; None: no limit, also for cpu_seconds and max_pids
        max_pids=256,  # processes and threads
        disk=256 << 20,  # bytes, for each of /work, /tmp and /dev/shm
        max_output=256 << 10,  # bytes that are kept, for each of stdout and stderr
        files=[*fronta.Sandbox().files, "/opt/tools"],  # it can read them; default: the system
        env={"MODE": "strict"},  # more environment variables; default: none
    ),
)
```

- **The host** needs `bwrap` (package `bubblewrap`) and unprivileged user namespaces; a container needs seccomp and
  AppArmor rules that permit them. A worker tries each sandbox at its start and refuses to run if one does not work.
- **The program** gets the JSON of the input on stdin, the private directory `/work`, and `FRONTA_TASK_ID`,
  `FRONTA_ATTEMPT`, `FRONTA_WORKER_ID` and `FRONTA_SANDBOX_ID` in its environment.
- **The result** is `{"exit_code", "stdout", "stderr", "truncated"}`. More output than `max_output` is thrown away and
  `truncated` is true. With another exit code than 0, the same values are in `error`, and `message` says what the
  sandbox has refused or stopped: `exit code 1; example.net:443 is not on the network list`. After a success, the
  log of the worker says it.
- **Its end:** after `max_seconds` or a cancel request, all its processes get SIGTERM, and SIGKILL after
  `FRONTA_GRACE_S`. They also end with the worker. The place of the task is free only when all are gone.

### Threat model

The program may be hostile: its input can have taken it over, or a model wrote it. It must not reach a host
that is not on the list, a private address, the database, or the files, environment and secrets of the worker, and it
must not use more than its limits. The application that defines the task and the kernel are trusted.

- **Namespaces** for users, processes, files, network, IPC and host name. No nested ones, no capabilities.
- **Files:** only `files`, read-only. A path of yours must exist and cannot be below `/work`, `/tmp`, `/dev` or
  `/proc`. The program writes only to memory, never to the host.
- **Environment:** PATH, HOME, LANG, `FRONTA_*`, the proxy and `env`, which cannot set `FRONTA_*`. The process list of
  the host does not show the values.
- **System calls** (x86-64 and ARM64): sockets only of the families UNIX, INET, INET6 and NETLINK; no `io_uring`, no
  kernel keyring, no 32-bit programs.

### Network list

The worker runs an HTTP proxy for the sandbox and sets `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, also in lower
case. A program that ignores them has no network. Node.js needs `env={"NODE_USE_ENV_PROXY": "1"}`. The public CA
certificates of the host are readable.

- An entry is a host and a port. `*.example.org:443` opens all names below `example.org`, not `example.org` itself.
  Write other names than ASCII in their `xn--` form.
- A name opens only public addresses, and none of the host itself. To open a private one, list the address
  (`10.0.0.5:8080`, `[fd00::5]:8080`); if the program uses a name for it, list both.
- Plain HTTP ends the connection after each answer, and `ws://` needs a client that uses `CONNECT`.
- For each sandbox: 32 connections at once, 2,000 reads of up to 64 KiB in a second, 8 name lookups at once (64
  in the worker). What is over this waits. A lookup without an answer ends after 30 s.
- `"full"` is the network of the host without any filter, with its local services and private networks.

### Limits of a sandbox

| | Worker with its own cgroup | Otherwise |
|---|---|---|
| `memory` | the whole sandbox, with its files; no swap | the private memory of each process |
| `cpu_seconds` | the whole sandbox | each process, rounded up to seconds |
| `max_pids` | the whole sandbox | the whole sandbox, but no limit if the worker runs as root |
| `disk` | the content of files; `memory` counts all of a file | only the content of files |
| `max_seconds`, `max_output` | the whole sandbox | the whole sandbox |

The worker says at its start which column is true. It needs a cgroup v2 with the controllers `memory` and `pids`
that belongs to it alone. With systemd:

```ini
[Service]
ExecStart=/opt/app/.venv/bin/fronta worker tasks:worker
Delegate=yes
```

In a terminal: `systemd-run --user --scope -p Delegate=yes fronta worker tasks:worker`.

Without a cgroup, a process over `cpu_seconds` ends with the exit code 152. And `memory` then also counts memory
that a program only reserves: Node.js with four or more worker threads ends with `Failed to reserve virtual memory
for CodeRange` and needs a higher `memory` or None. Each thread counts with its stack, 8 MiB on every host.

### What the sandbox does not do

- **The kernel is shared.** A hole in the kernel opens the sandbox. For the code of strangers, put the worker into
  a virtual machine.
- **A listed host gets what the program knows.** The proxy does not look into TLS. A CDN can pass requests on to
  other hosts, and a listed service can accept uploads. Do not give the program a secret that these may not have.
- **Without a cgroup of its own, the limits are weak** against a hostile program: 256 processes can each use
  `memory` and `cpu_seconds`, and shared memory counts nowhere. Millions of empty files take several GiB of the
  kernel.
- **`files` opens what is there**, also a UNIX socket. Do not list a home directory, `/run` or a path with secrets.
- A flood of output or connections takes a part of one core of the worker, and up to 64 descriptors for each
  sandbox. Disk and network traffic have no limit over time.
- The program can see the id of the worker, which has the host name in it, the kernel version, the CPUs and the
  memory of the host.

## Machines for agents

**Experimental.** A small Linux computer for each key, for example for each chat of an agent. It starts with the
first command. It stops when nobody uses it, and its folder `/work` is there again at the next command, also months
later. One application can use all three ways to run work:

| | Function (`@fronta.task`) | [Process task](#sandboxed-processes) | Machine |
|---|---|---|---|
| For | your own code | a program that you do not trust | an agent that works with a shell |
| Runs in | the worker | a `bwrap` sandbox on Linux, next to the worker | Docker, or a virtual machine at Cloudflare |
| Starts | in a running worker | clean, for each task | once for each key; its commands build on each other |
| Files | those of the worker | gone at the end | `/work` stays, also for months |

```python
from fronta.machines.docker import DockerMachines

machines = DockerMachines("my-agent-image", name="myapp")


class Chat(BaseModel):
    id: str  # a uuid4, never used again


class Script(BaseModel):
    chat_id: str
    command: str


# For slow commands. `running_per_key=1` and `limit_key=chat_id` run one at a time in each chat.
@fronta.task("run_script", input=Script, limit="chat")
async def run_script(ctx: fronta.Context, script: Script) -> dict[str, object]:
    result = await machines.run(script.chat_id, script.command, timeout_s=1800)
    return result._asdict()


@fronta.task("delete_machine", input=Chat)
async def delete_machine(ctx: fronta.Context, chat: Chat) -> None:
    await machines.delete(chat.id)


async def delete_chat(chat: Chat) -> None:
    async with client.transaction() as tx:
        await tx.conn.execute("DELETE FROM chats WHERE id = %s", (chat.id,))
        await tx.enqueue(delete_machine, chat, retries=20)  # its files go when this has run
```

The machines are independent of the queue. Your API process calls them directly, so that a short command does not
wait and its output reaches the browser at once. A task calls them for slow commands, and for the delete.

| Call | What it does |
|---|---|
| `await machines.run(key, command, stdin=b"", timeout_s=120, max_output=1 << 20, on_output=None)` | Runs a shell command in `/work` as the user 1000. Returns `exit_code`, `output` (stdout and stderr) and `truncated`. `await on_output(text)` gets the output while it runs |
| `await machines.read(key, path)`, `await machines.write(key, path, data)` | A file as `bytes`, at most 32 MiB. A write replaces the whole file or nothing |
| `await machines.delete(key)` | Deletes the machine and its files. You can repeat it |

- **A key** has 1 to 100 letters, digits, `-` and `_`. **Never use one again for another chat**, else it finds the old
  files until the delete has run. Row numbers can come back, so store a `uuid4` with the chat. Whoever can choose the
  key can reach the files: take it from your own row, after you have checked its owner.
- **Each command is a new shell.** `cd` and variables do not stay, files and programs in the background do. Outside of
  `/work`, nothing is safe. A program in the background ends when the machine stops.
- **Several commands can run at once** in one machine. If they must not, make them tasks with a
  [limit](#limits) for each key.
- **The end of a command:** exit code 124 after `timeout_s`, 137 if it was killed. If your call is cancelled, or
  `on_output` raises, the command is stopped.
- **`fronta.MachineError`** says that there is no result. The command can have run, so repeat only what does no harm.
- **After a delete**, a command with the same key makes a new, empty machine. End the work of a chat before you delete it.

### Docker

`DockerMachines(image, name="fronta", network=False, memory="1g", cpus=1, max_pids=512, idle_s=600, options=())`

- For development and tests, it needs only the program `docker`. Each key is one container and one volume, both with the
  name `{name}.{key}`. The user 1000 must own `/work` in the image. Start with the
  [Dockerfile](cloudflare/Dockerfile) for Cloudflare: then both run the same.
- `network=True` opens the whole network, also your private one. There is no list of hosts.
- A container ends `idle_s` after the time limit of its last command. New settings and a new image count from its next
  start.
- **In production**, a normal container is a weak wall against hostile commands, because it shares the kernel. Take a
  server that has nothing else, with Docker and [gVisor](https://gvisor.dev/docs/user_guide/install/), and set
  `options=["--runtime=runsc"]` and `DOCKER_HOST=ssh://user@server` for your program. Each command is an SSH
  connection: raise `MaxStartups` of its `sshd` (default 10). Whoever has the SSH key controls that server. The files
  are only on its disk, without a limit for each key, so watch its space and make backups. A hostile command can keep
  its own container running.

### Cloudflare

`CloudflareMachines(url, token)` needs `fronta[cloudflare]` and is opened with `async with`. Each key is a virtual
machine with its own kernel, behind a small Worker in your account. It needs the plan Workers Paid. You pay for the
memory while a machine runs, and for the CPU in use.

1. Copy the folder [cloudflare](cloudflare/wrangler.jsonc) of this repository into your project. Set a name, the hosts that a
   machine can reach, and the size in `wrangler.jsonc`, and your packages in `Dockerfile`.
2. `npx wrangler r2 bucket create fronta-machines`
3. `npx wrangler deploy`
4. `npx wrangler secret put TOKEN` with a long random value, which your application also gets. Until then, the
   Worker refuses all requests.

- **Files:** `/work` is copied to your R2 bucket `SAVE_S` (30 s) after the last command, and again before the machine
  stops, `IDLE_S` (10 min) after it. If Cloudflare loses the machine before, the changes since the last copy are lost.
  During a copy, new commands wait and the programs in the background stand still.
- **The bucket** keeps one copy for each key, without an end date. Do not change or expire it. Parts of an upload that
  failed are deleted by R2 after 7 days, also after a `delete`.
- **Network:** only HTTPS to the hosts in `HOSTS`. The Worker opens the TLS connection and checks the host name again.
  `SSL_CERT_FILE` and similar variables give the programs its certificate. A host that accepts uploads is a way out for the
  files of a chat.
- **EU:** set `JURISDICTION` to `eu` and create the bucket with `--jurisdiction eu`, before the first use.
- A command that writes 64 MiB more than `max_output` is killed.
- **An update** with `npx wrangler deploy` does not stop machines. One with a running command can stay on the old version
  until the command ends. A new image counts from the next start of a machine.
- It uses functions that are in beta at Cloudflare.

## Server

`fronta server` serves the dashboard at `/`, REST under `/api/v1` and MCP at `/mcp`. It needs only the database and an
extra (the table has all of them):

| Install | For |
|---|---|
| `fronta` | the client, the worker and the other commands |
| `fronta[server]` or `fronta[dashboard]` | the server without `/mcp`; both are the same |
| `fronta[mcp]` | the server with `/mcp` (streamable HTTP) |
| `fronta[cloudflare]` | [machines at Cloudflare](#cloudflare) |
| `fronta[bubblewrap]` | no packages; `bwrap` comes from the [operating system](#sandboxed-processes) |

| | REST | MCP tool |
|---|---|---|
| task types | `GET /task-types` | `list_task_types` |
| enqueue | `POST /tasks` `{type, input, retries?, priority?, run_at?, key?, limit_key?, metadata?}` → 201 `{id}` | `enqueue` |
| a task | `GET /tasks/{id}` | `get_task` |
| tasks | `GET /tasks?type&state&key&run_id&before&limit` → `{items, next}` | `list_tasks` |
| cancel, requeue | `POST /tasks/{id}/cancel`, `/requeue` → `{id, state}` | `cancel`, `requeue` |
| [runs](#look-at-a-run) | `GET /runs?workflow&key&before&limit` → `{items, next}` | `list_runs` |
| a run, with `state`, undelivered `events` and `tasks` | `GET /runs/{id}` | `get_run` |
| cancel a run | `POST /runs/{id}/cancel` → `{id, cancelled}` | `cancel_run` |
| limits | `GET /limits` | `limits` |
| set a limit | `POST /limits` `{name, rate?, per?, burst?, running?, running_per_key?}`; `per` in seconds | `set_limit` |
| pause, resume | `POST /pause`, `/resume` `{task}` or `{tag}` → `{paused_types}`: all that are paused now | `pause`, `resume` |
| stats | `GET /stats` | `stats` |

`GET /api/v1/openapi.json` describes all of it. The rules are those of the [client](#operator-actions). `enqueue` checks
the input against the stored JSON schema, so a worker must have published the type. `before` is `next` of the page
before.

| Status | |
|---|---|
| 401 | the token is missing or wrong |
| 404 | no such task, run or type; a pause of a name that no type has |
| 409 | cannot be cancelled or requeued now |
| 413 | the input or the request (caps of input and progress, and 64 KiB) is too large |
| 422 | a wrong value, an unknown field or query parameter |
| 503 | the database did not answer (`Retry-After`), or somebody has the run open. The work can be done already: give an enqueue a `key` if you repeat it |

MCP reports the same as tool errors.

**Access.** The server does not start without `FRONTA_SERVER_TOKEN` (printable ASCII without spaces). Each request
needs `Authorization: Bearer <token>`, except the page at `/` and its files, which tell nothing about the system. The page
asks for the token and keeps it in the local storage of the browser until "Sign out". Who has the token can do
everything. The server listens on 127.0.0.1 and has no TLS: put it behind a reverse proxy.

**The dashboard** first says if the system is healthy, and if not, what blocks. It shows the tasks, the runs, the
limits and the pauses, and it can enqueue, cancel, requeue, pause and set a limit.

### Reverse proxy

`/mcp` accepts only known `Host` and `Origin` headers, against DNS rebinding: those of the local host and these:

```bash
export FRONTA_SERVER_ALLOWED_HOSTS=fronta.example.com             # with commas; a bare host is any port
export FRONTA_SERVER_ALLOWED_ORIGINS=https://fronta.example.com   # for MCP clients in a browser
```

```nginx
location / {
    proxy_pass http://127.0.0.1:8000;
    proxy_set_header Host $host;
    proxy_http_version 1.1;
    proxy_buffering off;  # /mcp streams events
}
```

Other hosts get 421, other origins 403. If the server listens on another address than the local host and no host is
listed, it does not check this. The server does not close a connection that sends nothing: if others can reach it,
the proxy needs time limits for headers and bodies, as nginx has.

## Configuration

Everything comes from `FRONTA_*` variables or from `fronta.Settings(...)`, with the names in lower case and without
the prefix. Wrong values are an error at the start. Times are in seconds, sizes in bytes.

| Variable | Default | |
|---|---|---|
| `FRONTA_DSN` | | the address of PostgreSQL (`postgresql://...`) or [SQLite](#sqlite) |
| `FRONTA_CONCURRENCY` | 10 | tasks that a worker runs at once |
| `FRONTA_POOL_SIZE` | 4 | connections of a client for its calls, and as many again for open `transaction()` blocks |
| `FRONTA_CONNECT_TIMEOUT_S` | 10 | for a connection |
| `FRONTA_STATEMENT_TIMEOUT_S` | 30 | for a statement of Fronta; an answer can take the sum of both. On PostgreSQL it also limits each of your statements on a connection of Fronta (`tx.conn`, `run.conn`, `batch.conn`): `QueryCanceled`. On your own connection with `bind(conn)`, only your limit counts |
| `FRONTA_ATTEMPT_TIMEOUT_S` | 3600 | for an attempt; `timeout_s` of the [definition](#definitions) or `Sandbox(max_seconds=)` replaces it |
| `FRONTA_BACKOFF_S` | 1 | before the first [retry](#retries-and-reasons), 0 to 3600 |
| `FRONTA_GRACE_S` | 30 | time to end for a stopped attempt |
| `FRONTA_KILL_TIMEOUT_S` | 5 | for each step of a hard stop |
| `FRONTA_LEASE_S`, `FRONTA_HEARTBEAT_S` | 15, 5 | the lease of a running task, and its renewal. `heartbeat_s` is at most half of `lease_s`; a lease under 0.16 s can be refused |
| `FRONTA_REAPER_INTERVAL_S` | 3 | how often a worker looks for tasks of dead workers and plans [schedules](#schedules) |
| `FRONTA_WORKFLOW_CONCURRENCY` | 4 | runs for which a worker calls `on_events` at once, and as many for `decide_start` |
| `FRONTA_WORKFLOW_TIMEOUT_S` | 30 | for one call of these methods |
| `FRONTA_RETENTION_S`, `FRONTA_RUN_RETENTION_S` | 7 days, 90 days | [what is deleted](#retention-and-transaction-hygiene) |
| `FRONTA_PURGE_INTERVAL_S`, `FRONTA_PURGE_BATCH` | 600, 1000 | how often, and rows in one step |
| `FRONTA_PAYLOAD_CAP`, `FRONTA_RESULT_CAP`, `FRONTA_PROGRESS_CAP`, `FRONTA_ERROR_CAP` | 1 MiB, 1 MiB, 64 KiB, 64 KiB | [sizes](#inputs-and-results) |
| `FRONTA_RUN_STATE_CAP` | 64 KiB | `run.state` |
| `FRONTA_LIST_PAGE_SIZE`, `FRONTA_LIST_PAGE_MAX` | 50, 200 | a page of a list of the server |
| `FRONTA_SERVER_HOST`, `FRONTA_SERVER_PORT`, `FRONTA_SERVER_TOKEN` | 127.0.0.1, 8000, | the [server](#server) |
| `FRONTA_SERVER_ALLOWED_HOSTS`, `FRONTA_SERVER_ALLOWED_ORIGINS` | | for `/mcp` behind a [proxy](#reverse-proxy) |
| `FRONTA_BWRAP_PATH` | `bwrap` | the program for the sandbox |
| `LOG_LEVEL_OURS`, `LOG_LEVEL_LIBS` | INFO, WARNING | the log of the commands, for Fronta and for libraries |

## Database

### Initialization and upgrades

`fronta db init` or `await client.init()` creates the schema `fronta`; you can repeat it. The role needs the right to
create it. `--timeout` (300 s) also covers the wait for locks. `fronta db sql` prints the same SQL for a review.

**There is no migration.** Workers, the server and feeds refuse a database with the tables of another release and say
what to do; a client that only enqueues does not check it. To change over:

1. Stop what enqueues. Let the old workers empty the queue, then stop them, the consumers and the server.
2. Take a new, empty database, or drop the schema: `DROP SCHEMA fronta CASCADE` deletes all tasks, results, runs and
   events.
3. Install the new release everywhere, run `fronta db init`, and start the workers first.

The [changelog](CHANGELOG.md) says if a release has other tables.

### SQLite

| Address | Database |
|---|---|
| `sqlite:///app.db` | a file, relative to the working directory |
| `sqlite:////srv/app.db` | a file with an absolute path |
| `sqlite://` | a temporary file of this client, for tests; it goes with the client |

There is no `:memory:` mode and there are no parameters in the address. `fronta db init` or
`await client.init()` creates the tables `fronta_tasks`, `fronta_limits` and others, also in a file that
has the tables of your application. Workers, the server and the CLI take the same address. Psycopg is
not imported. Fronta is tested with SQLite 3.50.4, and with 3.46.1 for an application that writes to the same
file. It refuses versions before 3.37, the first one with `STRICT` tables.

**What is different.** Tasks, limits, pauses, retries, leases and the server work as on PostgreSQL.
Workflow runs and feeds keep their promises, with the rules below. All processes must run on one machine, on a
local disk. The file is in WAL mode: a backup needs `VACUUM INTO` or the backup call of SQLite, not a copy of
the file while a process uses it. Do not delete, move or replace the file while a process uses it: from then
on each call raises `sqlite3.OperationalError`, until you restart the processes.

**Wake-up.** There is no NOTIFY. Each worker looks every 50 ms if the file has a new commit, so it also
hears of your own commit after `bind`. It starts scheduled tasks, retries and the tasks of a rate exactly on
time, [as on PostgreSQL](#wake-up).

**Feeds.** `client.subscribe()` keeps the promises of the [event feed](#event-feed). Its batches are different,
because the only lock is the one for the whole file:

| | PostgreSQL | SQLite |
|---|---|---|
| An open batch | locks its events | marks its events for `lease_s` and renews the mark every `heartbeat_s` |
| The events of a consumer that was killed (`kill -9`) come again | within 1 s | after at most `lease_s` (15 s); newer events can come before them |
| From the first `batch.enqueue`, `batch.run` or `batch.conn.execute`, also of a `SELECT`, to the end of the batch | others work on | all other writers of the file wait |

On both, the end of the loop, an error and a cancellation give the events back at once. `client.close()` does
this on SQLite; on PostgreSQL an open batch can still be acknowledged after it. If a consumer stood still for longer than `lease_s` and another one has its events, the first use of the batch or
`ack()` raises `RuntimeError`, and nothing of the batch is stored. A backfill waits for no older transactions.

**Workflow runs.** A [run](#workflow-runs) has no lock of its own, only the one for the whole file:

- `client.run()` takes the lock when it opens the run, so all writers wait until the block ends. Who waits for
  longer than `FRONTA_STATEMENT_TIMEOUT_S` gets `sqlite3.OperationalError`, not `TimeoutError`.
- `on_events` and `decide_start` take it with their first write: `run.enqueue`, `run.retry`, `run.cancel_task`,
  `run.cancel` or any SQL on `run.conn`. `run.state` is stored at the end. So compute first and write last. Code
  that keeps the lock for longer than a third of `FRONTA_LEASE_S` fails.
- If somebody else changes the run before this first write, the method is called again with the new state and the
  new events. This is no error, and nothing of the call before is stored. With several busy worker processes
  it is frequent: with four, two of three calls, at the same number of tasks per second. After three such
  calls in a row, the next one takes the lock at its begin, so each run goes on.
- In these methods, use `run`. A write with a `client` would wait for itself, so it raises `RuntimeError`.
- An error in your SQL on `run.conn` undoes only this statement. If you catch it, the rest is stored.

**One writer.** SQLite permits one write transaction at a time for the whole file:

- Keep your own write transactions shorter than a third of the lease. During this time no task starts,
  ends or renews its lease. A `client.transaction()` takes the write lock at its begin.
- Inside `async with client.transaction() as tx`, use `tx.enqueue`, and in a feed batch `batch.enqueue`. A
  `client.enqueue` in the same asyncio task would wait for itself, so it raises `RuntimeError`.
- A write that has no lock or no end within `FRONTA_STATEMENT_TIMEOUT_S` raises `sqlite3.OperationalError`
  with the path and the reason, and nothing of it is stored. The same is true for a full disk. Workers go on
  when the cause has gone. Only a commit that has begun cannot be stopped: the call waits for it, as long
  again, and then the error says that nobody knows if the write is stored.
- A failed statement changes nothing, and the transaction can go on. But after an `INSERT OR ROLLBACK` that
  ends the transaction, or a cancelled call in it, each further call in the `transaction()` block and its
  end raise `sqlite3.OperationalError`, and nothing is stored. In a feed batch, `ack()` raises it, and the
  events come again with the next batch.
- Fronta calls SQLite only from its own threads, never on the event loop. Calls that wait at the same
  moment share one commit. Busy workers leave the lock free for a fifth of the time, so that your own
  connections get it within their usual 5 s.
- `enqueue_many` is one statement, with the [same promises](#enqueue). What is said there about
  savepoints, deadlocks and rights is about PostgreSQL only. The call holds the lock until all its tasks
  are stored: for 10,000 tasks 0.1 to 0.4 s, for 100,000 tasks 1 to 4 s (the most if each has a `key` and
  a `limit_key`; on a machine with much other work). If this is too long for the others, use several
  calls.

**Commits.** A file uses `synchronous=FULL`: an answer means that the commit survives a power loss.
`sqlite://` does not wait for the disk.

**`tx.conn`** runs your SQL in the dialect of the database: `?` on SQLite, `%s` on PostgreSQL.
`await tx.conn.execute(sql, params)` gives a cursor with `fetchone`, `fetchall` and `async for`.

**`client.bind(conn)`** takes a `sqlite3.Connection`, an `aiosqlite.Connection` or the driver connection of a
SQLAlchemy session over aiosqlite ([same lines](#transactions) as for PostgreSQL). The task commits with your
transaction. In the default mode of these drivers the enqueue opens it. If a connection commits each
statement by itself (`isolation_level=None`, `autocommit=True`), `bind` raises `ConfigurationError` before it
writes; execute `BEGIN IMMEDIATE` first. Three traps:

- If your transaction reads before it writes, begin it with `BEGIN IMMEDIATE`. Else the write fails with
  "database is locked" when another process has written in between.
- With an SQLAlchemy `AsyncConnection`, call `begin()` before you take the driver connection. Without it,
  SQLAlchemy does not know about the transaction and its `commit()` does nothing.
- **A plain `sqlite3` connection waits for the lock on your event loop.** If the lock belongs to somebody who
  needs the same loop to reach the commit, both wait until "database is locked", or until the worker ends with
  exit code 70. That can be an `on_events` or a `client.transaction()` of this process, or your own request.
  `aiosqlite` does not block the loop. With `sqlite3`:
  - In a process with a `Worker`, write in a thread (`asyncio.to_thread`). For `bind`, open the connection with
    `check_same_thread=False`, execute `BEGIN IMMEDIATE` in a thread, and go on in the event loop.
  - Until your commit, `await` only calls of Fronta on this connection: they never give control back to the loop.

In `on_events` and `decide_start`, write with `run.conn`, not with a connection of your own: that one can wait for
the lock that the run holds.

**Speed** (commit 5 ms): about 2,100 tasks without work per second with `FRONTA_CONCURRENCY=64`, also with more
processes; 143 enqueues per second one after another, 4,800 at the same time; from the enqueue to the start 21 to
37 ms. One consumer gets 14,400 events per second with `batch_size=256`. An idle worker writes nothing and looks at
the file every 50 ms (1% of a core). All numbers: [benchmarks/RESULTS.md](benchmarks/RESULTS.md).

### PostgreSQL configuration

Fronta changes no setting of the server. This is a starting point for a server with at least 8 GiB for PostgreSQL:

```ini
shared_buffers = 2GB
max_wal_size = 4GB
backend_flush_after = 256kB
bgwriter_flush_after = 256kB
fsync = on
synchronous_commit = on
full_page_writes = on
```

On a host for PostgreSQL alone, begin with 25% of the memory for `shared_buffers`. The last three keep stored tasks
after a power loss: leave them on, also for a benchmark. `max_wal_size` is no limit for the disk.
[Memory](https://www.postgresql.org/docs/18/runtime-config-resource.html),
[WAL](https://www.postgresql.org/docs/18/runtime-config-wal.html).

Count these connections for `max_connections`. `pg_stat_activity` shows the names:

| `application_name` | Number |
|---|---|
| `fronta-client` | up to `pool_size` for each client |
| `fronta-transaction` | up to `pool_size`, from the first `client.transaction()` on |
| `fronta-hints` | 1, from the first commit on |
| `fronta-renewal`, `fronta-listener` | 1 each in a worker |
| `fronta-workflow` | up to `workflow_concurrency` in a worker with workflows; twice as many with `decide_start` |
| `fronta-feed` | 1 for each open feed |
| `fronta-init` | during `fronta db init` |

After a lost connection, each of them tries again at most about once per second. All but `fronta-transaction` and
`fronta-workflow`, which run your SQL, have `client_min_messages = warning`: Fronta reads no notice, and plans that
the server logs for its clients could fill the socket of a claim while it holds the lock of all claims.

### Retention and transaction hygiene

- Workers delete finished tasks, cancelled runs and events of feeds after `FRONTA_RETENTION_S` (7 days), and runs that
  nobody has opened and that have no open task and no event after `FRONTA_RUN_RETENTION_S` (90 days). Open tasks stay, and
  so does a task of a run until `on_events` has got its event.
- Choose the retention for your load: 100 tasks per second for 7 days are 60 million rows. The files of PostgreSQL do
  not shrink, but the space is used again.
- **Keep your transactions short**, also feed batches and blocks of a run. An open transaction anywhere in the same
  database keeps PostgreSQL from cleaning up, so claims get slower. `idle_in_transaction_session_timeout` ends forgotten
  ones; Fronta does not.
- Watch the number of waiting tasks and the age of the oldest one in [`stats()`](#operator-actions), long
  transactions, and the waits for the disk.
- You can read the tables with SQL. A query for a state uses the index only if it contains `state <> 'succeeded'`.

- What Fronta itself costs, measured on one machine: [benchmarks/RESULTS.md](benchmarks/RESULTS.md). A limit on a type
  costs a claim more than half of its speed there (4 workers: 19,000 tasks per second without a limit, 8,700 with
  `running`); an idle PostgreSQL worker makes 3 to 6 statements per second.

## Security

- **Database.** Inputs, results, progress and errors are in your database as JSON without encryption.
- **Server.** A token, and only the local host by default: [access](#server).
- **Sandbox.** It holds a hostile program as far as the shared kernel does:
  [what it does not do](#what-the-sandbox-does-not-do).
- **Functions** run in the worker with all its rights. They are trusted code.

Report vulnerabilities privately to the maintainer named in `pyproject.toml`, not in a public issue.
