# Fronta reference

Details behind the [README](README.md): scope, the task model and its state machine, the
event feed, the sandbox, the server, configuration, database operation, guarantees and the
security model. Pre-1.0, minor versions may change any of it; see the [changelog](CHANGELOG.md).

## Scope and non-goals

- Python client (enqueue, transactions, task lookup, cancel, durable event subscriptions, limits,
  pause/resume, requeue, stats),
  asyncio and sandboxed-process executors, PostgreSQL queue, `fronta worker`, `fronta server`
  (REST + MCP + dashboard), `fronta db`, `fronta stats`, `fronta task`, `fronta run`, `fronta limit`, `fronta pause`
  and `fronta resume`.
- Hosts: Linux and macOS for the client, the server and asyncio-only workers; Linux for workers
  containing process tasks.
- Backward compatibility with older Fronta releases or schemas is not supported, and there is no
  migration ([upgrades](#initialization-and-upgrades)).
- Non-goals: cron; workflows (no DAG engine, dependencies, automatic triggers, durable steps,
  suspend or signals); inline execution; priority aging; tenant fairness; task
  expiry; cancellation propagation to children; exactly-once external effects; global ordering;
  other databases than PostgreSQL and SQLite; non-Linux sandboxing; result streaming; multi-tenancy; Windows.
  Task and event tables are unpartitioned; retention deletes old rows in batches.

## Architecture

- PostgreSQL is the only infrastructure. Fronta lives in the application's database, schema
  `fronta`. Version 18 is the default; 16 and later are supported.
- Rows are the durable truth. Every state change is one statement (or one bounded batch
  statement) with a precondition; matching feed rows are inserted in the same statement.
  The first committed transition wins; a write whose precondition fails affects 0 rows and the
  writer discards its outcome.
- Claims use `SELECT ... FOR UPDATE SKIP LOCKED`. A running task holds a lease renewed by
  heartbeats. The worker makes a fresh random execution token for every claim; all tasks of the
  claim carry it until the end of their attempts. Every worker write (heartbeat, progress, outcome)
  requires the matching task id and token. No session advisory locks are used; a claim holds one
  transaction-level advisory lock on its token, for which only the release of a lost claim waits.
  Timestamps come from the database clock; lease stamps use `clock_timestamp()` when the row is
  written, after any lock wait, so a claim never returns a partly consumed lease.
- LISTEN/NOTIFY is only a hint to look at the rows: a crash can lose hints, but never a task or an
  event. [How workers learn of a task](#wake-up).
- Fronta-owned connections are autocommit and pin `read committed`, independent of the DSN or
  database defaults. A single statement is one round trip; multi-statement operations open an
  explicit transaction. Caller-owned connections keep their settings.
- Routing is by task type only; there are no named queues. Task definitions and executables
  live on workers; PostgreSQL stores JSON inputs, state and results.
- A task starts at most `1 + retries` times, plus once for each `requeue`. With `retries=0` it never
  starts twice. With retries, duplicate and overlapping executions are possible (a stalled worker
  past its lease may still be running), so such handlers must be idempotent.

## Client

`fronta.Client(dsn=None, *, settings=None)` is one database. Everything goes through it: nothing is
global, so two clients for two databases can live in one process, and closing one does not affect
the other. Without `settings`, the `FRONTA_*` variables are read when the client is first used, so
a module can create its client at import time; `dsn` replaces the DSN of the settings.

- `async with client:` or `open()` / `close()`. `open()` connects, and raises when the database
  cannot be reached within `connect_timeout_s`. If a connection attempt still runs at that moment,
  `open()` first waits for its end, at most five seconds; the PostgreSQL driver gives one attempt at
  least two seconds. Every `open()` needs its `close()`: the client stays connected until the last
  of its users has closed it, so an application and its `Worker` can share one client. A client that
  is not open raises `RuntimeError`; it can be opened again, also on another event loop.
- `close()` sends the waiting wake-up hints (at most five seconds) and lets operations and
  transactions that are still in flight finish on their connection. `close(immediate=True)` does
  not send the hints. Calls that still wait for a connection of the pool fail. A cancelled
  `close()` also disconnects before the cancellation goes on.
- When the database closes connections, for example in a restart, each call that gets a dead
  connection raises a `psycopg.OperationalError` and the pool replaces the connection. Repeat the
  call; with a `key`, an enqueue whose commit was not confirmed gives no second active task.
  Workers repeat their own operations.
- A client belongs to the event loop in which it is open. Workers and application code that share a
  client share its connections; give a busy worker its own client or a larger `pool_size`.
- `await client.init()` creates the schema, like `fronta db init`.
- `client.bind(conn)` needs an open client too, because the client wakes the workers.

## Tasks

### Definitions

- `fronta.task(name, input=Model, output=Model | None, limit=None, tags=())` decorates
  `async def handler(ctx, input) -> output`.
- `fronta.process_task(name, argv, input=Model, sandbox=Sandbox(...), limit=None, tags=())` runs an
  executable ([sandbox](#sandboxed-processes)).
- `limit` names a limit and `tags` are names for `pause` ([limits and pauses](#limits-and-pauses)).
- A definition has no retry rules: the number of retries belongs to the
  [enqueue call](#retries-and-reasons), and the timeout and the backoff are settings of the worker.
- There is no global registry: `fronta.Worker(client, [...], lifespan=asynccontextmanager)` lists
  the accepted task types explicitly. The lifespan yields application resources (pools,
  clients), exposed to handlers as `ctx.state`. The worker opens the client and closes it again.
- `await worker.run()` works until SIGTERM. `run(until_idle=True)`, for tests, returns when no task of its
  types is open, also none that is scheduled or runs in another worker. It raises `ConfigurationError` if
  only tasks of paused types or of limits that nobody has set remain.
- On start, a worker checks the installed schema version, then publishes each definition to
  `task_types` (name, executor, JSON schemas, tags, limit name, fingerprint, paused) in one
  transaction. A pause of the name or of a tag holds from the publication on. The same name with a
  different fingerprint: last writer wins, with a warning. Another warning names each limit that
  nobody has set.

### Inputs and results

Stored inputs are the model's JSON-mode dump by alias with `round_trip=True`: the shape the
published validation schema describes and the server stores. Workers validate stored inputs in
JSON mode accepting both aliases and field names, so strict `datetime`/`UUID` fields, aliased
fields and `Json[T]` fields survive the queue. `enqueue()` validates the encoded input once more
the way a worker will and raises `InvalidInput` when it would not round-trip (a serializer that
changes the shape, aliases that differ between validation and serialization) instead of failing
the task at claim. Process tasks receive the same JSON on stdin. Pickle is not supported.

Declared outputs serialize using their serialization aliases and custom serializers. Fronta
checks the stored JSON against the published output schema, including when a handler returns a
mutated model instance. Without a declared output, any JSON value is accepted: object, array,
string, finite number, boolean, null.

The schema checks have all formats of JSON Schema (`date-time`, `duration`, `uri`, `uuid` ...) except
`iri` and `iri-reference`: no type of Pydantic has them, and their package needs 2 s of CPU for its
import. Install `rfc3987-syntax` if a schema of yours has one of them and needs the check.

`InputValidationError` (stored input does not match the model at claim) and
`ResultSerializationError` (non-JSON, schema-invalid, over-cap or unstorable result: NUL
characters and lone surrogates cannot live in JSONB; circular references and nesting beyond 200
levels count as unstorable) fail the task without retry, as does `NonRetryableError` raised by
a handler. NUL and lone surrogates in error metadata and process output are replaced by U+FFFD,
and an exception whose formatting fails yields placeholder metadata, so an outcome is always
recorded. Failures store structured error metadata (type, message, truncated traceback)
separately from the result; only the error of the last failed attempt is kept on the row, also after
a later attempt succeeds.

Caps count UTF-8 bytes of the compact JSON encoding: payload and result 1024 KiB; progress,
metadata and error 64 KiB. An over-cap payload is rejected at enqueue (`PayloadTooLarge`),
over-cap `progress()` raises in the task, and error metadata is truncated.

### Enqueue

`await client.enqueue(task, input, *, retries=0, priority=0, run_at=None, key=None,
limit_key=None, metadata=None) -> int` commits the task and returns its id (a monotonic
bigint). `input` is the input model or a mapping that the model accepts. `retries` is 0 to 2147483646
([retries](#retries-and-reasons)); `priority` is a 32-bit integer; names are 1..255 and keys 1..1024
UTF-8 bytes without NUL or lone surrogates; `run_at` must be timezone-aware and between
0001-01-02 and 9999-12-31 in UTC. An invalid argument raises `InvalidInput`
(also a `ValueError`) before anything is written; the server answers 422 and MCP a tool error.

`key` deduplicates: while a queued or running task of the same type has the key, `enqueue`
returns its id and never mutates it (a partial unique index enforces this; if the conflicting
row finishes between the conflict and the lookup, the insert is retried). Once that task has
finished, the same key enqueues a new one. It is not permanent idempotency.

A call that raises has added nothing, with two exceptions: the call was cancelled, also by an
`asyncio.timeout` around it, or the database did not answer to the commit (the connection broke, the disk
hangs). Then nobody knows if its tasks are stored, so repeat it only if each task has a `key`. This is
true for `enqueue`, `enqueue_many` and the end of a `transaction()`.

`await client.enqueue_many(task, inputs, *, ...) -> list[int]` adds one task for each input in one commit,
all or none, with the same options. It returns the ids in the order of the inputs, and tasks of one
priority start in this order.

- `key` and `limit_key` are one value for all tasks, or a sequence with one value (or `None`) for each
  input. An input whose key belongs to an active task gets the id of that task, and so does an input
  whose key came before in the same call: one key gives one id.
- The id of a taken key belongs to a task that was active at some moment of the call. That task can
  have finished when the call returns. `enqueue` promises the same: it inserts again only if the task
  finishes before its lookup, which `enqueue_many` does not do.
- A wrong input raises `InvalidInput` or `PayloadTooLarge` with its position, for example `inputs[17]: ...`,
  before anything is written.
- One call takes up to 256 MiB of inputs (UTF-8 bytes of their JSON, which the client holds in memory)
  and any number of them. Fronta cuts it into statements of 1,000 tasks or 4 MiB. For more, use several
  calls in one `client.transaction()`.
- To go on in the same transaction after an error, put the call in a
  [savepoint](#transactions) of your own: after a call of one statement, PostgreSQL refuses all
  further statements, as after a failed `enqueue`. Only a call of several statements has a savepoint
  inside.
- Calls with the same keys do not deadlock, whatever the order of their inputs: one waits until the
  other has committed. Transactions with several calls can deadlock if they use the same keys in a
  different order; PostgreSQL then ends one of them with an error.
- A role of your application that uses it through `bind()` needs `USAGE` on the sequence
  `fronta.tasks_id_seq`, in addition to its rights on the tables.

`metadata` is optional JSON stored on the row and exposed as `ctx.metadata`; it shares the
progress cap and is not inherited by children.

`ctx.client.enqueue()` is immediate and independent of the task's outcome, so a retried task
enqueues again; make children idempotent or give them a business-level key. Enqueueing a type the
same worker accepts wakes it directly.

### Transactions

| Call | Who commits | Connection | Wake-up of workers |
|---|---|---|---|
| `client.enqueue(...)` | Fronta, at once | of the client | after the commit |
| `async with client.transaction() as tx` | Fronta, at the end of the block; an exception rolls back | of the client, apart from the ones that claims and completions use | after the commit |
| `client.bind(conn)` | the application | of the application | some milliseconds after the commit, [from the client](#wake-up) |
| `batch` of a [feed](#event-feed) | `batch.ack()` | of the feed | after the commit |

The last three give an object with `enqueue`, `enqueue_many` and `run`, as on the client, and
with `conn`, the psycopg connection for your own SQL. Use it only until its block ends. In a
`transaction()` or a batch, do not commit or roll back `conn` yourself.

After a failed statement, PostgreSQL commits nothing in that transaction. If you catch the error and
go on, the end of the `transaction()` block and `batch.ack()` raise
`psycopg.errors.InFailedSqlTransaction`, and nothing is stored. Run a statement that may fail in a
savepoint:

```python
async with client.transaction() as tx:
    await tx.enqueue(send_mail, Mail(to="a@example.com"))
    with contextlib.suppress(psycopg.errors.UniqueViolation):
        async with tx.conn.transaction():
            await tx.conn.execute("INSERT INTO customers VALUES (%s)", ("a@example.com",))
```

Fronta does not see a savepoint that rolls back: the wake-up for a task in it can still go out. A
wake-up without a task does no harm.

`bind(conn)` takes a psycopg `AsyncConnection` to the database of the client, with any row factory.
Fronta never commits, rolls back or closes it, and changes nothing on it. It runs only the INSERT of
the task there, so your commit never waits for Fronta. On a connection in autocommit mode outside an
explicit `conn.transaction()` each enqueue commits by itself. `bind` raises `RuntimeError` if the
client is not open, or on another event loop than the one that opened it. Use read committed when
later statements must observe filter updates or unsubscribe; repeatable-read snapshots can retain old
filters.

With SQLAlchemy and its psycopg driver (`postgresql+psycopg://`), pass the driver connection of the
session. The session commits, the task included:

```python
async with AsyncSession(engine) as session, session.begin():
    session.add(Document(body="hello world"))
    raw = await (await session.connection()).get_raw_connection()
    await client.bind(raw.driver_connection).enqueue(word_count, Text(text="hello world"))
```

### Wake-up

A sleeping worker starts a task some milliseconds after the commit, or after its `run_at`.

- **After a commit, the client sends hints**: NOTIFY on the channel `fronta_wake` with the payload
  `task:<type>`, `limit:<name>`, `run:<workflow>` (a run has events) or `cancel:<id>`, and on
  `fronta_feed` for subscriptions. They leave from a connection of their own (`fronta-hints`), at most
  one statement in 10 ms, and nobody waits for the answer. A NOTIFY in the transaction of the task would hold one lock of the whole server until the
  commit is on disk. Measured with 128 and 256 client processes: that leaves 9% and 6% of the commits
  per second; the hints of the client leave at least 87%. Workers that share the client wake directly.
- **With `bind(conn)` nobody tells the client about your commit.** It looks at the transaction status
  of the connection, a local value, after 1 ms and then again after each tenth of the time since the
  enqueue. So a task of a transaction that took one second starts at most 0.1 s later. If a pool gives
  the connection to its next user at once, no look may see the end; then the hint goes out 0.25 s after
  the enqueue. If your code blocks the event loop directly after the commit, the hint waits for the end
  of the block. After a rollback the hint finds nothing to do.
- **Before it sleeps, a worker asks when the next task can start**: the next `run_at` or retry of its
  types, or the next token of a rate. It sleeps until then, with the clock of the database. All workers
  of a type wake up for this time and one gets the task. If such times follow each other closely, the
  workers that got nothing look less often, at least five times per second.
- **A lost hint costs at most about a second.** After each wake-up a worker looks again after 50, 100,
  200 and 400 ms, and then at least once per second. It also looks when its listener has a connection
  again. A claim that found something busy looks again after 10 ms. The same is true for the events of
  runs: a hint, else a look at least once per second. After an error in `on_events`, the worker that
  had it tries again exactly after the pause; if it is gone, another one does within a second more.

### Handler context

`ctx` carries `task_id`, `attempt`, `state` (lifespan resources), `metadata`, `log` (a logger
adapter prefixed with the correlation fields), `cancelled` (an `asyncio.Event`), `client` (the client
of the worker) and `progress(value)`. Handlers must honor `asyncio.CancelledError`; a handler whose
tasks have retries must be safe to run twice.

One worker loop runs every `heartbeat_s / 2` and renews due attempts in chunks of 1,000, oldest
lease first, through a reserved connection. Each renewal statement's end-to-end budget is
`min(statement timeout, (lease - heartbeat) / 2)`, further bounded by the earliest local stop time.
A missing fenced row stops its attempt as lost; a returned cancellation flag stops it as cancelled.
Without a confirmed renewal, the worker stops an attempt as lost `heartbeat_s / 4` before its lease
ends, so a handler that honors cancellation has ended before another worker can start the task.
`heartbeat_s` must be at most `lease_s / 2`, and a lease shorter than 0.16 s can be refused: after
a claim, time must be left to start the task and to renew its lease.

### Lifecycle

States: `queued -> running -> succeeded | failed | cancelled`. Terminal rows keep result and
error until purged. The claim is the start: `attempt` counts the starts so far, and a task whose
attempt ends without a final outcome goes back to `queued` while `attempt < max_attempts`
(`1 + retries`), otherwise it is `failed`. For a task whose workflow has
[`decide_start`](#decide_start), the start is the answer of that method, not the claim. A retry is the same row. `reason` says why the last ended
attempt gave no result, or why the task is cancelled; it is null before the first attempt ends, after
a success and after a `requeue`.

| Event | Requires | New state | Effects |
|---|---|---|---|
| enqueue | no queued/running row with the same type + key, else return its id | queued | `max_attempts = 1 + retries`; wake after commit |
| claim | queued, `run_at <= now`, accepted/published/unpaused type, its [limit](#limits-and-pauses) permits it | running | attempt+1, new token, lease set |
| heartbeat | token | running | lease extended; returns `cancel_requested_at`; 0 rows: the worker stops the task and discards its outcome |
| progress | token | running | progress stored |
| the handler returns | token | succeeded | result, `finished_at`, no reason |
| `error`: an exception, a non-zero exit, a sandbox that cannot start | token | queued if `attempt < max_attempts` else failed; cancelled if cancel pending | error, `run_at = now + backoff` |
| `timeout`: longer than `attempt_timeout_s`, or `max_seconds` of a sandbox | token | as `error` | as `error` |
| `non_retryable`, `invalid_input`, `invalid_result` | token | failed | error |
| `shutdown`: still running after the grace period | token | queued if `attempt < max_attempts` else failed; cancelled if cancel pending | error, `run_at = now` |
| `worker_lost`: lease expired, found by a reaper | running, lease expired | as `shutdown` | as `shutdown` |
| claim of a task with `decide_start` | as claim, and the worker has the workflow | running | new token, lease set; `attempt` unchanged, `started_at` null |
| `decide_start` permits it | token, no cancel pending | running | attempt+1, `started_at`, full lease |
| `decide_start` returns `RunAt` | token | queued; cancelled if cancel pending | `run_at` as given, its rate limit gets the start back |
| `decide_start` returns `Stop` | token | cancelled | reason `stopped`, the text in `error.message`, `finished_at` |
| `decide_start` fails | token | queued; cancelled if cancel pending | error, `run_at = now + 10 s` |
| lease expired before the answer of `decide_start` | running, lease expired | queued; cancelled if cancel pending | no attempt used, `run_at` kept |
| release: claimed, but the handler never started | token | queued; cancelled if cancel pending | attempt-1, `started_at` cleared, `run_at` kept, its rate limit gets the start back |
| cancel request | queued | cancelled | reason `cancelled`, `finished_at` |
| cancel request | running | running | `cancel_requested_at`; cancel hint after commit |
| `cancelled`: stopped after a cancel request | token | cancelled | `finished_at` |
| requeue | failed or cancelled; no active dedupe-key conflict | queued | `max_attempts = attempt + 1`, run now, reason/cancel/finish cleared, error and attempt kept; wake hint |
| pause / resume | a name of a task type or a tag | unchanged | types `paused` set/cleared; resume hints workers |
| purge | terminal, `finished_at < now - retention` | deleted | batched |

Every state-changing row in this table inserts matching feed rows in the same statement;
heartbeat, progress, a running cancellation request, pause/resume and purge do not.

- **Claim order** is best-effort among unlocked eligible rows: priority desc, `run_at` asc, id
  asc. A task that its limit does not permit now is skipped and does not block the tasks behind it.
  A claim locks at most as many limits as it wants tasks, those with the best tasks first, so the order
  between tasks of different limits is approximate.
- **Dispatch:** each claim takes up to the worker's free slots and 256 rows, bounded by 512 KiB
  of stored input (`pg_column_size`); the first candidate is always admitted. The worker renews the
  leases of a claim whose answer took long. The last decision comes in the same step of the event
  loop as the first line of the handler (or the start of the sandbox): the handler starts only if
  its lease leaves time for a regular renewal, no shutdown began and no cancel request is known.
  Otherwise the task goes back without using an attempt.
- **Stopping** a running task (timeout, cancel, shutdown) uses one mechanism: asyncio cancel, or
  SIGTERM to the sandbox's processes, then kill after the grace period. The worker records the
  cause before stopping and decides the outcome from it; handlers see only `CancelledError`. A
  process attempt always ends: after the grace period the sandbox is SIGKILLed and verified dead
  before its slot is freed. An asyncio handler still running after the grace period and the kill
  timeout is fatal: the worker records the attempt, stops its other tasks as at a shutdown and exits
  with status 70 for its supervisor to restart it; a watchdog aborts the process (status 70) when the
  event loop stays blocked for a lease, and then all its tasks end as `worker_lost`.
- **A lost lease** leaves no grace period to a sandbox: it is SIGKILLed `heartbeat_s / 4` before the
  lease ends, also when a grace period already runs. An asyncio handler cannot be killed. It gets
  its cancellation at the same moment; cleanup that takes longer than `heartbeat_s / 4` can overlap
  with the next attempt, and a handler that ignores the cancellation runs on until the worker exits
  with status 70, up to the grace period and the kill timeout later.
- **Cancel** sets `cancel_requested_at`. A queued task becomes `cancelled` in the same
  statement. A running task learns of it by NOTIFY and by the heartbeat response, and stops. A
  completion that commits first wins. While a request is pending, an outcome that would retry, use
  up the attempts or release the task turns into `cancelled`; a success and a final error stand.
- **Completions** use one fenced batch statement of at most 256 distinct ids: written
  immediately when idle, coalesced while a write is in flight, with no collection timer.
  Attempts keep their slots and renewal ownership until the outcome has a definitive answer;
  connection failures retry idempotently, in a shutdown only for a limited time.
- **Ambiguous claim responses** (the connection dropped after the claim may have committed)
  trigger a release of exactly the rows with the token of this claim, before the next claim. The
  release waits for a claim that the database still runs. Only a claim that the database begins
  after the release, or a worker that dies first, leaves its rows to the reaper. Every
  `Worker.run()` has its own worker id, also in processes forked from one application.
- **Crash recovery:** every worker runs a reaper over `state = 'running' AND lease_until < now`
  (up to 100 rows per pass) and ends their attempts as `worker_lost`. A stalled worker's later writes
  fail the token check and it stops its task.
- **Graceful shutdown** (SIGTERM/SIGINT): stop claiming (a claim that lands after the signal is
  released, never started), wait up to the grace period, stop the remaining tasks and end their
  attempts as `shutdown`. A second signal skips the grace period. Cancelling `Worker.run()` acts the
  same way.
- **Shutdown without a database:** the worker repeats its last writes until 5 s after the grace
  period (after a second signal: for 5 s), also on new connections, so a database that comes back in
  this time gets them. Then the worker gives up, logs one error line that names the tasks whose
  outcome it did not store, and exits with status 72. Their leases end, and another worker repeats
  these tasks or ends them as `worker_lost`. The same holds for a claim whose answer got lost. It can
  have taken no task at all, so status 72 can also come from an idle worker.
- **Longest stop:** about 15 s after the grace period, also without a database, plus the time that
  the stopped tasks need to end (at most `FRONTA_GRACE_S` + 6 × `FRONTA_KILL_TIMEOUT_S`). A name
  server that does not answer can add the timeout of the system's resolver.
- **Background loops:** an essential one (listener, renewals, reaper, purger, watchdog tick) that
  ends with an unexpected error shuts the worker down gracefully with exit status 71.
- **Retention:** every worker purges terminal tasks with `finished_at` older than `retention_s`
  in batches, and unacknowledged feed rows of the same age with a warning per subscription.
  Concurrent purges skip locked rows.

### Retries and reasons

`retries` is an argument of the enqueue call, because the place that enqueues knows what a repetition
costs; the task only says which errors are final. **A task starts at most `1 + retries` times, plus
once for each `requeue`.** The default is 0: the task never starts twice.

| `reason` | Meaning | Retry |
|---|---|---|
| `error` | The handler raised, the process exited with a non-zero status, or its sandbox could not start | after the backoff |
| `timeout` | The attempt took longer than `FRONTA_ATTEMPT_TIMEOUT_S` of its worker | after the backoff |
| `shutdown` | The worker shut down and the grace period ended first | at once |
| `worker_lost` | The lease ended without an outcome | at once |
| `non_retryable` | The handler raised `NonRetryableError` | never |
| `invalid_input` | The stored input does not match the model of the worker | never |
| `invalid_result` | The result does not match `output`, is too large or cannot be stored | never |
| `cancelled` | A cancel request stopped the task | never |
| `stopped` | `decide_start` of its workflow returned `Stop` | only by `run.retry` |

Before retry `n`, the task waits `backoff_s * 2**(n-1)` seconds, at most one hour, with jitter (a
random delay between the half and the whole of it). The worker that ends the attempt applies its
settings; the retry count is in the row.

`worker_lost` means "perhaps it ran". The worker was killed, stalled, blocked its event loop, or could
not reach the database for longer than its lease. The claim commits before the first line of the
handler runs, so the handler may have not started, stopped in the middle, or finished and only its
outcome got lost. With `retries=0`, Fronta promises that such a task is `failed` and does not start
again by itself; it cannot tell you whether the work is done. Check the external effect before you
call `requeue`. A claimed task whose worker still lives and knows that the handler did not start goes
back to the queue without using an attempt.

### Limits and pauses

A task type names a limit with `limit=`. The numbers belong to the database:

```python
await client.set_limit(name, *, rate=None, per=timedelta(seconds=1), burst=None, running=None, running_per_key=None)
```

| Argument | Meaning |
|---|---|
| `rate`, `per` | `rate` tasks start in each period. In any time `t`, at most `rate * t / per + burst` tasks start. |
| `burst` | Tasks that start at the same moment after a quiet time. Default: 100 ms of the rate, at least 1. |
| `running` | Tasks that run at once. |
| `running_per_key` | Tasks that run at once for each `limit_key` of the enqueue call. A task without a key is not counted here. |

- All numbers count over all workers and over all task types that name the limit. The same `limit_key`
  under two limits is two keys.
- Each call replaces all values. A limit without numbers does not restrict its tasks.
- **Until somebody sets the limit, its tasks wait.** The worker warns at its start, `stats()` and
  `get_task` say `limit_not_set`, and `fronta limit list` shows the name. So a wrong name never starts
  tasks without their limit.
- Call `set_limit` from a deployment script, or use `fronta limit set NAME --rate 50 --per 1 --burst 5
  --running 10 --running-per-key 3`. At each start of the application, it would overwrite what an
  operator has changed.
- A change is exact from the return of the call: it waits for the claims that use the old numbers. After
  a lower `running`, nothing starts until enough tasks have ended; running tasks are not stopped.
- `await client.limits()` returns all limits, also those that task types name and nobody has set
  (`is_set` is false, the numbers are null): `name`, `rate`, `per`, `burst`, `running`,
  `running_per_key`, `updated_at`, `types` that name it, and the use now: `running_now`, `full_keys`
  (keys with `running_per_key` running tasks) and `next_start_s`: the rate permits the next start after
  this time, at zero now.
- A task type has the limit of its last publication, also in workers that know an older definition.
- `running` and `running_per_key` count valid leases, not live processes: a worker that stalled for
  longer than its lease can still execute until its next token check. `rate` counts claims, also those
  of retries. A claimed task whose handler never started gives its start back, without the time since
  its claim: at 50 per second, after 20 ms there is nothing left to give back. After a `set_limit`
  it gives nothing back.
- A handler begins some milliseconds after its claim. So a service can see a few calls more than the
  rate permits: at 300 per second up to 8, at 50 at most one. If it counts strictly, use a lower rate.
- A worker sleeps exactly until the rate permits the next task. Measured: of one task per second, one
  worker uses 98% and four workers use 99%.

`await client.pause(task=type)` or `pause(tag=tag)` stops starts: when the call returns, no worker starts
a task of this type, or of any type with this tag. This includes a type that a worker publishes later.
Running tasks continue. `resume(task=...)` or `resume(tag=...)` ends one pause; a type runs again when
neither its name nor one of its tags is paused. A name that no published type has is accepted, with a
warning in the log. `fronta pause --tag external` and `fronta resume` do the same and print the paused types.
`stats()` and `fronta stats` show all pauses.

A queued task says why it waits, in `waiting` of `get_task`, and `stats()` says it for each type. Both tell
what holds at this moment:

| `waiting` | Meaning |
|---|---|
| `not_published` | no worker has ever published its type: none runs yet, or the name is wrong |
| `scheduled` | `run_at` is in the future (only for a task) |
| `paused` | its type or one of its tags is paused |
| `limit_not_set` | nobody has called `set_limit` for its limit |
| `key_limit` | `running_per_key` tasks with its key run. For a type: this holds all its due tasks |
| `parallel_limit` | `running` tasks of the limit run |
| `rate_limit` | the rate permits the next start later |
| `workflow` | its workflow has `decide_start`, and it waits for a worker with this class. For a type: `no_starts` for the tasks of one workflow, which `workflow` of the type names |
| `no_starts` | only for a type: nothing above holds it, but a task is due for more than a minute, and none has started in the last minute |
| null | it waits for a free worker that has the type. For a type: one may start now, or none is due |

`no_starts` is an observation. Nearly always no worker has the type, or its workers are busy with tasks of
more than a minute. It is wrong in two cases: under a limit that permits less than one start in a
minute, for the moment between a free place and the next start; and if other types of a shared limit
take every place before this one. The opposite also exists: a type that starts some tasks, but too few, has
null, and `oldest_due_age_s` grows.

How it works:

- A claim first locks the limits that have capacity and a due task, best task first, and not more limits
  than it wants tasks. Then it counts under these locks, so the numbers are exact. A limit that another
  claim holds is left out, and the worker looks again after 10 ms. No claim waits for a lock, so claims
  cannot block each other.
- One limit therefore has one claim at a time. Claims of other limits, and of types without a limit,
  run beside it. To start many short tasks under one limit, use workers with a high
  `FRONTA_CONCURRENCY`: one claim starts up to 256 tasks.
- When a key has no free slot, a claim takes the waiting tasks of the key out of the queue index (column
  `parked`), at most 1,000 in one claim; then the claim ends, and the worker looks again. The end of a
  task returns the next waiting task of the key, one for each type of the limit. So 100,000 waiting
  tasks of one customer cost the claims nothing. Each such task is written two times more, and with many
  types on one limit per key, more tasks than one return for each end: 5 types cost 6 kB of WAL for each
  task, 20 types 19 kB.
- The reaper repairs what a completion cannot see, for example a limit that was changed with SQL. It logs
  the number of returned tasks; normally there is nothing to return.
- A claim reads one index range for each priority that a type uses. Up to 10 cost nothing; 1,000 make a
  claim 3 to 10 times slower. So do not use a time stamp as the priority.

### Operator actions

- `await client.get_task(id)` returns the latest durable row (not an event snapshot), with
  [`waiting`](#limits-and-pauses) for a queued task, and raises `TaskNotFound` when it is absent or
  purged. `await client.list_tasks(type=, state=, key=, run_id=,
  before=, limit=50)` returns summaries, newest first; `before` is the last id of the previous page, and
  `run_id` the number of a [run](#look-at-a-run).
- `await client.cancel(id)` cancels a queued task at once or asks a running one to stop, and returns
  the state; a finished task raises `NotCancellable`.
- `await client.cancel_run(id)` cancels a [run](#look-at-a-run).
- `pause`, `resume`, `set_limit` and `limits`: [limits and pauses](#limits-and-pauses).
- `await client.requeue(id)` starts a failed or cancelled task once more, now. This start has no
  retries: if it fails, the task is `failed` again. The last error and the attempt count stay; the
  reason and the cancel request are cleared. Missing rows raise
  `TaskNotFound`; other states or an active dedupe-key conflict raise `NotRequeueable`.
- `await client.stats()` returns, all from one moment: `types` (`type`, `tags`, `limit`,
  [`waiting`](#limits-and-pauses), `workflow`, `queued_due`,
  `queued_scheduled`, `queued_parked` (a part of `queued_due`: their key has no free slot), `running`,
  `oldest_due_age_s`, `lease_ended_s`), `pauses` (`task` or `tag`, `created_at`),
  `subscriptions` (`name`, `backlog`, `oldest_event_age_s`, `backfill_pending`), `workflows`
  ([runs](#errors-in-workflow-code)), `recent_failures` (the number of the last 15 minutes, at most 1,000)
  and `last_failures` (five: `id`, `type`, `reason`, `attempt`, `finished_at`). Empty ages are null.
  `types` also has a type that nobody has published, as long as tasks of it are queued.
  `lease_ended_s` is the age of the oldest lease that ended while its task was running: every worker
  looks for such tasks, so if it grows over a minute, no worker runs. These scan active tasks and
  unacknowledged events; cost grows with both backlogs.
- The CLI does the same for an operator: `fronta stats`, `fronta task list --state failed`, `fronta task
  get ID`, `fronta run list`, `fronta run get ID`, `fronta run cancel ID`, `fronta limit list`. It never prints the token of an attempt, and shows control characters in
  the data of a task as `�`.

## Workflow runs

```python
class Report:
    async def on_events(self, run, events): ...


async with client.run(Report(), "monday") as run:  # opens the run, or creates it
    if not run.state:
        run.state["left"] = 1
        await run.enqueue(page, Page(url=url), retries=2)

Worker(client, [page], workflows=[Report()])
```

A workflow is an object of your class with `async def on_events(self, run, events)`. Fronta stores the
name of the class; `name = "report"` in the class replaces it, so that you can rename the class while it
has open runs. A run is known by the workflow and an id of yours (1 to 1024 bytes). Without
`if not run.state:`, a program that starts twice, or repeats `client.run` after a lost connection, adds the
tasks twice.

### The block and `on_events`

Both work on a locked run in one transaction: `run.state`, new tasks, retries and a cancellation commit
together when the block or the method ends, or not at all.

- `client.run(workflow, id)` creates the run if there is none. To look at one, use
  `await client.list_runs(workflow="Report", id="monday")`: a list with its row, or an empty one. That
  locks nothing and creates nothing.
- Who opens a run that is in use waits for it; `TimeoutError` comes after `statement_timeout_s`. Keep the
  block short, and do not open the same run inside it again: the second one waits for the first.
- `tx.run(workflow, id)` does the same in a `client.transaction()`, or with `client.bind(conn)` in a
  transaction of yours. An error in the block undoes only the block. The run stays locked until the
  transaction ends.
- `run.conn` is the connection of this transaction, for your own SQL. It commits with the run, so each
  event has one row in this ledger, also after errors and crashes:

  ```python
  async def on_events(self, run, events):
      for e in events:
          await run.conn.execute("INSERT INTO ledger VALUES (%s, %s)", (run.id, e.id))
  ```

  Do not commit or roll back yourself. An error in your SQL undoes the whole call, also if you catch it,
  except inside `async with run.conn.transaction():`. `client.bind(run.conn).run(other, id)` opens a
  second run in the same transaction: always open them in the same order, or two calls can wait for each
  other until PostgreSQL ends one with an error.
- `run.state` is a `dict` of JSON values, at most `run_state_cap` bytes (`StateTooLarge`). Keep ids and
  counters in it, not results: those are in the tasks.
- `await run.enqueue(task, input, ...)` has the options of `client.enqueue`. If the `key` belongs to an
  active task of this run, its id comes back. If the task belongs to somebody else, `KeyInUse` is
  raised: this run would never hear of its end.
- `await run.enqueue_many(task, inputs, ...)` adds one task for each input, like
  [`client.enqueue_many`](#enqueue). After a `KeyInUse` nothing of the call is stored. Use it for many
  tasks: the run is locked until the block ends, and `on_events` has `workflow_timeout_s`.
- `await run.retry(event or id, delay=0)` starts a failed or cancelled task of this run once more,
  without further retries. The delay begins with the call. It returns False if the task already runs
  again, or has ended again since this event; an event of this task that `on_events` has not seen is void. A
  task that has succeeded raises `NotRequeueable`; one that is not of this run, or was deleted after
  `retention_s`, raises `TaskNotFound`. If somebody can ask for a retry after weeks, catch that and add a
  new task with `run.enqueue`; keep what its input needs in `run.state`. Only the workflow can retry:
  `client.requeue` refuses tasks of a run.
- `await run.cancel()` cancels all open tasks and closes the run for good: `on_events` is not called
  any more, and new tasks and retries raise `RunClosed`. Running handlers are asked to stop, like after
  `client.cancel`. `run.cancelled` says if it was done.
- In a transaction of yours (`tx.run`), `run.cancel` locks the running tasks of the run until the
  transaction ends, and a locked task cannot renew its lease: commit soon. After about `lease_s`, the
  worker stops the handler, and the attempt ends as `worker_lost`, also if you roll back. Cancel several
  runs each in its own transaction, or always in the same order: else two callers can wait for each other.

### `decide_start`

```python
async def decide_start(self, run, task):
    cur = await run.conn.execute("SELECT until FROM maintenance WHERE until > now()")
    if window := await cur.fetchone():
        return RunAt(window[0])
    held, spent = run.state["held"], run.state["spent"]  # held: task id -> its reserved cost
    if spent + MOST > BUDGET:
        return Stop("the budget is used up")
    if str(task.id) not in held and spent + MOST * (len(held) + 1) > BUDGET:
        return RunAt(datetime.now(UTC) + timedelta(seconds=1))  # wait for the costs of the others
    held[str(task.id)] = MOST


async def on_events(self, run, events):
    for e in events:
        run.state["held"].pop(str(e.id), None)
        if e.state == "succeeded":
            run.state["spent"] += e.result["cost"]
```

If the class has this method, a worker calls it before each start of a task of its runs, also before
each retry. `task` is the row, as from `get_task`; `task.attempt` counts the starts before this one.

- None starts the task. `RunAt(time)` puts it back until then (a `datetime` with a time zone), and then it
  is asked again. A time that has passed, for the database and for the clock of the worker, starts the
  task like None. `Stop(reason)` ends it: `cancelled` with the reason `stopped`, and
  `on_events` gets an event with the text in `error`. Waiting and stopping use no attempt and no start
  of a rate limit.
- It can change `run.state`, enqueue and cancel like `on_events`. All answers for the claimed tasks of a
  run are one transaction, one after the other, so they can count each other. It commits before the
  first handler starts.
- **It can be asked more than once for one start**, if the worker dies, shuts down or loses its lease
  after the answer, and before each retry of the engine. So a counter in `run.state` counts questions.
  Reserve for each task id, as above: a second question for the same task changes nothing, and the tasks
  that run at the same time cannot pass the budget together.
- An error, a wrong return value or more than `workflow_timeout_s` undoes the call. Then the worker asks
  for each of these tasks alone. The bad one waits 10 s, with the error in its row, and is asked again;
  it never starts without an answer. A shutdown undoes a call that is not ready after `grace_s`.
- While it decides, the task is `running` with `started_at` null, it uses a slot of the worker and its
  limits, and no event is written. Do not call other services in it: all work on this run waits.
- A worker asks in one transaction for all tasks of a run that it has claimed until then, and for up to
  `workflow_concurrency` runs at once. So many small runs cost more than a large one: with
  `FRONTA_CONCURRENCY=50`, a task needed 0.3 statements in one run and 1.2 in 100 runs (0.2 without
  `decide_start`, 0.1 without a run). For a longer break of many tasks use `pause`: a task with `RunAt` is
  claimed and asked again each time.
- `enqueue` writes into the task whether the class has the method. If a deployment adds the method, the
  tasks from before start without a question; if it removes the method, all tasks do.
- A worker without the class does not claim tasks that need its answer, and they cost its claims
  nothing. `get_task` says `workflow` in `waiting`, and workers that have the task type write a warning
  each minute.

### Delivery

A task that has `succeeded`, or is `failed` or `cancelled` for good, is one `RunEvent`: `id`, `type`,
`state`, `reason`, `attempt`, `finished_at`, `input`, `result`, `error`. Attempts that the engine repeats
(`retries=`) are no events. `error` depends on the `reason`:

| `reason` | `error` |
|---|---|
| `error`, `non_retryable`, `invalid_input`, `invalid_result` | `type`, `message` and, from a handler, `traceback`. `type` is the name of the exception class, without its module and base classes; for a program it is `ProcessFailed` or `SandboxError` |
| `timeout`, `worker_lost`, `shutdown`, `stopped` | only `message` |
| `cancelled` | None, or the error of an attempt before |

So a rule for each kind of failure starts with
`kind = e.error["type"] if e.reason == "error" else e.reason`.

- One delivery brings up to 256 events or 1 MiB of one run, in the order in which they came up. A run
  has one delivery at a time; a worker works on up to `workflow_concurrency` runs at once and takes
  them in turns, so a large run does not hold up the others.
- **`on_events` can be called again for the same events, for example after an error or a crash; only its
  changes in the database count once**, because the events are deleted in the same transaction. Everything
  else that it did happens again: do not call other services in it, enqueue a task.
- The completion of a task does not wait for a run that is in use.
- The worker stops the method after `workflow_timeout_s`. If it ignores that for `kill_timeout_s` and
  10 s more, the worker exits with status 70.
- A worker without the class leaves the events where they are. If some wait for more than a minute, it
  writes a warning each minute.

### Errors in workflow code

An error in `on_events`, or a state that cannot be stored, undoes the delivery. The same events come
again after 0.5 s, 1 s, 2 s and so on, at most 60 s. Other runs go on. The log has the error, and
`await client.list_runs(workflow=, id=, before=, limit=50)` returns it with the `key`, `state`,
`cancelled_at`, `failures`, `not_before` and the times of each run, newest first. `workflows` of `stats()`
has one entry for each workflow with undelivered events, errors, or due tasks that wait for `decide_start`:
`workflow`, `events`, `oldest_event_age_s`, `failing_runs`, `last_error` (with the `run` and its number
`run_id`), `queued_due` and `oldest_due_age_s`. After you have deployed the repaired class, the
runs go on by themselves.

### Look at a run

The dashboard, REST, MCP and the CLI show the runs. A run has two names there: `key` is the id that your
code gave (`"monday"`), and `id` is the number of its row. Only the number finds one run, because two
workflows can use the same `key`. The list has no `state` and no traceback. The view of one run has both,
and also `events` (not delivered yet) and `tasks` (how many in each state). Nothing here locks a run or
creates one, so you see the last commit, also while `on_events` works.

`await client.cancel_run(id)` takes the number and does the same as `run.cancel` in a transaction of its own,
so it also stops a run whose class is gone or fails. It first waits for `on_events` and for others who have
opened the run; after `statement_timeout_s` it raises `TimeoutError` (REST: 503) and has changed nothing. A
run that is cancelled already is no error; an unknown number raises `RunNotFound`. A cancelled run takes no
new tasks, so the dashboard asks first.

This is the only change that an operator can make to a run. Only the code of the workflow starts a task of it
again, with `run.retry`: `requeue` refuses such a task.

### Retention of runs

A cancelled run is deleted after `retention_s`. Any other run is deleted when nobody has opened it and no
event has come for `run_retention_s`, and it has no open task. Finished tasks of a run are deleted after
`retention_s` like others, but never before their event was delivered.

## Event feed

`client.subscribe(name, *, states=("succeeded", "failed", "cancelled"), types=None, backfill=None,
batch_size=256)` registers or updates a named subscription, completes any pending
backfill, and yields batches from one dedicated connection. `types=None` matches every type; an
empty filter matches none. Batch size is 1–1,000. Filters apply to subsequent transition
statements; existing backlog keeps its original filters. Reusing a name updates filters, so
competing consumers should specify the same filters. Connection failures surface to the caller;
re-enter `subscribe` with the same name to resume.

Each batch exposes `events` (`TaskEvent(seq, id, type, state, attempt, reason)`), `enqueue()`,
`enqueue_many()`, `run()` and `conn`, and holds row locks. `reason` says why the last attempt ended; events of a start and of a
success have none. `await batch.ack()` deletes its rows and commits, together with the tasks of
`batch.enqueue()` and any reaction written on `batch.conn`. Advancing the iterator or leaving the context without ack rolls back for
redelivery; a stale batch cannot be acknowledged. In a batch, first read and do the slow work, then write,
then call `ack()`: what you write holds locks until the batch ends. Never commit or
roll back `batch.conn` yourself. Consumer crashes or ambiguous commit responses may cause
redelivery, while database reactions sharing the acknowledgement transaction stay atomic.

A workflow gets only the events of its own tasks. For tasks that others started, open its
[run](#workflow-runs) in a batch:

```python
async with client.subscribe("count-uppercase", types=["uppercase"], states=["succeeded"]) as feed:
    async for batch in feed:
        # First read and do slow work. From the first write to ack(), others can wait for you.
        tasks = [await client.get_task(event.id) for event in batch.events]
        for task in sorted(tasks, key=lambda task: task.metadata["document"]):
            async with batch.run(Document(), task.metadata["document"]) as run:
                run.state["texts"] = run.state.get("texts", 0) + 1
                await run.enqueue(word_count, Text(text=task.result["stdout"]))
        await batch.ack()
```

The state and the tasks of the runs commit with `ack()`, so each delivered event counts once. An error in the
block undoes only this block: let it leave the loop, or the `ack()` deletes the event. A run stays locked
until the batch ends, and its `on_events` waits. If several consumers share a name, open the runs in one
order, as `sorted` does here: else two batches can wait for each other, and PostgreSQL ends one with an error.

Events cover enqueue, claim, every end of an attempt, release, queued cancel and manual requeue. Heartbeats, progress, dedupe hits, rejected writes,
running cancellation requests and rolled-back transitions produce none. A transition inserts one
row per matching subscription in the same statement; with no subscriptions there are no inserts.

Pulls use `ORDER BY seq FOR UPDATE SKIP LOCKED`; empty pulls roll back before waiting on
`LISTEN fronta_feed` for at most one second. Sequence numbers are allocated before
commit, so a lower sequence can arrive later even with one consumer, and delete-on-ack has no
cursor that could skip it. Several consumers may share a subscription; each gets available
unlocked rows. Delivery is at least once until acknowledgement or retention expiry. For
live-only subscriptions, `(subscription, seq)` identifies a delivery; manual requeue means
`(id, attempt, state)` is not always unique.

Closing a consumer preserves its registration and backlog. `client.unsubscribe(name)` deletes both
transactionally after waiting for matching publishers, deliveries and backfill chunks (they
share-lock the registration row); unrelated subscriptions are not blocked. A busy subscription
or large backlog may exceed `statement_timeout_s`; retry after its consumers finish their
batches. Every consumer retains its registration's permanent generation UUID. Each pull checks it
under the existing registration row lock, held until acknowledgement or rollback. Removal or
replacement ends that iterator permanently, even if the name is reused before its next pull.
Workers purge expired unacknowledged events in bounded batches and log counts per subscription;
monitor backlog, oldest age and `backfill_pending` through `stats()` to stay inside `retention_s`.

### Backfill at registration

Ordinary registration does not replay transitions that happened before it. `backfill` is
opt-in and accepts these values:

| Value | Matching rows projected into the new subscription |
|---|---|
| `None` or `False` (default) | None; ordinary registration does not wait for earlier transactions |
| `True` | Every retained matching task |
| Nonnegative finite seconds or `timedelta` | Terminal rows with `finished_at >= database time - window`, plus every requested queued/running row |

Zero seconds enables a zero-length window; it does not disable backfill. Negative durations,
NaN, infinity and unsupported types raise `ValueError` before connecting. `states` and `types`
apply as usual.

Only a creating call starts a backfill. Reusing a name preserves its backlog and updates its
filters without replaying history, even with `backfill=True`; to backfill a different filter,
unsubscribe and create again. A persisted pending backfill is always resumed, including by calls
that omit `backfill`, with its original absolute time boundary and remaining states; type-filter
updates apply to the remaining chunks. Register consumers at deploy time and never unsubscribe
as part of a restart.

Registration is one upsert that installs a permanent generation UUID for every new name and a
backfill marker (the absolute `since` boundary and per-state cursors) only when requested. Filter
updates and backfill completion preserve the generation. After registration commits, the consumer
captures the virtual transaction IDs currently owned by other connections to this database and
polls that fixed set in `pg_locks` every 250 ms, in autocommit, until all of them end; later
transactions do not extend the wait. Any transition that read the old subscription list has
therefore finished before the scan, and later transactions see the new registration. Virtual
locks exist before snapshots and real XIDs and persist through idle transactions, so ordinary
repeatable-read callers are covered. `pg_stat_activity` supplies only public PID/database
scoping and optional diagnostics; correctness needs no monitoring grants or activity tracking.
Prepared transactions (two-phase commit) and imported snapshots are outside the guarantee.

The wait has no overall timeout: any older transaction in this database delays the consumer's
startup, including this process's own transactions and open batches. Finish them before
awaiting a backfilling subscription. Every five seconds, warnings name the remaining virtual
IDs, PIDs, users, application names and transaction ages where visible. The barrier holds no
registration locks between polls, so unrelated transitions, reactions and feed pulls continue.
Cancellation or connection loss leaves the marker for a later consumer, which captures a fresh
set before resuming. Each wait poll also checks the registration generation without holding a
row lock; deletion or replacement ends the obsolete consumer's wait and yields a closed iterator.

Backfill runs in transactions of at most 5,000 rows, one state at a time in alphabetical order
and ascending task-id order, with `FOR NO KEY UPDATE` on the registration so publishers and
pulls continue. Each chunk checks the permanent generation under that lock before reading the
marker, including when the replacement has no pending backfill. An old consumer therefore cannot
act on a deleted and recreated name. INFO logs report start/resume, states, boundary,
inserted rows, chunks and elapsed time; DEBUG logs report each chunk. `stats()` reports
`backfill_pending` while the marker exists, including during the initial wait.

For stable filters, matching task states present after the registration commit are covered by
backfill or live events, except rows purged before backfill reaches them; use a window
comfortably shorter than `retention_s` minus consumer lag. Backfill projects each retained
task's current state, not its full history: terminal snapshots carry the transition's state and
attempt; queued/running snapshots describe the row when scanned. Backfilled events have a fresh
`created_at`, so their retention starts at backfill time, and there is no ordering guarantee
between live and backfilled events. A transition during registration or backfill may produce
both a live event and a snapshot with identical `(id, attempt, state)` and distinct sequence
numbers: during this window dedupe by that tuple or make reactions idempotent per task.

| Failure | Result |
|---|---|
| Any subscription on a schema of another release | `ConfigurationError` naming the remedy; nothing registered |
| Older transaction stays open | Registration remains pending; only the starting consumer waits, with periodic blocker warnings |
| Connection lost or consumer cancelled | Committed chunks and progress remain; subscribe with the same name to resume |
| Chunk exceeds `statement_timeout_s` | The whole chunk, including its marker update, rolls back; the error surfaces; a later call resumes |
| Concurrent creators or resumers | One marker; chunks serialize and re-read progress, without duplicate inserts |
| Unsubscribe during backfill | Waits for the current chunk, deletes registration and events; the loop stops at its next chunk and the first pull ends |
| Name deleted and recreated while an old consumer is paused | Its next barrier poll, chunk or pull ends the old consumer without touching the replacement marker or events |
| Source task purged between chunks | Its snapshot is no longer available |

Backfill adds one event insert per retained match, once per registration: roughly completion
rate × retention for `True`, or completion rate × window for a duration, plus matching active
tasks. Each barrier poll scans PostgreSQL's lock table; cost depends on the cluster's lock count
and the number of starting consumers. Backfill does not replace application reconciliation for
retention expiry, poison batches or bugs.

## Sandboxed processes

```python
fronta.Sandbox(
    network=None,  # or ["api.example.com:443", "*.example.org:443"], or "full"
    max_seconds=None,  # replaces FRONTA_ATTEMPT_TIMEOUT_S for this process; shorter or longer
    cpu_seconds=3600,  # None: no limit; the same for memory and max_pids
    memory=2 << 30,  # bytes
    max_pids=256,  # processes and threads
    files=(...),  # host paths that the program can read; default: the system paths
    env={},  # more environment variables
    disk=256 << 20,  # bytes, for each of /work, /tmp and /dev/shm
    max_output=256 << 10,  # bytes kept, for each of stdout and stderr
)
```

- **Contract:** the input model as JSON on stdin; cwd `/work`, private and writable;
  `FRONTA_TASK_ID`, `FRONTA_ATTEMPT`, `FRONTA_WORKER_ID` and `FRONTA_SANDBOX_ID` in the
  environment. The result is `{"exit_code", "stdout", "stderr", "truncated"}`; streams are
  drained up to the cap and the rest discarded (`truncated` set); invalid UTF-8 and NUL become
  U+FFFD. Exit code 0 succeeds; anything else is a failed attempt with the same object as error
  metadata. Its `message` also says what the sandbox refused or stopped:
  `exit code 137; it needed more memory than memory=134217728 bytes`. If the program succeeds in
  spite of a refusal, the worker logs it. Process tasks cannot signal a non-retryable failure.
- **Stopping:** SIGTERM to every process of the sandbox, found by its `FRONTA_SANDBOX_ID`
  marker (so `setsid` descendants are reached too) from a thread bounded by the kill timeout,
  then SIGKILL to the sandbox after the grace period, or at once when the lease is lost. So a program
  that ignores SIGTERM runs for at most `max_seconds` plus `FRONTA_GRACE_S`. Every signal goes
  through a pidfd opened before the marker is re-verified, so a recycled pid never receives a Fronta
  signal. Sandboxes die with the worker (`--die-with-parent`); one orphaned in bubblewrap's
  few-millisecond arming window is killed by the next worker with process tasks that starts on the
  host (at start and on the reaper interval).
- **Backend:** bubblewrap (`bwrap` from the Linux distribution). Hosts need unprivileged user
  namespaces; containers need explicit seccomp/AppArmor allowances. A worker with process tasks tries
  each distinct sandbox at its start and refuses to run if one does not work. The program starts
  only when all limits and the proxy are in place.

### Threat model

The program may be hostile: its input can have taken it over, or it runs code that a model wrote. It
must not reach a host that is not on the list, a private or local address, the database, or the
files, environment and secrets of the worker, and it must not use more than its limits. The
application that defines the task is trusted, and so is the kernel.

- **Namespaces:** user, PID, mount, network, IPC and UTS; no nested user namespaces, no capabilities.
- **Files:** only `files`, read-only. A default path that the host does not have is left out; a
  path of yours must exist, and cannot be below `/work`, `/tmp`, `/dev` or `/proc`. `/work`, `/tmp`
  and `/dev/shm` are in memory and limited; the rest is read-only. Nothing is written to the host.
- **Environment:** PATH, HOME, LANG, `FRONTA_*`, the proxy variables and `env` (which may not set
  `FRONTA_*`). The values of `env` do not show in the process list of the host. The only open
  descriptors are stdin, stdout and stderr.
- **System calls (x86-64 and ARM64):** sockets only of the families UNIX, INET, INET6 and NETLINK,
  which a network namespace isolates; no `io_uring`, no kernel keyring, no 32-bit programs. Without
  this filter a program could reach the hypervisor or services of the host through `AF_VSOCK` and
  read keys from the session keyring of the worker.

### Network list

With a list, the sandbox keeps its own empty network. The worker serves an HTTP proxy (`CONNECT` and
plain HTTP) on `127.0.0.1:3128` inside it and sets `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, in
upper and lower case. A program that ignores these variables has no network; Node.js needs
`env={"NODE_USE_ENV_PROXY": "1"}`. The public CA certificates of the host are readable.

- Plain HTTP ends the connection after each answer. `ws://` works only in clients that open a tunnel
  with `CONNECT` for it, as all do for `wss://`.
- An entry is a host and a port. `*.example.org:443` opens all names below `example.org`, not
  `example.org` itself. Write names that are not ASCII in their `xn--` form.
- The worker resolves the name, once for each connection, and connects to the address that it has
  checked. Private, local, link-local, shared and multicast addresses and the addresses of the host
  itself are refused.
- To open a private address, list it literally: `10.0.0.5:8080`, `[fd00::5]:8080`. If the program
  needs a name for it (HTTPS inside a company), list both the name and the address.
- At most 64 name lookups run at once in a worker, at most 8 of them for one sandbox; the others wait.
  After 30 s without an address the request is refused, and the error of the task says whether the
  name server gave no answer or too many lookups wait for one. A lookup counts until the resolver of
  the host gives up, also after the end of its sandbox.
- The proxy takes at most 32 connections at once (more wait) and reads at most 2000 blocks of 64 KiB
  in a second for each sandbox, so that a flood does not keep the worker busy.
- `"full"` gives the network of the host without any filter: also its local services, its private
  networks and its abstract UNIX sockets.

### Limits of a sandbox

| Limit | Worker with its own cgroup | Otherwise |
|---|---|---|
| `memory` | the whole sandbox, with its files in memory; no swap | the private memory of each process |
| `cpu_seconds` | the whole sandbox | each process, rounded up to whole seconds |
| `max_pids` | the whole sandbox | the whole sandbox, but no limit if the worker runs as root |
| `disk` | the content of files; `memory` counts all of a file | only the content of files |
| `max_output`, `max_seconds` | the whole sandbox | the whole sandbox |

The worker says at its start which column applies. It needs a cgroup v2 with the controllers
`memory` and `pids` that is delegated to it alone:

```ini
[Service]
ExecStart=/opt/app/.venv/bin/fronta worker tasks:worker
Delegate=yes
```

The worker moves itself into the child `fronta-worker` of this cgroup and makes one more child for
each sandbox. To try it in a terminal: `systemd-run --user --scope -p Delegate=yes fronta worker ...`.

Without a cgroup, a process that reaches `cpu_seconds` gets SIGXCPU (exit code 152); if it handles the
signal, it gets SIGKILL one second later. A program can also end with the exit code 152 itself, so
the error says only that it probably used too much CPU time.

Without a cgroup, `memory` also counts memory that the program reserves as writable and does not
use. Node.js with four or more worker threads needs a higher `memory`, or None, or a worker with its
own cgroup; with the default it ends with `Failed to reserve virtual memory for CodeRange`. The error
of the task cannot name this limit: the program itself reports that it gets no more memory.

### What the sandbox does not do

- **The kernel is shared.** A hole in the kernel opens the sandbox. For code of unknown strangers use
  a virtual machine around the worker.
- **A listed host gets what the program knows.** The proxy does not look into TLS. A host behind a
  shared front (a CDN) can pass requests on to others, and a listed service that accepts uploads
  accepts them from the program too. Do not give the program a secret that such a host may not have.
- **Without a cgroup of its own, the limits are weak** against a hostile program: 256 processes may
  each use `memory` and `cpu_seconds`, and shared memory (also `memfd` and System V) and stacks count
  nowhere. Each file, also an empty one, takes about 1 KiB of the kernel that `disk` does not count:
  millions of them take several GiB of the host.
- **`files` opens what is there.** A program can connect to a UNIX socket below a path that you
  list. Do not list a home directory, `/run` or a path with credentials.
- **The worker shares its time.** A flood of output or connections takes a part of one core of the
  worker, and up to 64 descriptors for each sandbox with a network list. There is no limit for disk
  or network traffic over time.
- The program can see the id of the worker, which has the host name in it, and the kernel version,
  the CPUs and the total memory of the host.

## Server

`fronta server` is one FastAPI application serving REST under `/api/v1`, MCP (streamable HTTP, official
`mcp` SDK) at `/mcp` and a static dashboard at `/`. It needs only the database, and these extras:

| Install | For |
|---|---|
| `fronta` | the client, `fronta worker` and the other commands |
| `fronta[server]` | `fronta server` with REST and the dashboard |
| `fronta[dashboard]` | the same packages as `fronta[server]`: the dashboard is one page of the server |
| `fronta[mcp]` | `fronta server` with REST, the dashboard and `/mcp` |
| `fronta[bubblewrap]` | no Python package: process tasks need `bwrap` and `prlimit` of the [operating system](#sandboxed-processes) |

Without an extra, the command or `/mcp` (404) says which one to install.

| Operation | REST | MCP tool |
|---|---|---|
| list task types | `GET /api/v1/task-types` | `list_task_types` |
| enqueue | `POST /api/v1/tasks` `{type, input, retries?, priority?, run_at?, key?, limit_key?, metadata?}` → 201 `{id}` | `enqueue` |
| get task | `GET /api/v1/tasks/{id}` | `get_task` |
| list tasks | `GET /api/v1/tasks?type&state&key&run_id&before&limit` → `{items, next}` | `list_tasks` |
| list runs | `GET /api/v1/runs?workflow&key&before&limit` → `{items, next}` | `list_runs` |
| get [run](#look-at-a-run) | `GET /api/v1/runs/{id}` | `get_run` |
| cancel a run | `POST /api/v1/runs/{id}/cancel` → `{id, cancelled}` | `cancel_run` |
| cancel | `POST /api/v1/tasks/{id}/cancel` → `{id, state}` | `cancel` |
| pause / resume | `POST /api/v1/pause` or `/resume` `{task}` or `{tag}` → `{paused_types}`: all types that are paused now | `pause` / `resume` |
| requeue | `POST /api/v1/tasks/{id}/requeue` → `{id, state}` | `requeue` |
| limits | `GET /api/v1/limits` | `limits` |
| set a limit | `POST /api/v1/limits` `{name, rate?, per?, burst?, running?, running_per_key?}` → the limit | `set_limit` |
| stats | `GET /api/v1/stats` | `stats` |

Names, values and rules are those of the [client](#operator-actions); `per` is in seconds. Enqueue validates the input against the published JSON schema and the caps. List returns
summaries without the JSON columns, newest first, keyset-paginated by id (`before`). Errors: 401
missing/invalid token, 404 unknown type, task or run, or a pause of a name that no task type has, 409 not
cancellable or not requeueable, 413 over the cap, 422 invalid input (schema mismatch, `priority` or
`retries` outside their range, NUL or lone surrogates, an oversized key, a `run_at` that is not ISO 8601 text with a time zone, a wrong number
of a limit, an unknown field or query parameter). MCP reports the same cases as tool errors.
Request bodies over `payload_cap + progress_cap + 64 KiB` are refused with 413 before parsing.

While the database does not answer in time, REST gives 503 with `Retry-After`, MCP a tool error that says
"try again", and the log has one line for each request. The work of such a request can be done
already: give an enqueue a `key` if you repeat it. A 500 is an error of Fronta; its traceback is in the log.
`GET /api/v1/openapi.json` describes the REST API. There is no page for it.

**Authentication:** `FRONTA_SERVER_TOKEN` is required; the server refuses to start without it,
so a page in a browser on the same host cannot enqueue or cancel tasks with a cross-origin
request. The token is printable ASCII without spaces. Every request needs `Authorization: Bearer <token>`,
except for `/` and `/static/*`: the page of the dashboard is
public and tells nothing about the system. It asks for the token, sends no request before, and keeps the
token in the browser's local storage until "Sign out". No other page can show it in a frame. The server is
single-tenant, binds 127.0.0.1 by default and is meant for a trusted network or a reverse proxy
that terminates TLS.

**Dashboard:** the first view says if the system is healthy, and if not, what blocks: a limit that
nobody has set, tasks whose type nobody has published, a type of which no task has started in the last
minute, a workflow whose class no worker has or whose code fails, no worker at all. It also says if tasks start late or fail,
and if the events of a subscription or a workflow wait, and for how long. Pauses and the last failures are
below. The other views show the tasks with filters, one task with why it waits or why its last attempt
ended, the [runs](#look-at-a-run) with their state, error and tasks, all limits with their use, all pauses,
and an enqueue form. An operator can set a limit, pause, resume, and cancel a task or a run. The address holds the view, so a link to a task works. It is one static page with the
vendored Alpine.js over the REST endpoints. Every control is labelled and keyboard-operable, and the page
fits a 375 px viewport.

### Reverse proxy

The MCP transport validates the `Host` (and `Origin`) header against an allowlist to defeat DNS
rebinding; with the default loopback bind only loopback names pass. A proxy that keeps the
public hostname needs it listed:

```bash
FRONTA_SERVER_ALLOWED_HOSTS=fronta.example.com          # comma-separated; a bare host matches any port
FRONTA_SERVER_ALLOWED_ORIGINS=https://fronta.example.com  # for browser-based MCP clients
```

```nginx
location / {
    proxy_pass http://127.0.0.1:8000;
    proxy_set_header Host $host;               # or rewrite it to 127.0.0.1:8000 instead of listing it
    proxy_http_version 1.1;
    proxy_buffering off;                       # the MCP endpoint streams server-sent events
}
```

Loopback stays allowed, an unlisted host gets 421 and an unlisted origin 403; REST and the
dashboard do not check the host. Without any allowed host, a non-loopback bind runs the MCP
endpoint with the check disabled (the MCP SDK's default), so prefer listing the names.

The server never closes a connection that sends nothing, and enough of them use up its files. A
server that others can reach needs a proxy with time limits for headers and bodies (nginx has them).

## Configuration

Everything is read from `FRONTA_*` environment variables (see `fronta.Settings`) and validated
at startup. Durations are seconds and must be finite; caps are bytes.

| Variable | Default | Meaning |
|---|---|---|
| `FRONTA_DSN` | — | PostgreSQL connection string or [SQLite address](#sqlite); required wherever Fronta opens its own connections |
| `FRONTA_CONCURRENCY` | 10 | attempts a worker runs at once (both executors) |
| `FRONTA_POOL_SIZE` | 4 | ordinary connections of a client, and the most that its open `transaction()` blocks use in addition; renewals have a reserved connection |
| `FRONTA_CONNECT_TIMEOUT_S` / `FRONTA_STATEMENT_TIMEOUT_S` | 10 / 30 | connection/readiness and statement deadlines; each answer of the database may take the sum of both, so a connection that falls silent cannot hang a worker or a client; your own statements in `transaction()` and `bind()` have only the limit of the server |
| `FRONTA_LEASE_S` / `FRONTA_HEARTBEAT_S` | 30 / 10 | lease length and heartbeat interval (at most half the lease) |
| `FRONTA_ATTEMPT_TIMEOUT_S` | 3600 | an attempt that takes longer is stopped; `Sandbox(max_seconds=)` replaces it for one process task |
| `FRONTA_BACKOFF_S` | 1 | delay before the first retry after an error or a timeout, 0 to 3600; it doubles with each attempt, at most one hour |
| `FRONTA_GRACE_S` | 30 | time a stopped attempt gets to end before it is killed (shutdown, cancel, timeout) |
| `FRONTA_KILL_TIMEOUT_S` | 5 | each hard-stop/verification wait |
| `FRONTA_REAPER_INTERVAL_S` | 15 | how often a worker looks for lost leases and forgotten parked tasks |
| `FRONTA_RETENTION_S` | 604800 | terminal tasks and unacknowledged events expire after 7 days |
| `FRONTA_RUN_RETENTION_S` | 7776000 | a run without open tasks, that nobody has opened, expires after 90 days |
| `FRONTA_RUN_STATE_CAP` | 64 KiB | UTF-8 bytes of the JSON state of a run |
| `FRONTA_WORKFLOW_CONCURRENCY` | 4 | runs whose events a worker handles at once, and as many that it asks for a start at once |
| `FRONTA_WORKFLOW_TIMEOUT_S` | 30 | one call of a workflow method |
| `FRONTA_PURGE_INTERVAL_S` / `FRONTA_PURGE_BATCH` | 600 / 1000 | cleanup interval and maximum rows per deletion batch |
| `FRONTA_PAYLOAD_CAP` / `FRONTA_RESULT_CAP` | 1 MiB | UTF-8 bytes of the JSON encoding |
| `FRONTA_PROGRESS_CAP` / `FRONTA_ERROR_CAP` | 64 KiB | metadata shares the progress cap |
| `FRONTA_LIST_PAGE_SIZE` / `FRONTA_LIST_PAGE_MAX` | 50 / 200 | default and maximum task-list page size |
| `FRONTA_SERVER_HOST` / `FRONTA_SERVER_PORT` / `FRONTA_SERVER_TOKEN` | 127.0.0.1 / 8000 / required | the server never runs without a token |
| `FRONTA_SERVER_ALLOWED_HOSTS` / `FRONTA_SERVER_ALLOWED_ORIGINS` | — | Host / Origin values the MCP endpoint accepts besides loopback (comma-separated) |
| `FRONTA_BWRAP_PATH` | `bwrap` | Linux workers containing process tasks only |
| `LOG_LEVEL_OURS` / `LOG_LEVEL_LIBS` | INFO / WARNING | log levels for Fronta and for libraries |

Fronta's connections carry an `application_name`, so `pg_stat_activity` tells them apart:
`fronta-client` (claims, completions and the operations of a client, up to `pool_size`),
`fronta-transaction` (open `client.transaction()` blocks, up to `pool_size`, none before the first
one), `fronta-workflow` (open calls of `on_events` and `decide_start` in a worker, up to
`2 * workflow_concurrency`, none without workflows), `fronta-hints` (one, after the first wake-up), `fronta-renewal` (one, if a worker uses the
client), `fronta-listener` (one for each worker), `fronta-feed` (one for each open feed) and
`fronta-init`. A worker whose handlers open
no transactions therefore uses up to `pool_size + 3` connections, and one with workflows up to
`2 * workflow_concurrency` more (`workflow_concurrency` if no class has `decide_start`).

## Database

### Initialization and upgrades

`fronta db init` installs the tables, the functions and `fronta.meta.schema_version` atomically
and idempotently. It defaults to a five-minute statement deadline including lock waits;
`--timeout SECONDS` or `FRONTA_STATEMENT_TIMEOUT_S` overrides it. `fronta db sql` prints the same
transactional DDL for administrator review. `fronta db init`, workers, servers and subscriptions
require exactly the schema version of their release; they refuse any other one and name the remedy.
Producers do not check it.

There is no migration between schema versions. To upgrade to a release with another schema version:
stop the producers, let the old workers empty the queue, then stop them and the consumers. Drop the
schema (`DROP SCHEMA fronta CASCADE`, which deletes all tasks, results, events and subscriptions) or
take a new database. Install the new release, run `fronta db init` and start the new workers, consumers
and producers. Mixed-version operation is unsupported. Release-specific notes (renamed calls, removed
settings) are in the [changelog](CHANGELOG.md).

### Schema notes

`lease_until` is deliberately not indexed and `fronta.tasks` keeps 10% free space per page
(`fillfactor = 90`), so heartbeats are heap-only updates (measured 5000/5000 HOT, a third of the
WAL). `tasks_key_idx (key, id) WHERE key IS NOT NULL` serves listing by key over history. The
events table has an index on `created_at` so expiry checks never scan an unexpired backlog.

`tasks_state_idx` does not contain succeeded tasks, because nearly all old tasks have succeeded. Your own
query for another state uses it only if its text contains `state <> 'succeeded'`. `tasks_failed_idx` finds
the last failures for `stats()`; only a task that fails writes to it. `tasks_run_idx (run_id, state, id)`
has only the tasks of runs, and adds about 10% to their WAL.

`gate` is the name of the workflow whose `decide_start` must permit the start, or `''`. It is in the queue
indexes, so a claim does not read tasks that its worker cannot ask for. `claimed_at` is the time of a
claim that waits for `decide_start`; it is null for all other tasks.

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
[Workflow runs](#workflow-runs) keep the same promises, with the rules below. All processes must run on one
machine, on a local disk. The file is in WAL mode: a backup needs `VACUUM INTO` or the backup call of SQLite,
not a copy of the file while a process uses it. Do not delete, move or replace the file while a process uses
it: from then on each call raises `sqlite3.OperationalError`, until you restart the processes.

**Wake-up.** There is no NOTIFY. Each worker looks every 50 ms if the file has a new commit, so it also
hears of your own commit after `bind`. It starts scheduled tasks, retries and the tasks of a rate exactly on
time, [as on PostgreSQL](#wake-up).

**Feeds.** `client.subscribe()` keeps the promises of the [event feed](#event-feed). Its batches are different,
because the only lock is the one for the whole file:

| | PostgreSQL | SQLite |
|---|---|---|
| An open batch | locks its events | marks its events for `lease_s` and renews the mark every `heartbeat_s` |
| The events of a consumer that was killed (`kill -9`, power loss) come again | at once | after at most `lease_s` (30 s); newer events can come before them |
| From the first `batch.enqueue`, `batch.run` or `batch.conn.execute`, also of a `SELECT`, to the end of the batch | others work on | all other writers of the file wait |

On both, the end of the loop, an error and a cancellation give the events back at once. `client.close()` does
this on SQLite; on PostgreSQL an open batch can still be acknowledged after it. If a consumer stood still for longer than `lease_s` and another one has its events, the first use of the batch or
`ack()` raises `RuntimeError`, and nothing of the batch is stored. A backfill waits for no older transactions.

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

**Workflow runs** use the same one write lock; a run has none of its own:

- `client.run()` takes the lock when it opens the run, so all writers wait until the block ends. Who waits
  longer than `FRONTA_STATEMENT_TIMEOUT_S` gets `sqlite3.OperationalError` here, not `TimeoutError`.
- `on_events` and `decide_start` take it with their first write: `run.enqueue`, `run.retry`, `run.cancel` or
  any SQL on `run.conn`. `run.state` is stored at the end. So compute first and write last. Code that
  keeps the lock for more than a third of `FRONTA_LEASE_S` fails, like after `workflow_timeout_s`.
- If somebody else changes the run before this first write, the method is called again with the new state
  and the new events. This is no error: `failures` does not count it. After three such calls in a row, the
  next one takes the lock at its begin, so a run that changes all the time goes on too.
- In these methods, use `run`. A write with a `client` on the same file would wait for itself, so it raises
  `RuntimeError`.
- An error in your SQL on `run.conn` undoes only this statement. If you catch it, the rest is stored.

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
- A plain `sqlite3` connection blocks your event loop while it waits for the lock. If a
  `client.transaction()` of the same process holds the lock, both wait until "database is locked".

**Speed**, on a machine with much other work (fsync 9 ms): 1,100 tasks without work per second with
`FRONTA_CONCURRENCY=64` and 650 with 20, with four processes not more; 65 enqueues per second one after
another, 6,000 at the same time; from the enqueue to the start 30 ms. One consumer gets 70 batches per second,
that is 14,000 events with `batch_size=256`. An idle worker writes nothing and
looks at the file every 50 ms (2% of a core).

### PostgreSQL configuration

Use PostgreSQL 18 for new deployments. Keep task commits durable and run PostgreSQL on storage
with predictable write latency; Fronta does not change server settings. The profile below was
used for the physical Linux sustained-load test and the throughput tests. It is a starting point
for a server with at least 8 GiB available to PostgreSQL:

```ini
shared_buffers = 2GB
max_wal_size = 4GB
backend_flush_after = 256kB
bgwriter_flush_after = 256kB
fsync = on
synchronous_commit = on
full_page_writes = on
```

For a dedicated database host, start `shared_buffers` near 25% of RAM and leave room for the OS
cache, connections and application processes. The flush settings encourage smaller, continuous
writeback; benchmark them on your storage. `max_wal_size` is a checkpoint target, not a disk
limit: monitor free disk space and WAL retention, especially with replication slots. Keep
durability enabled when measuring capacity; turning it off changes the guarantees being tested.
Size `max_connections` for the whole deployment (see [configuration](#configuration)).
[PostgreSQL memory and writeback settings](https://www.postgresql.org/docs/18/runtime-config-resource.html),
[WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html).

### Retention and transaction hygiene

Fronta uses ordinary task and event tables, without partitioning. Workers delete finished tasks
older than `retention_s` in bounded batches; queued and running tasks remain. This bounds
retained history during continuous operation: 3,000 completions/s with 20-minute retention keeps
roughly 3.6 million finished tasks, and seven-day retention at the same rate roughly 1.8 billion.
Choose retention and storage for the history you need. PostgreSQL vacuum makes deleted space
reusable, so database files stop growing without shrinking.

Keep caller-owned transactions and feed batch blocks short. An open write transaction anywhere in
the same database can prevent PostgreSQL from reclaiming obsolete task and event row versions,
even when it holds no locks on Fronta tables; claims and feed pulls then have more obsolete
entries to inspect. An operator can use `idle_in_transaction_session_timeout` to limit abandoned
transactions; Fronta does not terminate caller-owned transactions.

Monitor completion rate against arrival rate, queued backlog, oldest retained task/event,
relation size, old transactions, autovacuum and disk waits. Stable throughput with bounded
backlog and reusable storage is the capacity objective. If latency spikes, correlate PostgreSQL
wait events with disk writeback and memory pressure: a WAL flush can wait behind data-file writes
on the same device, and a host that swaps heavily cannot certify performance.
[Transaction timeouts](https://www.postgresql.org/docs/18/runtime-config-client.html),
[vacuum and space reuse](https://www.postgresql.org/docs/18/routine-vacuuming.html).

## Guarantees and their limits

- A task starts at most `1 + retries` times, plus once for each `requeue`; with `retries=0` it never
  starts twice. After a lease loss, an attempt with a successor can still be running: the execution
  token rejects the writes of the stale worker, but its side effects are yours.
- `worker_lost` says only that the outcome is unknown: perhaps the handler ran
  ([reasons](#retries-and-reasons)).
- A claim never starts with a consumed lease: lease timestamps are taken when the row is written,
  a claim skips busy type rows, and claimed rows dispatch as soon as the batch returns. A row that
  reaches the worker late renews its lease first; a handler never starts with an old lease. Renewals
  use a reserved connection and bounded statements; a worker that cannot confirm a renewal stops
  the attempt before its lease ends. A database outage can still cause lease loss.
- Every attempt belongs to its worker until settled, including when `Worker.run()` is cancelled
  or a background loop dies.
- `running` and `running_per_key` of a limit bound valid leases, not live processes.
- With an idle worker and a responsive database, hints wake claims promptly; a look each second and
  fenced heartbeat replies recover lost hints. A cancellation hint requests a durable check and cannot
  cancel a newer attempt by itself.
- The reaper requeues up to 100 expired leases per pass in every worker: after a whole fleet
  dies, a backlog of `n` expired leases is back in the queue within about `n / (100 × workers)`
  reaper intervals.
- Deterministic bad results (cycles, nesting beyond 200 levels, unstorable text) fail without
  retry; unencodable exception text is sanitized, so the outcome is always recorded.
- Run workers under a supervisor: exit status 70 means a handler ignored cancellation or blocked
  the event loop for a lease, 71 that an essential background loop died, 72 that the database did
  not confirm every outcome before the end of a shutdown. Let the supervisor wait longer than the
  [longest stop](#lifecycle) before it kills the worker.
- The limits for memory and CPU time count for a whole sandbox only if the worker has its own
  cgroup ([table](#limits-of-a-sandbox)).

## Performance

Claims batch up to free slots, 256 rows and 512 KiB of stored input; one oversized input is
still admitted, and stored size does not bound decoded Python memory. Completion batches flush
immediately when idle and coalesce while a write is in flight. Completion and renewal rows lock
in ascending task-id order.

All hints of a client share one connection, opened for the first one. Only hints use asynchronous
commit; task transitions and feed acknowledgements stay durable. Without an answer for five seconds
the sender connects again; a graceful close allows five seconds to send what waits, an immediate
close discards it.

After a lost or refused connection, the listener, the sender and each pool of a client wait before
each new try: 0.1 s, then twice as long each time, up to 1 s, minus up to 20%. A new connection must
answer a query before others can follow without a pause, and the pause starts from 0.1 s again only
after ten seconds without a failure. So a server or a proxy that accepts connections and closes them
at once gets at most about one new connection per second from each of them.

[Benchmark results](benchmarks/RESULTS.md) record measured capacity and fault recovery;
[replay instructions](benchmarks/README.md) describe the workloads.

## Security model

- **Database.** Fronta needs a role that can create the `fronta` schema (`fronta db init`) and
  read and write its tables. Task inputs, results, progress and error metadata are stored as JSONB
  in the application's database: treat them like any other application data (encryption at
  rest, backups, access control). Execution tokens never leave the worker and the database, and
  the server never exposes them.
- **Server.** Loopback bind and a mandatory bearer token by default; see [server](#server).
  Request bodies are capped before parsing.
- **Sandbox.** Holds a hostile program as far as the shared kernel does; see the
  [threat model](#threat-model) and [what the sandbox does not do](#what-the-sandbox-does-not-do).
- **Handlers.** asyncio handlers run in the worker process with the worker's privileges and
  database access; they are trusted code.

Report vulnerabilities privately to the maintainer listed in `pyproject.toml` rather than in a
public issue.
