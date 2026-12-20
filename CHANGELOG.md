# Changelog

All notable changes to Fronta are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). Pre-1.0, minor versions may change the schema and the
contracts. Backward compatibility with older Fronta releases or schemas is not supported;
follow each release's database initialization instructions.

## [Unreleased]

The schema version is now 4 and there is no migration from an older one: let the old workers empty
the queue, stop all old clients, drop the schema `fronta` (or take a new database) and run
`fronta db init`. [Procedure](REFERENCE.md#initialization-and-upgrades).

### Added

- `fronta.Client(dsn)`: everything goes through one object for one database, and nothing is global.
  Two clients for two databases can live in one process. `async with client:` (or `open()` and
  `close()`), `init`, `enqueue`, `transaction`, `bind`, `get_task`, `list_tasks`, `cancel`, `requeue`,
  `pause`, `resume`, `set_limit`, `limits`, `stats`, `subscribe` and `unsubscribe`.
- `client.transaction()` commits tasks and your own SQL together without a connection of your own. It
  commits or raises: also when your code has caught the error of a failed statement.
- `batch.enqueue()` adds tasks to the transaction of a feed batch.
- `enqueue_many()` of the client, a transaction, `bind`, a run and a feed batch: one task for each input in
  one commit, all or none, with the ids in the order of the inputs. `key` and `limit_key` can have one
  value for each input.
- `list_tasks` and `cancel` in Python; before, only the server had them.
- `retries=` on every enqueue call (Python, REST, MCP, dashboard). A task starts at most `1 + retries`
  times, plus once for each `requeue`. The default is 0: a task never starts twice, also not after a
  shutdown or the loss of its worker.
- Limits: a task type names one with `limit=`, several types can share it, and `client.set_limit(name,
  rate=, per=, burst=, running=, running_per_key=)` or `fronta limit set` gives its numbers. New are the
  rate, and a change while the tasks wait. Many waiting tasks of one `limit_key` no longer slow down the
  claims. `client.limits()` and `fronta limit list` show all limits. Tasks wait until their limit is set.
- Tags: `tags=[...]` of a task type, and `client.pause(tag=)`. After a pause has returned, no worker
  starts such a task, also of a type that a worker publishes later.
- `fronta pause` and `fronta resume`, each with `--task` or `--tag`.
- `waiting` in `get_task` and `stats()` says why a task does not start: `not_published`, `scheduled`,
  `paused`, `limit_not_set`, `key_limit`, `parallel_limit` or `rate_limit`. For a task type also `no_starts`:
  nothing holds it, but no task has started in the last minute.
- `reason` says why the last attempt ended: `error`, `non_retryable`, `invalid_input`,
  `invalid_result`, `timeout`, `shutdown`, `worker_lost` or `cancelled`. It is in `get_task`,
  `list_tasks`, events, REST, MCP, the dashboard and the column `fronta.tasks.reason`.
- Workflow runs: `client.run(workflow, id)` opens a run with a small JSON state, and `on_events` of your
  class gets each task of the run once it has finished. The state, new tasks, `run.retry` and
  `run.cancel` commit together with the events, and so does your own SQL on `run.conn`. `Worker(..., workflows=[...])`, `client.list_runs()`,
  `workflows` in `stats()`, and the settings `FRONTA_WORKFLOW_CONCURRENCY`, `FRONTA_WORKFLOW_TIMEOUT_S`,
  `FRONTA_RUN_STATE_CAP` and `FRONTA_RUN_RETENTION_S`. [Rules](REFERENCE.md#workflow-runs).
- `batch.run(workflow, id)` opens a run in the transaction of `batch.ack()`, for tasks that others started.
  [Example](REFERENCE.md#event-feed).
- `decide_start` of a workflow decides about each start of its tasks: start, `RunAt(time)` or
  `Stop(reason)`. New reason `stopped` and new value `workflow` of `waiting`.
  [Rules](REFERENCE.md#decide_start).
- SQLite: `sqlite:///app.db` for small applications on one machine, also with several worker processes, and
  `sqlite://` for tests. All operations except event subscriptions and workflow runs work as on PostgreSQL, and `bind`
  takes connections of `sqlite3`, `aiosqlite` and SQLAlchemy. [Rules](REFERENCE.md#sqlite).
- `Worker.run(until_idle=True)` ends when no task of this worker is open, for tests.
- The settings `FRONTA_ATTEMPT_TIMEOUT_S` (3600) and `FRONTA_BACKOFF_S` (1) of the worker.
- Scheduled tasks, retries and the tasks of a rate start on time: a worker sleeps exactly until the next
  of them. Before, it looked once per second. Several workers use all of a slow rate.
- `Sandbox(network=["api.example.com:443", "*.example.org:443"])` opens single hosts for a process,
  through a proxy in the worker. It refuses all others, and private addresses that are not on the
  list. [Network list](REFERENCE.md#network-list).
- `Sandbox(max_seconds=)` replaces the attempt timeout for one process task.
- The limits for memory, CPU time and processes count for the whole sandbox if the worker has its own
  cgroup (systemd: `Delegate=yes`). The worker logs at its start which limits apply.
- The error of a process task says what the sandbox refused or stopped, for example
  `exit code 137; it needed more memory than memory=134217728 bytes`.
- The extras `fronta[mcp]`, `fronta[dashboard]` (the same packages as `fronta[server]`) and
  `fronta[bubblewrap]`. [What each one is for](REFERENCE.md#server).
- Limits in REST (`GET` and `POST /api/v1/limits`), MCP (`limits`, `set_limit`) and the dashboard.
- `limits()` also returns the use of each limit now and the limits that nobody has set.
- `stats()` also returns all pauses, the number of recent failures, the last five failures, the types that
  only queued tasks name, and for each task type how long the worker of a running task is gone.
- `fronta stats`, `fronta task list` and `fronta task get`.
- Workflow runs in REST (`GET /api/v1/runs`, `/runs/{id}`), MCP (`list_runs`, `get_run`), the CLI (`fronta run
  list`, `fronta run get`) and the dashboard: the state, the last error with the time of the next try, and
  the tasks. `list_tasks(run_id=)` lists the tasks of one run. `client.cancel_run(id)` and the same in REST,
  MCP, the CLI and the dashboard stop a run, also without its class.
  [Rules](REFERENCE.md#look-at-a-run).
- The first view of the dashboard says if the system is healthy, and if not, what blocks. Each view and each
  task has its own address.

### Fixed

- Holes in the sandbox of a process task. Without any network, a program could connect to services of
  the host and to the hypervisor through `AF_VSOCK`, and read keys from the session keyring of the
  worker. It could fill half of the memory of the host with files in `/`, `/dev` and `/dev/shm`. It
  could read the `PATH` of the worker, and each user of the host could read the values of
  `Sandbox.env` in the process list.
- If an attempt was cut off while its sandbox started, the worker could wait for ever for the start,
  and a `bwrap` process could stay. The program of the task did not run.
- The log no longer says `heartbeat rejected: lease lost` for an attempt whose outcome is stored.
- MCP refuses an argument that it does not know, and REST an unknown query parameter. Before, they ignored
  it: a task with a misspelled `limit_key` started without its limit.
- A task whose `run_at` was before the year 1 or after the year 9999 in UTC broke each list that
  contained it, and the worker that claimed it. Every enqueue refuses such a time now.
- MCP, REST and the CLI no longer guess a number: MCP `cancel` with `{"id": true}` cancelled task 1,
  `/tasks/1_0` was task 10, and a `run_at` of 5 in REST was a time in 1970. `run_at` is ISO 8601 text.
- While the database was slow or gone, the server gave a 500 without a reason and wrote a traceback for
  each request. Now it is a 503 with `Retry-After` (MCP: an error that says "try again") and one line.
- After a restart of the database, each closed connection in the pool of a client or a server cost one
  call an error. The pool now finds them without a round trip and replaces all at once.
- Another page could show the dashboard in a frame and get a click of the operator. The server now forbids
  it, and forbids caches to keep answers of the API.
- A filter of `list_tasks` with a NUL character is an error (422) and no longer a database error (500).
- An error in the settings does not print their values any more: they include the DSN with its password.
- A lease renewal does not wait for rows that another transaction holds. Before, one such row could
  cost all tasks of the worker their leases.
- A worker that lost a lease and claimed the same task again no longer loses track of the new
  attempt when the old one ends. Before, the new attempt was not renewed or counted: its lease
  expired, its outcome was rejected, and the retries of the task could be used up the same way.
- An enqueue on a connection of the application works with any row factory. With `dict_row` in
  autocommit mode, and with `namedtuple_row` in a transaction, it stored the task and then raised
  an error, so a retry stored it twice.
- If the connection of a subscription is lost, the error or the cancellation that ends the consumer
  stays; before, the error of the rollback replaced it. Without another error, the lost connection
  is reported, as before.
- A result that PostgreSQL refuses fails only its own task (`ResultSerializationError`, no retry).
  Before, every outcome in the same completion batch was lost and charged as an expired lease.
- A database outage longer than the lease, a database clock that went back, or two workers forked
  from one application could start a task once more without counting the attempt, because a worker
  took running tasks for claims that it had never received. A worker now releases only the tasks of
  the exact claim whose answer got lost, also when this claim commits after the connection broke.
- A worker that cannot renew a lease stops the handler a quarter of a heartbeat interval before the
  lease ends; before, the handler stopped shortly after the end, when another worker could already
  run the task. A renewal connection that falls silent no longer delays this stop. A sandbox is
  killed at this moment; before, it kept its grace period after the end of the lease. Neither this
  kill nor the SIGTERM before it waits for a free thread of the application.
- Settings whose lease leaves no time to start a task are refused; with them, a worker claimed tasks
  and gave them back without an end.
- A handler never starts with an old lease or after a shutdown signal. Before, it could start after
  its task had already failed, when another handler had blocked the event loop.
- A task whose claim was answered late no longer ends as `worker_lost` without a start.
- If PostgreSQL or a proxy accepted each connection and closed it at once, a client connected again for
  each call, up to 200 times per second in one process. Some processes could use all local ports of the
  host. Now the listener, the sender of hints and each pool try about once per second.
- After such an outage a free worker could wait 10 s before it looked for tasks again. Now it looks
  within about one second.
- A database connection that falls silent without an end no longer hangs a worker, which then claimed
  nothing more, a call of the client, the begin or the end of a `client.transaction()` block,
  `subscribe()` or its consumer. After `FRONTA_CONNECT_TIMEOUT_S` plus `FRONTA_STATEMENT_TIMEOUT_S`
  without an answer the operation fails like one on a broken connection, also when it was cancelled.
- After a database outage, clients and workers connect again within seconds. Before, the pause
  between two tries grew with the outage, up to minutes, so an outage of 20 s could cost a lease of
  30 s.
- A worker publishes all its task types with one statement; with hundreds of types and a slow
  connection, its start took too long.
- A second signal or the cancellation of `Worker.run()` during a claim gives the claimed tasks back;
  before, they waited for the end of their leases.
- A claim no longer locks queued rows of published types that its worker does not accept. Such
  locks could make the queue look empty to the workers of those types until their next poll.
- Workers, servers and subscriptions refuse a database whose schema version differs from their
  release, older or newer. A 0.5.0 database passed the 0.6 check and failed later.

- A commit of the application never waits for Fronta. `client.bind(conn)` sends no NOTIFY in your
  transaction any more: it made all commits of the server wait for one lock. The client wakes the
  workers from its own connection some milliseconds after your commit.
- A worker whose listener lost its connection looks for tasks as soon as it is back, and notices a
  listener connection that fell silent.

### Changed

- `client.bind(conn)` needs an open client, on the event loop that opened it. Before, it needed none.
- Workers listen on one channel, `fronta_wake`, with payloads such as `task:<type>`. The channels
  `fronta_limit` and `fronta_cancel` are gone.
- `fronta db init` refuses a database that belongs to any other release, older or newer.
- A shutdown uses an attempt of each task that it stops after the grace period: without an attempt
  left, the task is `failed` with the reason `shutdown`. Before, it always went back to the queue. A
  task that was claimed but not started still goes back, and no longer counts as an attempt.
- A worker that is stopped while its database is gone ends by itself soon after the grace period. One
  error line names the tasks whose outcome it did not store, and the exit status is 72. Before, it
  waited for the database without a limit. [Longest stop](REFERENCE.md#lifecycle).
- A retry after `shutdown` or `worker_lost` starts at once, without the backoff.
- `requeue` permits exactly one more start, without retries.
- The task types of `GET /api/v1/task-types` and `list_task_types` have `tags` and `limit_name` in place
  of `policy`, and the task types of `stats()` have also `tags`, `limit`, `waiting` and `queued_parked`.
- `pause` and `resume` accept a name that no worker has published yet, with a warning in the log.
- `POST /api/v1/tasks` refuses unknown fields with 422. Before, it ignored them.
- The server has no pages that describe its API any more (`/api/docs`, `/redoc`): they were public and
  loaded scripts of other hosts into the origin that holds the token. `GET /api/v1/openapi.json` has the
  description, with the token. Without it only `/` and `/static/*` answer.
- A `FRONTA_SERVER_TOKEN` with spaces or characters outside ASCII is refused at the start. Before, the
  server refused each request with it.
- `fronta[server]` no longer installs the package `mcp`: `/mcp` needs `fronta[mcp]`.
- `stats()` returns a `Stats` object in place of a dict: `stats.types[0].running`.
- `POST /api/v1/pause` and `/resume` with `{task}` or `{tag}` replace
  `/api/v1/task-types/{type}/pause` and `/resume`. They return `{paused_types}`. The MCP tools `pause` and
  `resume` take `task` or `tag` in place of `type`.
- A list by type, or of succeeded tasks, stays fast with a million tasks in other states.
- `import fronta` is about four times as fast. The formats `iri` and `iri-reference` of a hand-written
  schema are checked only if `rfc3987-syntax` is installed.
- `Worker(client, tasks, *, lifespan=None)` and `fronta.server.create_app(client)` take a client in
  place of `settings`. In a handler, `ctx.client` replaces `ctx.enqueue`.
- `application_name` is `fronta-client` in place of `fronta-worker`, `fronta-server` and `fronta-sdk`.
  Connections of `client.transaction()` are `fronta-transaction`.
- A process task has limits without any setting: 2 GiB of memory, one hour of CPU time, 256 processes
  and threads. `None` takes a limit away. Before, only disk and output had a limit.
- Where `memory` counts for each process, it counts the private memory of the process
  (`RLIMIT_DATA`), not its address space: programs with many threads reserve much more than they use.
- The fields of `Sandbox` have new names: `memory` (`memory_bytes`), `cpu_seconds` (`cpu_time_s`),
  `disk` (`tmpfs_bytes`), `max_output` (`max_output_bytes`) and `files` (`ro_binds`).
- The program of a process task starts only when all limits are set, and never after a stop that came
  before its start. The command `prlimit` (util-linux) is not needed any more.

### Removed

- `FRONTA_POLL_INTERVAL_S`. A worker looks once per second in case a hint got lost; nothing else polls.
- The global functions and the calls that took a connection:

  | Before | Now |
  |---|---|
  | `configure(settings)`, `open_pool()`, `close_pool()` | `Client(dsn, settings=...)`, `async with client:` |
  | `await task.enqueue(input)` | `await client.enqueue(task, input)` |
  | `await task.enqueue(input, conn=conn)` | `await client.bind(conn).enqueue(task, input)` |
  | `await task.enqueue(input, conn=batch.conn)` | `await batch.enqueue(task, input)` |
  | `await ctx.enqueue(task, input)` | `await ctx.client.enqueue(task, input)` |
  | `get_task`, `requeue`, `stats`, `subscribe`, `unsubscribe` | the method of the client |
  | `pause(name)`, `resume(name)` | `client.pause(task=name)`, `client.resume(task=name)` |

- The retry rules of the task definition, `Policy` and `Backoff`, with their columns:

  | Before | Now |
  |---|---|
  | `@task(..., max_attempts=3)` (the default) | `client.enqueue(..., retries=2)` |
  | `@task(..., attempt_timeout=...)` | `FRONTA_ATTEMPT_TIMEOUT_S` of the worker |
  | `@task(..., backoff=Backoff(...))` | `FRONTA_BACKOFF_S` of the worker; factor 2, at most one hour |
  | `failures` | `attempt` (starts so far) and `max_attempts` |
  | the error types `AttemptTimeout` and `LeaseExpired` | the reasons `timeout` and `worker_lost` |

- The limits of the task definition, with their columns:

  | Before | Now |
  |---|---|
  | `@task(..., max_concurrency=4)` | `@task(..., limit="name")` and `set_limit("name", running=4)` |
  | `@task(..., max_concurrency_per_key=2)` | the same, with `running_per_key=2` |
  | `concurrency_key=` of an enqueue call (Python, REST, MCP) | `limit_key=` |

- `fronta db init --prune` and versioned claim functions (`claim_v1` is now `claim`): they served
  mixed-version operation, which is not supported.

## [0.6.1] - 2026-11-13

Dependency maintenance. No API or schema changes: 0.6.0 databases need no `fronta db init`, and
0.6.0 and 0.6.1 clients can run side by side.

### Security

- The `server` extra requires `mcp>=2.2`. Earlier MCP SDK releases let clients accumulate
  StreamableHTTP sessions without bound (GHSA-84m7-p3x7-pcfv), a resource-exhaustion path on the
  authenticated `/mcp` endpoint. Upgrade server installs with `pip install -U "fronta[server]"`.
  Fronta authenticates with its own bearer token, so the PyJWT advisories fixed in 2.14/2.15 do
  not reach its code paths; upgrade PyJWT anyway if your environment still pins an older release.

### Changed

- Tested against current dependency releases, including FastAPI 0.162, Starlette 1.10,
  uvicorn 0.54, psycopg 3.3.9 and pydantic 2.14. Declared lower bounds are otherwise unchanged.

## [0.6.0] - 2026-09-17

### Added

- Opt-in `subscribe(..., backfill=True)` to project retained matching task rows, or a seconds /
  `timedelta` window for terminal rows. Backfill uses short resumable chunks, coordinates concurrent
  creators and consumers, and finishes before the feed opens. Live/backfill duplicates require
  `(id, attempt, state)` dedupe during backfill or idempotent reactions.
- Registration waits on a captured set of virtual transaction locks without stalling unrelated
  queue work. Resuming consumers capture afresh; permanent registration generations prevent an old
  consumer from backfilling or consuming a replacement registration. Long waits report blocking
  sessions. Prepared transactions and imported snapshots are outside the backfill guarantee.
- Per-subscription `backfill_pending` in `stats()`, and backfill progress logging.

### Changed

- README now covers use cases, alternatives, measured performance and setup.
- `fronta db init` adds nullable `subscriptions.backfill` JSONB and a permanent `generation` UUID
  without changing the schema version or transition statements. Run it before using any 0.6.0
  client. Subscriptions require both columns, and statistics require `backfill`; there are no
  fallbacks for the 0.5.0 schema. Stop old clients, initialize the database, then start the new
  release; mixed-version operation is unsupported.

### Fixed

- Keep the pidfd syscall fallback for Linux Python builds that omit the standard-library wrappers,
  including uv-managed Python. Process ownership checks and pidfd-based signalling are preserved.
- Deleted subscriptions end their consumers permanently, including when the name is recreated
  during startup, after backfill completes, or between batches. Obsolete consumers waiting on a
  registration barrier stop without waiting for unrelated transactions to finish.

### Removed

- Legacy claim-function refresh logic and mixed-version stress rehearsals.
- `Backoff.delay_bounds()`, which only the tests used; read `run_at` on the task row instead.
- `SPEC.md`, `SECURITY.md`, `docs/postgresql.md` and `docs/reference.md`: their content lives in
  the top-level `REFERENCE.md`.

## [0.5.0] - 2026-09-16

### Added

- Durable named event subscriptions, competing consumers and delete-on-ack batches. Database
  reactions on `batch.conn` commit atomically with acknowledgements.
- SDK, REST and MCP pause/resume, failed/cancelled task requeue, queue/subscription statistics,
  and JSON task metadata.
- Versioned claim functions, schema checks at startup, `fronta db sql` and `db init --prune`.

### Changed

- PostgreSQL 18 is the default; PostgreSQL 16+ and Python 3.12–3.14 remain supported.
- Automatic bounded claim/completion batches, worker-wide batched renewals through a reserved
  connection, and coalesced post-commit hints. Task writes and feed acknowledgements stay durable.
- One claim path handles single/multiple types, skips busy rows and enforces published limits.
  Candidate searches skip locked rows while scanning, reducing repeated work under contention.
- Idle polling adapts from 50 ms to a one-second ceiling (previous default: five seconds).
- Declared results are serialized by alias and checked against their published serialization
  schema. The existing `jsonschema` dependency is now included in the base install.
- `db init` defaults to a five-minute deadline; `--timeout` or `FRONTA_STATEMENT_TIMEOUT_S`
  overrides it. Configuration and schema errors are reported clearly by both CLI entrypoints.

### Fixed

- Delayed cancellation hints cannot stop a newer attempt. Cancellation is confirmed durably
  using that attempt's execution token.
- Completion, orphan-release and renewal batches lock tasks consistently to avoid deadlocks;
  expired attempts no longer consume healthy attempts' renewal budgets.
- Completion batches keep indexed task lookups when database state statistics are stale.
- Repeated worker cancellation waits for asyncio handler cleanup before releasing resources.
  Persistent sandbox process handles verify ownership before they can be signalled.
- Subscription deletion no longer takes a global exclusive table lock. It waits only on matching
  publishers/deliveries and prevents stale readers from inserting events after removal.
- Invalid task names, Boolean priorities and excessively nested API input return validation
  errors. HTTP/MCP body limits include the configured metadata allowance.
- Caller-owned enqueue transactions notify both workers and feed consumers after commit.
- Event expiry checks use a timestamp index, avoiding full scans of unexpired feed backlogs.

### Upgrade

`subscribe_events()` is replaced by `subscribe(name)` with explicit batch acknowledgements.
Pause producers, gracefully stop 0.4.x workers, install this version, run `fronta db init`, then
restart connections and the fleet. Use this pause for the initial schema change. See the complete
[upgrade instructions](REFERENCE.md#initialization-and-upgrades).

## [0.4.0] - 2026-09-05

### Changed

- Leases: claim and heartbeat timestamps come from `clock_timestamp()` when the row is written,
  claims wait at most half a lease for a type's row and give up the round instead of returning a
  consumed lease, each claimed row starts as soon as its own claim returns, and a row that reaches
  the worker late renews its lease first or steps aside. The schema's default of `now()` for
  `started_at`/`run_at` is unchanged.
- Lease renewals go through one connection per worker reserved for them (`fronta-renewal`), on a
  fixed cadence, each bounded end to end by `Settings.renew_timeout_s`; `heartbeat_s` must be at
  most half of `lease_s`.
- Cancelling `Worker.run()` settles or explicitly abandons every attempt before the pools close;
  an essential background loop that dies shuts the worker down in order with exit status 71.
- Stored inputs are the model's JSON-mode dump by alias with `round_trip=True`, validated in JSON
  mode (aliases and field names) at claim, so strict `datetime`/`UUID`, aliased and `Json[T]`
  fields survive the queue; an input that would not round-trip is refused at enqueue.
- Cyclic, over-deep and otherwise unstorable results, unencodable exception text and exceptions
  with a broken `__str__` all take the normal failure transitions (no retry for deterministic bad
  results, no controller crash).
- `InvalidInput` (also a `ValueError`) is raised for every invalid enqueue argument: priority
  outside the 32-bit range, NUL or lone surrogates in keys or inputs, oversized keys or names,
  a naive `run_at`. REST answers 422, MCP a tool error, and nothing is inserted. `Settings`
  rejects non-finite durations.
- `FRONTA_SERVER_ALLOWED_HOSTS` / `FRONTA_SERVER_ALLOWED_ORIGINS` extend the MCP endpoint's
  DNS-rebinding allowlist for a reverse proxy that keeps the public hostname.
- `Settings.dsn` is optional: only opening Fronta's own connections requires it, so
  `enqueue(..., conn=conn)` works without `FRONTA_DSN`; a worker context enqueues with its own
  worker's caps and deadline (`TaskDefinition.enqueue_with`).
- Graceful sandbox stops walk `/proc` in a thread, bounded by the kill timeout.
- The claim query computes the saturated types and keys once per claim (~4x faster behind a
  saturated backlog, unchanged on ordinary queues).
- Fronta's pools hand out autocommit connections (a single statement is one round trip; atomic
  operations use explicit transactions); a worker publishes its definitions in one transaction.
- Schema: `tasks_lease_idx` is dropped and `fronta.tasks` gets `fillfactor = 90`, so heartbeats
  are heap-only updates (measured 5000/5000 HOT, a third of the WAL); `tasks_key_idx` serves
  listing by key over history (0.3 ms instead of 24 ms over 600k rows). `fronta db init` upgrades
  an existing schema in place.
- Dashboard: one initialization and refresh timer, stale list/detail responses discarded, one
  request per submit, cancel polling scoped to the selected task; labelled controls, keyboard-
  operable rows, and a layout that fits a 375px viewport.

### Added

- `REFERENCE.md`: reverse proxy example, the stored input representation, and the procedure
  for rolling out an incompatible task contract (versioned names).

## [0.3.0] - 2026-08-29

### Added

- Public live lifecycle subscriptions (`subscribe_events()` and `TaskEvent`) plus SDK task lookup
  (`get_task()`) for singleton external workflow consumers.

### Fixed

- Enqueueing through an autocommit caller connection now commits the task row and its wake/event
  notifications atomically.

## [0.2.0] - 2026-08-29

### Added

- macOS support for the SDK, asyncio-only workers, server, and development test suite. Sandboxed
  process tasks remain Linux-only.

### Changed

- The dashboard is now a static packaged asset; the server extra no longer depends on Jinja.
- Expensive scale and browser tests run once per CI change instead of on every compatibility leg.

### Fixed

- REST and MCP now handle an explicit zero page limit consistently, and MCP authentication
  failures include the standard bearer challenge header.
- Cancelling a sandbox while bubblewrap is starting now kills every marked descendant, including
  processes created before bubblewrap arms its parent-death protection.

## [0.1.0] - 2026-08-29

First release.

- PostgreSQL 16+ task queue: fenced transitions with execution tokens, `SKIP LOCKED` claims,
  leases with heartbeats, reaper, retries with jittered exponential backoff, dedupe keys,
  priorities, scheduled `run_at`, cancellation, graceful shutdown, retention purge.
- Executors: asyncio handlers (`@fronta.task`) and bubblewrap-sandboxed processes
  (`fronta.process_task`) with per-definition limits.
- Concurrency limits per task type and per concurrency key, enforced exactly at claim time.
- `fronta db init`, `fronta worker module:attr`, and — with `fronta[server]` — `fronta server`:
  REST + MCP (streamable HTTP) + dashboard, mandatory bearer-token auth, body limits,
  JSON-Schema validation.
- Typed configuration from `FRONTA_*` environment variables.
- Python 3.12–3.14, Linux; `fronta[server]` extra keeps the SDK/worker install light.
