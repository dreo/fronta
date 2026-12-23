# Changelog

All notable changes to Fronta are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). Pre-1.0, minor versions may change the schema and the
contracts. Backward compatibility with older Fronta releases or schemas is not supported;
follow each release's database initialization instructions.

## [0.7.0] - 2026-12-23

**This version needs a new, empty database. There is no upgrade path**, and the old API is gone: an application must
change its calls ([tables below](#removed-or-renamed)). Let the old workers empty the queue, stop all old programs,
take a new database or drop the schema `fronta` with all its tasks, run `fronta db init`, and start the new programs.

### Added

- **Workflows.** A class of yours decides what comes after each task. `client.run(workflow, id)` opens a run with a
  small state; `on_events` gets its finished tasks and can add tasks, retry or cancel. State, tasks and your own SQL
  commit together. `decide_start` can delay or stop each start. [Rules](REFERENCE.md#workflow-runs).
- **SQLite.** `sqlite:///app.db` for small applications on one machine, also with several worker processes;
  `sqlite://` for tests. `Worker.run(until_idle=True)` ends when the work is done. [Rules](REFERENCE.md#sqlite),
  [tests](REFERENCE.md#test-your-application).
- **Limits in the database.** A task type names a limit; `client.set_limit` or `fronta limit set` gives its numbers,
  also while tasks wait: starts per second (new), tasks at once, and tasks at once for each `limit_key`. Several
  types can share one. Many waiting tasks of one key do not slow down the others. [Rules](REFERENCE.md#limits).
- **Schedules.** `client.set_schedule("clean", "0 3 * * *", clean, Clean(days=30), timezone="Europe/Prague")` starts a
  task at the times of a cron expression, one at a time. A deployment repeats the call; a changed time counts at
  once. `jitter=` spreads the starts, `remove_schedule` ends it. No other process is necessary. [Rules](REFERENCE.md#schedules).
- **Pauses by tag.** `client.pause(tag="external")` or `fronta pause --tag external` stops all types with this tag.
- **One transaction without a connection of your own:** `client.transaction()`. `batch.enqueue()` and `batch.run()`
  do the same in a feed. `enqueue_many()` adds many tasks in one commit.
- **Programs in every task.** `ctx.execute(["claude", "-p"], sandbox=..., folder=..., on_stdout=...)` runs a script, a
  tool or an agent from an ordinary task. `folder` keeps its files, `sandbox=None` starts an ordinary process (also on
  macOS), and no process outlives the call. It replaces `process_task`. [Rules](REFERENCE.md#programs).
- **The sandbox is gVisor**, with a kernel of its own for each program, in place of `bubblewrap`, which shares the
  kernel of the host. It opens single hosts: `Sandbox(network=["api.example.com:443"])`, and its limits for memory,
  CPU time and processes count for the whole program. [Rules](REFERENCE.md#sandbox).
- **Live output.** `await ctx.stream(text)` in a task, `async for chunk in client.stream(task_id)` in any other
  process. For watching, also a lot of text, not for keeping. [Rules](REFERENCE.md#live-output).
- **You can see why.** `reason` says how the last attempt ended, `waiting` why a task does not start. The dashboard
  first says if the system is healthy, and if not, what blocks; it also shows runs, limits and pauses. REST and
  MCP have the same, and the terminal has `fronta stats`, `task`, `run`, `limit`, `pause` and `resume`.
- `list_tasks`, `cancel`, `limits`, `list_runs` and `cancel_run` in Python.
- The extras `fronta[mcp]` and `fronta[dashboard]`. [What each one is for](REFERENCE.md#server).
- An [example](examples/agents) with Claude Code as a chat agent in Docker Compose, and [rules for
  agents](REFERENCE.md#agents).

### Changed

- **A task starts once, if neither the call nor the definition says something else.** `retries=` replaces
  `max_attempts` (it was 3): `@task(retries=2)` for all calls, or `enqueue(..., retries=2)` for one. A lost worker now
  also uses a start. A shutdown still uses none: the task goes back to the queue at once, also without retries, so a
  task that each deploy stops starts again at each deploy without end. `requeue` permits exactly one more.
- **The tasks of a dead worker come back after at most 20 s**, not 50: the lease is 15 s (`FRONTA_LEASE_S`), and
  workers look every 3 s. A handler that blocks the event loop for more than 15 s now ends its worker.
- A worker starts scheduled tasks, retries and the tasks of a rate exactly on time, in place of one look per second.
- `client.bind(conn)` does not slow down your commits any more: the wake-up comes from a connection of the client,
  which must be open.
- A worker that is stopped while its database is gone ends soon after the grace period, with status 72, and names
  the tasks whose end it could not store. Before, it waited for ever. This needs psycopg 3.3.9, now the minimum.
- `fronta[server]` has no `/mcp`; install `fronta[mcp]`. The server has no pages about its API any more (they loaded
  scripts of other hosts); `/api/v1/openapi.json` describes it. A token with spaces is refused at the start.
- REST and MCP refuse fields and parameters that they do not know, and numbers like `1_0` or `true`. `run_at` must be
  ISO 8601 text.
- Workers, the server and feeds refuse a database of any other release.
- `import fronta` is faster. The formats `iri` and `iri-reference` need the package `rfc3987-syntax`.
- The program `prlimit` is not necessary any more. `application_name` of the connections has
  [new values](REFERENCE.md#postgresql-configuration).

### Removed or renamed

| Before | Now |
|---|---|
| `configure(settings)`, `open_pool()`, `close_pool()` | `Client(dsn, settings=...)`, `async with client:` |
| `await task.enqueue(input)` | `await client.enqueue(task, input)` |
| `await task.enqueue(input, conn=conn)` | `await client.bind(conn).enqueue(task, input)` |
| `await task.enqueue(input, conn=batch.conn)` | `await batch.enqueue(task, input)` |
| `await ctx.enqueue(task, input)` | `await ctx.client.enqueue(task, input)` |
| `get_task`, `requeue`, `stats`, `subscribe`, `unsubscribe` | methods of the client; `stats()` returns an object |
| `pause(name)`, `resume(name)` | `client.pause(task=name)`, `client.resume(task=name)` |
| `Worker(tasks, settings=...)`, `create_app(settings)` | `Worker(client, tasks)`, `create_app(client)` |
| `@task(max_attempts=3)`, the default | `@task(retries=2)` or `client.enqueue(..., retries=2)`; the default is 0 |
| `@task(attempt_timeout=...)`, `Policy` | `@task(timeout_s=...)`, or `FRONTA_ATTEMPT_TIMEOUT_S` of the worker for all |
| `@task(backoff=...)`, `Backoff` | `FRONTA_BACKOFF_S` of the worker |
| `@task(max_concurrency=4, max_concurrency_per_key=2)` | `@task(limit="name")` and `set_limit("name", running=4, running_per_key=2)` |
| `concurrency_key=` | `limit_key=` |
| `failures`; the errors `AttemptTimeout` and `LeaseExpired` | `attempt`; the reasons `timeout` and `worker_lost` |
| `policy` of a task type in REST and MCP | `tags`, `limit_name` and `retries` |
| `POST /api/v1/task-types/{type}/pause`, `/resume` | `POST /api/v1/pause`, `/resume` with `{task}` or `{tag}` |
| `process_task(name, argv, input=, sandbox=)` | `@task(name, input=)` and in it `await ctx.execute(argv, sandbox=, stdin=job.model_dump_json())` |
| `Sandbox(memory_bytes=, cpu_time_s=, max_pids=, tmpfs_bytes=, ro_binds=)` | `Sandbox(memory=, cpu_seconds=, max_processes=, disk=, files=)` |
| `Sandbox(max_output_bytes=, env=)` | `ctx.execute(..., max_output=, env=)` |
| `FRONTA_BWRAP_PATH`, `ProcessTaskDefinition` | `FRONTA_RUNSC_PATH`, `TaskDefinition` |
| `FRONTA_POLL_INTERVAL_S`, `fronta db init --prune` | not necessary |
| `Executor`, `InputValidationError`, `ResultSerializationError`, `TaskTypeRow` in `fronta` | not necessary: no public call gives, takes or raises them |

### Fixed

- **Sandbox:** a program without a network could reach the hypervisor and services of the host through `AF_VSOCK`, read
  keys of the worker from the kernel keyring and its `PATH`, and fill half of the memory of the host. Each user of the
  host could read `Sandbox.env` in the process list.
- **Tasks that lost an attempt, or ran twice, without their own fault:** after a database outage longer than the
  lease, after a slow claim, beside a row that another transaction had locked, beside a result that PostgreSQL
  refused, or after a handler had blocked the event loop. Now each of these costs at most the task itself, and a
  handler stops before its lease ends, not after.
- **Connections:** one that fell silent could hang a worker or a client for ever. After an outage, the next try could
  take minutes; against a server that closed each connection at once, the tries used up all local ports.
- `batch.ack()` deleted only the events that were still in `batch.events`. Events that your code took out of the list
  came again.
- An enqueue on your own connection with another row factory stored the task and then raised, so a repetition stored
  it twice.
- The server answered 500 while the database was slow or gone; now it is 503 with `Retry-After`. After a restart of the
  database, the pool replaces all closed connections at once.
- Another page could show the dashboard in a frame. Errors in the settings, a wrong address of the database and
  `repr(Settings())` could print the password of the database.
- A `run_at` outside of the years 1 to 9999 broke each list that contained the task.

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
