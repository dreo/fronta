-- Fronta schema for SQLite, with the tables and columns of schema.sql. The application can use the same
-- file, so each name has the prefix `fronta_`. Times are seconds since 1970 (UTC), JSON and lists are text.
-- Idempotent: every statement is IF NOT EXISTS. There is no migration from another version.

CREATE TABLE IF NOT EXISTS fronta_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;

CREATE TABLE IF NOT EXISTS fronta_limits (
    name            TEXT PRIMARY KEY NOT NULL,
    rate            REAL CHECK (rate > 0),                      -- starts in `per_s` seconds
    per_s           REAL NOT NULL CHECK (per_s > 0),
    burst           INTEGER CHECK (burst >= 1),                 -- set if `rate` is set
    running         INTEGER CHECK (running >= 1),               -- tasks at once
    running_per_key INTEGER CHECK (running_per_key >= 1),       -- tasks at once for each limit_key
    empty_at        REAL NOT NULL DEFAULT (-9e999),             -- the bucket of `rate` was empty then
    updated_at      REAL NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS fronta_pauses (
    kind       TEXT NOT NULL CHECK (kind IN ('task', 'tag')),
    name       TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (kind, name)
) STRICT;

CREATE TABLE IF NOT EXISTS fronta_task_types (
    name          TEXT PRIMARY KEY NOT NULL,
    input_schema  TEXT NOT NULL,
    output_schema TEXT,                                         -- NULL = any JSON value
    tags          TEXT NOT NULL,
    limit_name    TEXT,                                         -- its row in `fronta_limits` can be missing
    retries       INTEGER NOT NULL,                             -- if an enqueue by name gives none
    paused        INTEGER NOT NULL,                             -- derived from `fronta_pauses`
    fingerprint   TEXT NOT NULL,
    updated_at    REAL NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS fronta_task_types_limit_idx ON fronta_task_types (limit_name) WHERE limit_name IS NOT NULL;

CREATE TABLE IF NOT EXISTS fronta_tasks (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    type                TEXT NOT NULL,
    state               TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    reason              TEXT,                                   -- why the last attempt stopped
    priority            INTEGER NOT NULL DEFAULT 0,
    key                 TEXT,
    limit_key           TEXT,
    input               TEXT NOT NULL,
    result              TEXT,
    error               TEXT,
    progress            TEXT,
    metadata            TEXT,
    attempt             INTEGER NOT NULL DEFAULT 0,             -- starts so far
    max_attempts        INTEGER NOT NULL CHECK (max_attempts >= 1),
    run_id              INTEGER,                                -- the run that owns it, and
    workflow            TEXT,                                   --   the workflow of this run
    gate                TEXT NOT NULL DEFAULT '',               -- the workflow whose decide_start permits a start; '': none
    parked              INTEGER NOT NULL DEFAULT 0,             -- waits for a slot of its limit_key
    token               TEXT,                                   -- execution token, only while running
    lease_until         REAL,
    worker              TEXT,
    cancel_requested_at REAL,
    created_at          REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400),
    run_at              REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400),
    claimed_at          REAL,                                   -- only with a gate, because then
    started_at          REAL,                                   --   this one waits for decide_start
    finished_at         REAL
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS fronta_tasks_active_key_uidx ON fronta_tasks (type, key)
    WHERE key IS NOT NULL AND state IN ('queued', 'running');
-- The claim order of each type and gate. Parked tasks leave this index.
CREATE INDEX IF NOT EXISTS fronta_tasks_type_queue_idx ON fronta_tasks (type, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked;
CREATE INDEX IF NOT EXISTS fronta_tasks_limit_key_idx ON fronta_tasks (type, limit_key, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked AND limit_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_tasks_parked_idx ON fronta_tasks (type, limit_key, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND parked;
CREATE INDEX IF NOT EXISTS fronta_tasks_running_key_idx ON fronta_tasks (type, limit_key) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS fronta_tasks_run_idx ON fronta_tasks (run_id, state, id) WHERE run_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_tasks_cancel_idx ON fronta_tasks (id)
    WHERE state = 'running' AND cancel_requested_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_tasks_finished_idx ON fronta_tasks (finished_at)
    WHERE state IN ('succeeded', 'failed', 'cancelled');
CREATE INDEX IF NOT EXISTS fronta_tasks_failed_idx ON fronta_tasks (finished_at) WHERE state = 'failed';
-- SQLite adds the id to each index, so these two also give the order of the lists.
CREATE INDEX IF NOT EXISTS fronta_tasks_state_idx ON fronta_tasks (state);
CREATE INDEX IF NOT EXISTS fronta_tasks_type_state_idx ON fronta_tasks (type, state);
CREATE INDEX IF NOT EXISTS fronta_tasks_key_idx ON fronta_tasks (key) WHERE key IS NOT NULL;

CREATE TABLE IF NOT EXISTS fronta_runs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow     TEXT NOT NULL,
    key          TEXT NOT NULL,                                 -- `Run.id`
    state        TEXT NOT NULL DEFAULT '{}',
    cancelled_at REAL,                                          -- closed: no tasks, no events
    failures     INTEGER NOT NULL DEFAULT 0,                    -- deliveries in a row that failed,
    error        TEXT,                                          --   the last error, and
    not_before   REAL,                                          --   the time of the next try
    created_at   REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400),
    updated_at   REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400), -- last opened or delivered
    UNIQUE (workflow, key)
) STRICT;
CREATE INDEX IF NOT EXISTS fronta_runs_workflow_idx ON fronta_runs (workflow, id);
CREATE INDEX IF NOT EXISTS fronta_runs_cancelled_idx ON fronta_runs (cancelled_at) WHERE cancelled_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_runs_failing_idx ON fronta_runs (workflow, updated_at) WHERE failures > 0;

-- A finished task of a run, until `on_events` has seen it; a retry deletes the row, so a task has one at most.
CREATE TABLE IF NOT EXISTS fronta_run_events (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow TEXT NOT NULL,
    run_id   INTEGER NOT NULL,
    task_id  INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS fronta_run_events_idx ON fronta_run_events (workflow, run_id, seq);
CREATE INDEX IF NOT EXISTS fronta_run_events_task_idx ON fronta_run_events (task_id);  -- the purge of tasks
-- A closed run gets none.
CREATE TRIGGER IF NOT EXISTS fronta_tasks_finished AFTER UPDATE OF state ON fronta_tasks
    WHEN NEW.run_id IS NOT NULL AND OLD.state IN ('queued', 'running') AND NEW.state NOT IN ('queued', 'running')
        AND NOT EXISTS (SELECT 1 FROM fronta_runs r WHERE r.id = NEW.run_id AND r.cancelled_at IS NOT NULL)
BEGIN
    INSERT INTO fronta_run_events (workflow, run_id, task_id) VALUES (NEW.workflow, NEW.run_id, NEW.id);
END;

-- The cancels that the open transaction has recorded; its commit applies and deletes them (see `apply_cancels`).
CREATE TABLE IF NOT EXISTS fronta_pending_cancels (task_id INTEGER PRIMARY KEY) STRICT;

-- The live text of `ctx.stream`. `run` is the time when the task started, in microseconds, and `start` is
-- the place in all text of the run, in bytes.
CREATE TABLE IF NOT EXISTS fronta_stream (
    task_id INTEGER NOT NULL,
    run     INTEGER NOT NULL,
    start   INTEGER NOT NULL,
    text    TEXT NOT NULL,
    PRIMARY KEY (task_id, run, start)
) STRICT;

CREATE TABLE IF NOT EXISTS fronta_subscriptions (
    name          TEXT PRIMARY KEY NOT NULL,
    states        TEXT NOT NULL,
    types         TEXT,                                         -- NULL = every type
    backfill      TEXT,                                         -- what is left of it
    generation    TEXT NOT NULL,                                -- not the same after an unsubscribe
    closing_until REAL,                                         -- an unsubscribe waits: no new deliveries
    created_at    REAL NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS fronta_events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    subscription TEXT NOT NULL,
    task_id      INTEGER NOT NULL,
    type         TEXT NOT NULL,
    state        TEXT NOT NULL,
    attempt      INTEGER NOT NULL,
    reason       TEXT,
    batch        TEXT,                                          -- the batch of a consumer that has it
    held_until   REAL,                                          -- then it comes again, if nobody renews this
    created_at   REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400)
) STRICT;

CREATE INDEX IF NOT EXISTS fronta_events_subscription_idx ON fronta_events (subscription, seq);
CREATE INDEX IF NOT EXISTS fronta_events_batch_idx ON fronta_events (batch) WHERE batch IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_events_created_idx ON fronta_events (created_at);

-- Triggers see each writer, also an application that enqueues with its own connection. The row of a
-- running task keeps the reason of the attempt before; it does not explain the start.
CREATE TRIGGER IF NOT EXISTS fronta_tasks_added AFTER INSERT ON fronta_tasks
BEGIN
    INSERT INTO fronta_events (subscription, task_id, type, state, attempt, reason)
    SELECT name, NEW.id, NEW.type, NEW.state, NEW.attempt, NEW.reason FROM fronta_subscriptions
    WHERE EXISTS (SELECT 1 FROM json_each(states) WHERE value = NEW.state)
        AND (types IS NULL OR EXISTS (SELECT 1 FROM json_each(types) WHERE value = NEW.type));
END;
-- Feeds hear of a start, not of a claim that waits for `decide_start`: it has no `started_at`.
CREATE TRIGGER IF NOT EXISTS fronta_tasks_changed AFTER UPDATE OF state, started_at ON fronta_tasks
    WHEN CASE NEW.state
        WHEN 'running' THEN NEW.started_at IS NOT NULL AND (OLD.state <> 'running' OR OLD.started_at IS NULL)
        WHEN 'queued' THEN OLD.state <> 'queued' AND (OLD.state <> 'running' OR OLD.started_at IS NOT NULL)
        ELSE OLD.state <> NEW.state END
BEGIN
    INSERT INTO fronta_events (subscription, task_id, type, state, attempt, reason)
    SELECT name, NEW.id, NEW.type, NEW.state, NEW.attempt, CASE WHEN NEW.state <> 'running' THEN NEW.reason END
    FROM fronta_subscriptions
    WHERE EXISTS (SELECT 1 FROM json_each(states) WHERE value = NEW.state)
        AND (types IS NULL OR EXISTS (SELECT 1 FROM json_each(types) WHERE value = NEW.type));
END;
