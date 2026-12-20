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
    executor      TEXT NOT NULL CHECK (executor IN ('asyncio', 'process')),
    input_schema  TEXT NOT NULL,
    output_schema TEXT,                                         -- NULL = any JSON value
    tags          TEXT NOT NULL,
    limit_name    TEXT,                                         -- its row in `fronta_limits` can be missing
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
    parked              INTEGER NOT NULL DEFAULT 0,             -- waits for a slot of its limit_key
    token               TEXT,                                   -- execution token, only while running
    lease_until         REAL,
    worker              TEXT,
    cancel_requested_at REAL,
    created_at          REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400),
    run_at              REAL NOT NULL DEFAULT ((julianday('now') - 2440587.5) * 86400),
    started_at          REAL,
    finished_at         REAL
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS fronta_tasks_active_key_uidx ON fronta_tasks (type, key)
    WHERE key IS NOT NULL AND state IN ('queued', 'running');
-- The claim order of each type. Parked tasks leave this index.
CREATE INDEX IF NOT EXISTS fronta_tasks_type_queue_idx ON fronta_tasks (type, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked;
CREATE INDEX IF NOT EXISTS fronta_tasks_limit_key_idx ON fronta_tasks (type, limit_key, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked AND limit_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_tasks_parked_idx ON fronta_tasks (type, limit_key, priority DESC, run_at, id)
    WHERE state = 'queued' AND parked;
CREATE INDEX IF NOT EXISTS fronta_tasks_running_key_idx ON fronta_tasks (type, limit_key) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS fronta_tasks_cancel_idx ON fronta_tasks (id)
    WHERE state = 'running' AND cancel_requested_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS fronta_tasks_finished_idx ON fronta_tasks (finished_at)
    WHERE state IN ('succeeded', 'failed', 'cancelled');
CREATE INDEX IF NOT EXISTS fronta_tasks_failed_idx ON fronta_tasks (finished_at) WHERE state = 'failed';
-- SQLite adds the id to each index, so these two also give the order of the lists.
CREATE INDEX IF NOT EXISTS fronta_tasks_state_idx ON fronta_tasks (state);
CREATE INDEX IF NOT EXISTS fronta_tasks_type_state_idx ON fronta_tasks (type, state);
CREATE INDEX IF NOT EXISTS fronta_tasks_key_idx ON fronta_tasks (key) WHERE key IS NOT NULL;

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
CREATE TRIGGER IF NOT EXISTS fronta_tasks_changed AFTER UPDATE OF state ON fronta_tasks WHEN OLD.state <> NEW.state
BEGIN
    INSERT INTO fronta_events (subscription, task_id, type, state, attempt, reason)
    SELECT name, NEW.id, NEW.type, NEW.state, NEW.attempt, CASE WHEN NEW.state <> 'running' THEN NEW.reason END
    FROM fronta_subscriptions
    WHERE EXISTS (SELECT 1 FROM json_each(states) WHERE value = NEW.state)
        AND (types IS NULL OR EXISTS (SELECT 1 FROM json_each(types) WHERE value = NEW.type));
END;
