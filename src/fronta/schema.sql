-- Fronta schema. Idempotent: every statement is IF NOT EXISTS (or a no-op on rerun). Applied by
-- `fronta db init`. There is no migration from another version.

CREATE SCHEMA IF NOT EXISTS fronta;

-- Acquire existing tables together before DDL; release partial locks before retrying busy workers.
DO $fronta$
DECLARE existing text;
BEGIN
    SELECT string_agg(format('%I.%I', n.nspname, c.relname), ', ' ORDER BY c.oid) INTO existing
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'fronta' AND c.relname IN ('meta', 'limits', 'pauses', 'task_types', 'tasks', 'runs', 'run_events',
          'pending_cancels', 'subscriptions', 'events', 'stream')
      AND c.relkind = 'r';
    IF existing IS NULL THEN RETURN; END IF;
    LOOP
        BEGIN
            EXECUTE 'LOCK TABLE ' || existing || ' IN ACCESS EXCLUSIVE MODE NOWAIT';
            EXIT;
        EXCEPTION WHEN lock_not_available THEN NULL;
        END;
        PERFORM pg_sleep(0.01);
    END LOOP;
END;
$fronta$;

-- The schema of another release stays untouched. This comes after the locks: a read of `meta` before
-- them would hold a lock that defeats every concurrent init.
DO $fronta$
DECLARE installed integer := 0;
BEGIN
    IF to_regclass('fronta.tasks') IS NULL THEN RETURN; END IF;
    IF to_regclass('fronta.meta') IS NOT NULL THEN
        SELECT value::integer INTO installed FROM fronta.meta WHERE key = 'schema_version';
    END IF;
    IF installed IS DISTINCT FROM {version} THEN
        RAISE EXCEPTION 'the database has Fronta schema version %, this release needs version {version}; '
            '{advice}', coalesce(installed, 0) USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
END;
$fronta$;

CREATE TABLE IF NOT EXISTS fronta.meta (key text PRIMARY KEY, value text NOT NULL);

CREATE TABLE IF NOT EXISTS fronta.limits (
    name            text PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 255),
    rate            double precision CHECK (rate > 0),                       -- starts in `per_s` seconds
    per_s           double precision NOT NULL CHECK (per_s > 0),
    burst           integer CHECK (burst >= 1),                              -- set if `rate` is set
    running         integer CHECK (running >= 1),                            -- tasks at once
    running_per_key integer CHECK (running_per_key >= 1),                    -- tasks at once for each limit_key
    empty_at        timestamptz NOT NULL DEFAULT '-infinity',                -- the bucket of `rate` was empty then
    updated_at      timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 50);

CREATE TABLE IF NOT EXISTS fronta.pauses (
    kind       text NOT NULL CHECK (kind IN ('task', 'tag')),
    name       text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kind, name)
);

CREATE TABLE IF NOT EXISTS fronta.task_types (
    name          text PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 255),
    input_schema  jsonb NOT NULL,
    output_schema jsonb,                                                     -- NULL = any JSON value
    tags          text[] NOT NULL,
    limit_name    text,                                                      -- its row in `limits` can be missing
    retries       integer NOT NULL,                                          -- if an enqueue by name gives none
    paused        boolean NOT NULL,                                          -- derived from `pauses`
    fingerprint   text NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS task_types_limit_idx ON fronta.task_types (limit_name) WHERE limit_name IS NOT NULL;

CREATE TABLE IF NOT EXISTS fronta.tasks (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type                text NOT NULL CHECK (octet_length(type) BETWEEN 1 AND 255),
    state               text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    reason              text,                                                -- why the last attempt stopped
    priority            integer NOT NULL DEFAULT 0,
    key                 text CHECK (octet_length(key) BETWEEN 1 AND 1024),
    limit_key           text CHECK (octet_length(limit_key) BETWEEN 1 AND 1024),
    input               jsonb NOT NULL,
    result              jsonb,
    error               jsonb,
    progress            jsonb,
    metadata            jsonb,
    attempt             integer NOT NULL DEFAULT 0,                          -- starts so far
    max_attempts        integer NOT NULL CHECK (max_attempts >= 1),          -- 1 + retries; requeue: attempt + 1
    run_id              bigint,                                              -- the run that owns it, and
    workflow            text,                                                --   the workflow of this run
    gate                text NOT NULL DEFAULT '',                            -- the workflow whose decide_start permits a start; '': none
    parked              boolean NOT NULL DEFAULT false,                      -- waits for a slot of its limit_key
    token               uuid,                                                -- execution token, only while running
    lease_until         timestamptz,
    worker              text,
    cancel_requested_at timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    run_at              timestamptz NOT NULL DEFAULT now(),
    claimed_at          timestamptz,                                         -- only with a gate, because then
    started_at          timestamptz,                                         --   this one waits for decide_start
    finished_at         timestamptz
) WITH (fillfactor = 90);

-- Heartbeats rewrite `lease_until` every few seconds. It is deliberately not indexed and the table
-- keeps 10% free space per page, so those updates stay heap-only (no index entries, no dead index
-- tuples, a third of the WAL). The reaper finds the few running rows through tasks_state_idx.

CREATE UNIQUE INDEX IF NOT EXISTS tasks_active_key_uidx ON fronta.tasks (type, key)
    WHERE key IS NOT NULL AND state IN ('queued', 'running');
-- The claim order of each type. Types that cannot start (paused, limit reached) cost a claim nothing,
-- and the waiting tasks of a key without a free slot are parked: they leave this index. Each gate is a
-- queue of its own, so tasks whose workflow no worker has cost the others nothing.
CREATE INDEX IF NOT EXISTS tasks_type_queue_idx ON fronta.tasks (type, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked;
CREATE INDEX IF NOT EXISTS tasks_limit_key_idx ON fronta.tasks (type, limit_key, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND NOT parked AND limit_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_parked_idx ON fronta.tasks (type, limit_key, gate, priority DESC, run_at, id)
    WHERE state = 'queued' AND parked;
CREATE INDEX IF NOT EXISTS tasks_running_key_idx ON fronta.tasks (type, limit_key) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS tasks_run_idx ON fronta.tasks (run_id, state, id) WHERE run_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_finished_idx ON fronta.tasks (finished_at)
    WHERE state IN ('succeeded', 'failed', 'cancelled');
-- The last failures. A task that succeeds costs it nothing.
CREATE INDEX IF NOT EXISTS tasks_failed_idx ON fronta.tasks (finished_at, id) WHERE state = 'failed';
CREATE INDEX IF NOT EXISTS tasks_type_state_idx ON fronta.tasks (type, state, id);
-- Nearly all tasks succeed. A query that uses this index repeats its condition in its text.
CREATE INDEX IF NOT EXISTS tasks_state_idx ON fronta.tasks (state, id) WHERE state <> 'succeeded';
CREATE INDEX IF NOT EXISTS tasks_key_idx ON fronta.tasks (key, id) WHERE key IS NOT NULL;  -- list by key over history

-- The active task of a key, as {id, run_id}. An insert that met the key can come here after its task ended: then the
-- last one that ended, and an error if that one is deleted. VOLATILE: each query sees what is committed
-- now, also inside a statement that began earlier.
CREATE OR REPLACE FUNCTION fronta.key_owner(p_type text, p_key text) RETURNS bigint[]
LANGUAGE plpgsql VOLATILE AS $fronta$
DECLARE
    v_owner bigint[];
BEGIN
    SELECT ARRAY[id, run_id] INTO v_owner FROM fronta.tasks
    WHERE type = p_type AND key = p_key AND state IN ('queued', 'running');
    IF NOT FOUND THEN                        -- rare, and it reads the whole history of the key
        SELECT ARRAY[id, run_id] INTO STRICT v_owner FROM fronta.tasks
        WHERE type = p_type AND key = p_key ORDER BY finished_at DESC LIMIT 1;  -- NULL: active, first
    END IF;
    RETURN v_owner;
END
$fronta$;

CREATE TABLE IF NOT EXISTS fronta.runs (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow     text NOT NULL CHECK (octet_length(workflow) BETWEEN 1 AND 255),
    key          text NOT NULL CHECK (octet_length(key) BETWEEN 1 AND 1024),  -- `Run.id`
    state        jsonb NOT NULL DEFAULT '{}',
    cancelled_at timestamptz,                                                -- closed: no tasks, no events
    failures     integer NOT NULL DEFAULT 0,                                 -- deliveries in a row that failed,
    error        jsonb,                                                      --   the last error, and
    not_before   timestamptz,                                                --   the time of the next try
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),             -- the transaction can be old
    updated_at   timestamptz NOT NULL DEFAULT clock_timestamp(),             -- last opened or delivered
    UNIQUE (workflow, key)
);
CREATE INDEX IF NOT EXISTS runs_workflow_idx ON fronta.runs (workflow, id);  -- lists
CREATE INDEX IF NOT EXISTS runs_cancelled_idx ON fronta.runs (cancelled_at) WHERE cancelled_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS runs_failing_idx ON fronta.runs (workflow, updated_at) WHERE failures > 0;

-- A finished task of a run, until `on_events` has seen it; a retry deletes the row, so a task has one at
-- most. A completion only adds rows here and never locks the run: workflow code cannot hold it up.
CREATE TABLE IF NOT EXISTS fronta.run_events (
    workflow text NOT NULL,
    run_id   bigint NOT NULL,
    seq      bigint GENERATED ALWAYS AS IDENTITY,
    task_id  bigint NOT NULL,
    PRIMARY KEY (workflow, run_id, seq)
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0);
CREATE INDEX IF NOT EXISTS run_events_task_idx ON fronta.run_events (task_id);  -- the purge of tasks

-- The cancels that an open transaction has recorded (`run.cancel_task`, `run.cancel`). Its commit applies and
-- deletes them, see apply_cancels(), so no other transaction sees one. No foreign key: its lock on the task would
-- make the workers wait for the application.
CREATE TABLE IF NOT EXISTS fronta.pending_cancels (
    xid     xid8 NOT NULL DEFAULT pg_current_xact_id(),
    task_id bigint NOT NULL,
    PRIMARY KEY (xid, task_id)
);

-- The live text of `ctx.stream`. It is only for watching, so it does not go into the WAL, the backups and the replicas:
-- after a crash of the server the table is empty. `run` is the time when the task started, in microseconds: after a
-- shutdown, the next attempt has the same number. `start` is the place in all text of the run, in bytes.
CREATE UNLOGGED TABLE IF NOT EXISTS fronta.stream (
    task_id bigint NOT NULL,
    run     bigint NOT NULL,
    start   bigint NOT NULL,
    text    text NOT NULL,
    PRIMARY KEY (task_id, run, start)
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0, toast.autovacuum_vacuum_scale_factor = 0.01,
    toast.autovacuum_vacuum_threshold = 1000, toast.autovacuum_vacuum_cost_delay = 0);

CREATE TABLE IF NOT EXISTS fronta.subscriptions (
    name text PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 255),
    states text[] NOT NULL DEFAULT '{succeeded,failed,cancelled}'
        CHECK (states <@ ARRAY['queued','running','succeeded','failed','cancelled']::text[]),
    types text[],
    backfill jsonb,
    generation uuid NOT NULL DEFAULT gen_random_uuid(),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS fronta.events (
    seq bigint GENERATED ALWAYS AS IDENTITY,
    subscription text NOT NULL,
    task_id bigint NOT NULL,
    type text NOT NULL,
    state text NOT NULL,
    attempt integer NOT NULL,
    reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()                -- the transaction can be old
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0);
CREATE UNIQUE INDEX IF NOT EXISTS events_subscription_seq_uidx
    ON fronta.events (subscription, seq);
-- Expiry checks must not scan a large backlog that is still within retention.
CREATE INDEX IF NOT EXISTS events_created_at_idx ON fronta.events (created_at);

-- Publishers and deliveries lock the registration before they write or lock events, so no event comes after its
-- deletion. One statement: a claim can wait for this row, and a pause for that claim (see limits.sql).
CREATE OR REPLACE FUNCTION fronta.unregister(p_name text) RETURNS void LANGUAGE sql VOLATILE AS $fronta$
    DELETE FROM fronta.subscriptions WHERE name = p_name;
    DELETE FROM fronta.events WHERE subscription = p_name;
$fronta$;
