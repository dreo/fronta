"""The PostgreSQL store: all SQL, the connections, LISTEN/NOTIFY and the feed backfill.

Pools hand out autocommit connections: a single statement is one round trip and one commit, and an
operation with several statements opens a block (a savepoint inside the transaction of a caller).
Every worker write is fenced by `id` and `token` alone: only a running task has a token.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import select
import time
from dataclasses import asdict
from datetime import timedelta
from importlib import resources
from itertools import batched
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, TypedDict
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import dict_row, tuple_row
from psycopg_pool import AsyncConnectionPool

from fronta import codec
from fronta.cleanup import finish_cleanup
from fronta.errors import (
    ConfigurationError,
    InvalidInput,
    NotRequeueable,
    ResultSerializationError,
    TaskNotFound,
)
from fronta.hints import CHANNEL, FEED_CHANNEL, Hints, parse
from fronta.model import (
    KIB,
    MIB,
    Applied,
    Claim,
    Completion,
    Executor,
    Hint,
    LimitRow,
    PauseRow,
    Published,
    Reason,
    State,
    TaskEvent,
    TaskRow,
    TaskSummary,
    TaskTypeRow,
    Waiting,
)
from fronta.pace import Pace
from fronta.postgres_runs import PostgresRuns
from fronta.silence import GIVE_UP_LIMIT_S, Connection
from fronta.store import key_in_use

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Sequence
    from uuid import UUID

    from fronta.config import Settings
    from fronta.model import NewLimit, NewTask, TaskFilter, TaskTypeSpec

log = logging.getLogger(__name__)

type Conn = psycopg.AsyncConnection[Any]
"""Any connection. SQL that runs on a caller's connection must set its own row factory; Fronta's
own connections return tuples."""

SCHEMA_VERSION = 4
"""Raise it with every change of the tables or functions. Clients require exactly it."""

_OTHER_SCHEMA = (
    "install the Fronta release that matches the database, or stop all clients, drop the schema"
    " `fronta` with all its tasks and run `fronta db init`"
)
"""There is no migration."""

_CLAIM_DEADLINE_S = 1.0
"""Then a claim returns what it has and asks for another look."""
_ANSWER_BYTES = 64 * KIB
"""Nothing starts while a pause, a limit or a deployment waits for the lock of the claims, and each
holder keeps it until the server has sent the answer. If the answer does not fit into the buffers of
the connection (200 KB in a Unix socket) and nobody reads it, because the process is stopped or a
handler blocks the event loop, that has no end. So what can be larger is read in a statement of its
own, without the lock."""
_START_IDS = 1_000
"""Tasks in one answer of `mark_started`."""
_HELD_PAUSE_S = 0.01
"""The first pause before held rows come again; each next one is twice as long, up to 1 s."""
_INSERT_ROWS = 1_000
_INSERT_BYTES = 4 * MIB
"""Of the inputs in one statement, as JSON in UTF-8; a larger input has its own."""

_LISTEN_CHECK_S = 10.0
"""A connection that fell silent hears nothing more, so the listener asks for an answer."""
_BACKFILL_CHUNK = 5_000
_BACKFILL_POLL_S = 0.25
_BACKFILL_WARN_S = 5.0


class Backfill(TypedDict):
    since: str | None
    pending: dict[str, int]


_TASK_COLUMNS = (
    "id", "type", "state", "reason", "priority", "key", "limit_key", "input", "result",
    "error", "progress", "attempt", "max_attempts", "lease_until", "worker",
    "cancel_requested_at", "created_at", "run_at", "started_at", "finished_at", "metadata",
    "run_id", "workflow",
)  # fmt: skip

_SUMMARY_COLUMNS = (
    "id", "type", "state", "reason", "priority", "key", "limit_key", "attempt",
    "max_attempts", "worker", "cancel_requested_at", "created_at", "run_at", "started_at",
    "finished_at",
)  # fmt: skip

_TASK_TYPE_COLUMNS = (
    "name", "executor", "input_schema", "output_schema", "tags", "limit_name", "paused",
    "fingerprint", "updated_at",
)  # fmt: skip


def _columns(names: tuple[str, ...], prefix: str = "") -> sql.Composed:
    return sql.SQL(", ").join(sql.SQL(prefix) + sql.Identifier(n) for n in names)


# Seconds: doubled with each attempt, at most one hour, with jitter in [d/2, d].
_BACKOFF = (
    "least(3600, %(backoff_s)s::float8 * power(2, least(t.attempt - 1, 64)))"
    " * (0.5 + 0.5 * random())"
)

# The row of a running task keeps the reason of the attempt before; it does not explain the start.
_PUBLISHED = """
INSERT INTO fronta.events (subscription, task_id, type, state, attempt, reason)
SELECT s.name, a.id, a.type, a.state, a.attempt, CASE WHEN a.state <> 'running' THEN a.reason END
FROM applied a CROSS JOIN LATERAL (
    SELECT s.name FROM fronta.subscriptions s
    WHERE a.state = ANY(s.states) AND (s.types IS NULL OR a.type = ANY(s.types))
    FOR KEY SHARE OF s
) s
"""

# The same for the run of a finished task.
_TOLD = """
INSERT INTO fronta.run_events (workflow, run_id, task_id)
SELECT a.workflow, a.run_id, a.id FROM applied a
WHERE a.run_id IS NOT NULL AND a.state IN ('succeeded', 'failed', 'cancelled') ORDER BY a.id
"""


def _with_events(query: sql.SQL | sql.Composed, columns: str, *, where: str = "") -> sql.Composed:
    return sql.SQL(
        "WITH applied AS ({query}), published AS ({published}{where}) SELECT {columns} FROM applied"
    ).format(
        query=query,
        published=sql.SQL(_PUBLISHED),
        where=sql.SQL(where),
        columns=sql.SQL(columns),
    )


_INSERT = sql.SQL("""
INSERT INTO fronta.tasks (type, state, priority, key, limit_key, input, max_attempts, run_at,
    metadata, run_id, workflow, gate)
VALUES (%(type)s, 'queued', %(priority)s, %(key)s, %(limit_key)s, %(input)s::jsonb,
    %(max_attempts)s, coalesce(%(run_at)s, now()), %(metadata)s::jsonb, %(run_id)s, %(workflow)s,
    coalesce(%(gate)s, ''))
ON CONFLICT (type, key) WHERE key IS NOT NULL AND state IN ('queued', 'running') DO NOTHING
RETURNING id, type, state, attempt, reason
""")
_ENQUEUE = _with_events(_INSERT, "id")

_FIND_ACTIVE_BY_KEY = sql.SQL("""
SELECT id, run_id FROM fronta.tasks
WHERE type = %(type)s AND key = %(key)s AND state IN ('queued', 'running')
""")

# Tasks that differ only in input, key and limit key. The ids follow the list, so the tasks also
# start in its order; the inserts follow the keys, as in every other call. A task that is missing in
# `applied` has a taken key. `fronta.key_owner` runs after the insert and also sees what others have
# committed since the statement began. Insert and search stay one statement: both or nothing.
_ENQUEUE_MANY = sql.SQL("""
WITH new AS MATERIALIZED (
    SELECT n, coalesce(id, nextval('fronta.tasks_id_seq')) AS id, key, limit_key, input
    FROM ROWS FROM (
        jsonb_array_elements(%(inputs)s::jsonb),
        unnest(%(keys)s::text[], %(limit_keys)s::text[], %(ids)s::bigint[])
    ) WITH ORDINALITY AS i(input, key, limit_key, id, n)
), applied AS (
    INSERT INTO fronta.tasks (id, type, state, priority, key, limit_key, input, max_attempts,
        run_at, metadata, run_id, workflow, gate)
    OVERRIDING SYSTEM VALUE
    SELECT id, %(type)s, 'queued', %(priority)s, key, limit_key, input, %(max_attempts)s,
        coalesce(%(run_at)s, now()), %(metadata)s::jsonb, %(run_id)s, %(workflow)s,
        coalesce(%(gate)s, '')
    FROM new ORDER BY key COLLATE "C", n
    ON CONFLICT (type, key) WHERE key IS NOT NULL AND state IN ('queued', 'running') DO NOTHING
    RETURNING id, type, state, attempt, reason
), published AS ({published})
SELECT a.id, CASE WHEN a.id IS NULL THEN fronta.key_owner(%(type)s, new.key) END
FROM new LEFT JOIN applied a ON a.id = new.id ORDER BY new.n
""").format(published=sql.SQL(_PUBLISHED))
_NEW_IDS = "SELECT nextval('fronta.tasks_id_seq') FROM generate_series(1, %s)"

# Whole rows, or only their ids if they are too large together.
_CLAIM = sql.SQL("""
SELECT t.id, whole.* FROM (
    SELECT c.*, sum(CASE WHEN pg_column_size(c) > {most} THEN {most} + 1
        ELSE octet_length(record_send(c)) END) OVER () <= {most} AS small
    FROM fronta.claim(%(types)s::text[], %(workflows)s::text[], %(worker)s::text,
        %(lease_s)s::float8, %(deadline_s)s::float8, %(count)s::integer, %(token)s::uuid) c
) t LEFT JOIN LATERAL (SELECT {cols}) whole ON t.small
""").format(cols=_columns(_TASK_COLUMNS[1:], "t."), most=_ANSWER_BYTES)
_CLAIMED = sql.SQL("""
SELECT {cols} FROM fronta.tasks WHERE id = ANY(%(ids)s) AND token = %(token)s
ORDER BY array_position(%(ids)s, id)
""").format(cols=_columns(_TASK_COLUMNS))


async def _until_free[T](
    step: Callable[[set[int] | None], Awaitable[tuple[list[T], set[int]]]],
) -> list[T]:
    """Do `step` until no row is held. A worker that waits for no row cannot be part of a deadlock.

    `step` does what it gets and names the rows that another transaction holds: after its commit,
    they come again.
    """
    done, held = await step(None)
    pause = _HELD_PAUSE_S
    while held:
        await asyncio.sleep(pause)
        pause = min(2 * pause, 1)
        more, held = await step(held)
        done += more
    return done


async def _held(
    conn: Conn, check: sql.SQL, sent: list[tuple[int, UUID]], done: set[int]
) -> set[int]:
    """What `check` finds of the leases that were sent and are not done: others held them.

    A round trip only if a task is missing in the answer.
    """
    rest = [(i, t) for i, t in sent if i not in done]
    if not rest:
        return set()
    params = {"ids": [i for i, _ in rest], "tokens": [t for _, t in rest]}
    return {id for (id, *_) in await (await conn.execute(check, params)).fetchall()}


def _resource(name: str) -> str:
    return resources.files("fronta").joinpath(name).read_text()


def _completion_statement(outcomes: str, *, wait: bool = False) -> sql.Composed:
    return sql.SQL(_resource("complete.sql")).format(
        outcomes=sql.SQL(outcomes),
        lock=sql.SQL("FOR UPDATE OF t" if wait else "FOR UPDATE OF t SKIP LOCKED"),
        backoff=sql.SQL(_BACKOFF),
        published=sql.SQL(_PUBLISHED),
        told=sql.SQL(_TOLD),
    )


_OUTCOMES = """
    SELECT * FROM unnest(%(ids)s::bigint[], %(tokens)s::uuid[], %(kinds)s::text[],
        %(reasons)s::text[], %(data)s::text[], %(run_at)s::timestamptz[])
        AS c(id, token, kind, reason, data, run_at)
"""
_COMPLETE = _completion_statement(_OUTCOMES)
_COMPLETE_WAITING = _completion_statement(_OUTCOMES, wait=True)
_AWAIT_CLAIM = "SELECT pg_advisory_xact_lock(hashtextextended(%(token)s::text, 0))"
_RELEASE_CLAIM = _completion_statement("""
    SELECT id, token, 'release' AS kind, NULL AS reason, NULL AS data, NULL::timestamptz AS run_at
    FROM fronta.tasks
    WHERE token = %(token)s AND state = 'running' AND state <> 'succeeded'
""")
# Without a start, `decide_start` had not answered: no handler ran, and the task goes back.
_REAP = _completion_statement("""
    SELECT id, token, CASE WHEN started_at IS NULL THEN 'release' ELSE 'fail' END AS kind,
        CASE WHEN started_at IS NOT NULL THEN 'worker_lost' END AS reason,
        CASE WHEN started_at IS NOT NULL THEN jsonb_build_object('message', 'worker ' || worker
            || ' did not renew its lease; perhaps the handler ran')::text END AS data,
        NULL::timestamptz AS run_at
    FROM fronta.tasks WHERE state = 'running' AND state <> 'succeeded' AND lease_until < now()
    ORDER BY lease_until LIMIT %(limit)s FOR UPDATE SKIP LOCKED
""")


# It waits for no row: a transaction of the application that cancels a run holds the running tasks
# of this run, and the other tasks of the worker must not lose their leases meanwhile.
_RENEW = sql.SQL("""
WITH renewals AS (
    SELECT * FROM unnest(%(ids)s::bigint[], %(tokens)s::uuid[]) AS r(id, token)
), locked AS (
    SELECT t.id, t.token FROM fronta.tasks t JOIN renewals r ON t.id = r.id
    WHERE t.token = r.token ORDER BY t.id FOR UPDATE OF t SKIP LOCKED
)
UPDATE fronta.tasks t
SET lease_until = clock_timestamp() + make_interval(secs => %(lease_s)s)
FROM locked WHERE t.id = locked.id AND t.token = locked.token
RETURNING t.id, t.token, t.cancel_requested_at IS NOT NULL
""")
_STILL_VALID = sql.SQL("""
SELECT t.id, t.token FROM fronta.tasks t
JOIN unnest(%(ids)s::bigint[], %(tokens)s::uuid[]) AS r(id, token) ON t.id = r.id
WHERE t.token = r.token
""")
_MARK_STARTED = (
    "SELECT * FROM fronta.mark_started(%(ids)s::bigint[], %(tokens)s::uuid[], %(lease_s)s::float8)"
)
# Tasks that `mark_started` did not start, but could: another transaction held them.
_STARTABLE = sql.SQL("""
SELECT t.id FROM fronta.tasks t
JOIN unnest(%(ids)s::bigint[], %(tokens)s::uuid[]) AS r(id, token) ON t.id = r.id
WHERE t.token = r.token AND t.started_at IS NULL AND t.cancel_requested_at IS NULL
    AND NOT EXISTS (SELECT 1 FROM fronta.task_types ty WHERE ty.name = t.type AND ty.paused)
""")
_STILL_CLAIMED = "SELECT id FROM fronta.tasks WHERE token = %(token)s AND state = 'running'"

_PROGRESS = sql.SQL("""
UPDATE fronta.tasks SET progress = %(progress)s::jsonb
WHERE id = %(id)s AND token = %(token)s
RETURNING id
""")

_REQUEST_CANCEL: sql.SQL | sql.Composed = sql.SQL("""
UPDATE fronta.tasks
SET cancel_requested_at = coalesce(cancel_requested_at, clock_timestamp()),
    state = CASE WHEN state = 'queued' THEN 'cancelled' ELSE state END,
    reason = CASE WHEN state = 'queued' THEN 'cancelled' ELSE reason END,
    finished_at = CASE WHEN state = 'queued' THEN clock_timestamp() ELSE finished_at END
WHERE id = %(id)s AND state IN ('queued', 'running')
RETURNING id, type, state, attempt, reason, run_id, workflow
""")
_REQUEST_CANCEL = _with_events(
    _REQUEST_CANCEL, "state", where=f" WHERE a.state = 'cancelled'), told AS ({_TOLD}"
)

_REQUEUE = _with_events(
    sql.SQL("""
UPDATE fronta.tasks SET state = 'queued', parked = false, reason = NULL, run_at = now(),
    max_attempts = attempt + 1, cancel_requested_at = NULL, finished_at = NULL
WHERE id = %(id)s AND state IN ('failed', 'cancelled') AND run_id IS NULL
RETURNING id, type, state, attempt, reason
"""),
    "type",
)

# `stuck`: nothing holds the type, but a task is due for more than a minute and none has started in
# the last minute. A free place of a limit is no proof of a missing worker: with short tasks, nearly
# every look finds one. Each workflow with `decide_start` counts for itself: it needs its class.
# `recent` is a short range of an index, and only read if a task is late.
_STATS = sql.SQL("""
WITH queues AS (
    SELECT type, gate, count(*) FILTER (WHERE state = 'queued' AND run_at <= now()) AS queued_due,
        count(*) FILTER (WHERE state = 'queued' AND run_at > now()) AS queued_scheduled,
        count(*) FILTER (WHERE state = 'queued' AND parked) AS queued_parked,
        count(*) FILTER (WHERE state = 'running') AS running,
        min(run_at) FILTER (WHERE state = 'queued' AND run_at <= now()) AS oldest_due,
        min(lease_until) FILTER (WHERE state = 'running' AND lease_until < now()) AS lease_ended,
        bool_or(state = 'queued' AND NOT parked AND run_at < now() - interval '1 minute')
            AND bool_or(greatest(started_at, claimed_at) > now() - interval '1 minute')
                IS NOT TRUE AS late
    FROM fronta.tasks WHERE state IN ('queued', 'running') GROUP BY type, gate
), recent AS MATERIALIZED (
    SELECT DISTINCT type, gate FROM fronta.tasks
    WHERE state IN ('succeeded', 'failed', 'cancelled')
        AND finished_at > now() - interval '1 minute'
        AND greatest(started_at, claimed_at) > now() - interval '1 minute'
), active AS (
    SELECT type, sum(queued_due)::bigint AS queued_due,
        sum(queued_scheduled)::bigint AS queued_scheduled,
        sum(queued_parked)::bigint AS queued_parked, sum(running)::bigint AS running,
        min(oldest_due) AS oldest_due, min(lease_ended) AS lease_ended,
        min(gate) FILTER (WHERE late AND (type, gate) NOT IN (SELECT type, gate FROM recent))
            AS stuck
    FROM queues GROUP BY type
)
SELECT jsonb_build_object(
    'types', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.type) FROM (
        SELECT coalesce(ty.name, a.type) AS type, coalesce(ty.tags, '{}') AS tags,
            ty.limit_name AS limit,
            w.waiting, CASE w.waiting WHEN 'workflow' THEN a.stuck END AS workflow,
            coalesce(a.queued_due, 0) AS queued_due,
            coalesce(a.queued_scheduled, 0) AS queued_scheduled,
            coalesce(a.queued_parked, 0) AS queued_parked, coalesce(a.running, 0) AS running,
            extract(epoch FROM now() - a.oldest_due) AS oldest_due_age_s,
            extract(epoch FROM now() - a.lease_ended) AS lease_ended_s
        FROM fronta.task_types ty FULL JOIN active a ON a.type = ty.name
            CROSS JOIN LATERAL (SELECT CASE WHEN ty.name IS NULL THEN 'not_published'
                ELSE coalesce(fronta.blocked(ty), CASE
                    WHEN a.queued_due > 0 AND a.queued_due = a.queued_parked THEN 'key_limit'
                    WHEN a.stuck = '' THEN 'no_starts'
                    WHEN a.stuck <> '' THEN 'workflow' END) END) w(waiting)
    ) x), '[]'::jsonb),
    'pauses', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.tag, x.task) FROM (
        SELECT CASE kind WHEN 'task' THEN name END AS task,
            CASE kind WHEN 'tag' THEN name END AS tag, created_at
        FROM fronta.pauses
    ) x), '[]'::jsonb),
    'recent_failures', (SELECT count(*) FROM (
        SELECT FROM fronta.tasks
        WHERE state = 'failed' AND finished_at > now() - interval '15 minutes' LIMIT 1000) x),
    'last_failures', (SELECT coalesce(jsonb_agg(to_jsonb(x)), '[]'::jsonb) FROM (
        SELECT id, type, reason, attempt, finished_at FROM fronta.tasks WHERE state = 'failed'
        ORDER BY finished_at DESC, id DESC LIMIT 5) x),
    'subscriptions', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.name) FROM (
        SELECT s.name, count(e.seq) AS backlog,
            s.backfill IS NOT NULL AS backfill_pending,
            extract(epoch FROM now()-min(e.created_at)) AS oldest_event_age_s
        FROM fronta.subscriptions s LEFT JOIN fronta.events e ON e.subscription=s.name
        GROUP BY s.name
    ) x), '[]'::jsonb),
    'workflows', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.workflow)
        FROM fronta.workflow_backlog(NULL) x), '[]'::jsonb))
""")

_BACKFILL = sql.SQL("""
WITH ins AS (
    INSERT INTO fronta.events (subscription, task_id, type, state, attempt, reason)
    SELECT %(name)s, t.id, t.type, t.state, t.attempt,
        CASE WHEN t.state <> 'running' THEN t.reason END
    FROM fronta.tasks t
    WHERE {state} AND t.id > %(after)s
      AND (%(types)s::text[] IS NULL OR t.type = ANY(%(types)s::text[]))
      AND (%(since)s::timestamptz IS NULL OR t.finished_at >= %(since)s)
    ORDER BY t.id LIMIT %(limit)s RETURNING task_id)
SELECT count(*), max(task_id) FROM ins
""")

_PURGE_TASKS = sql.SQL("""
DELETE FROM fronta.tasks WHERE id IN (
    SELECT id FROM fronta.tasks t
    WHERE state IN ('succeeded', 'failed', 'cancelled')
      AND finished_at < now() - make_interval(secs => %(retention_s)s)
      -- The event of a run brings the result of its task.
      AND (run_id IS NULL OR NOT EXISTS (
          SELECT 1 FROM fronta.run_events e WHERE e.task_id = t.id))
    ORDER BY finished_at LIMIT %(batch)s FOR UPDATE SKIP LOCKED)
""")

_PURGE_EVENTS = sql.SQL("""
WITH deleted AS (
    DELETE FROM fronta.events WHERE (subscription, seq) IN (
        SELECT subscription, seq FROM fronta.events
        WHERE created_at < now() - make_interval(secs => %(retention_s)s)
        LIMIT %(batch)s FOR UPDATE SKIP LOCKED)
    RETURNING subscription)
SELECT subscription, count(*) FROM deleted GROUP BY subscription
""")

_REGISTER = sql.SQL("""
INSERT INTO fronta.subscriptions (name, states, types, backfill)
VALUES (%(name)s, %(states)s, %(types)s, CASE WHEN %(backfill)s THEN jsonb_build_object(
    'since', CASE WHEN %(window_s)s::float8 IS NOT NULL
        THEN clock_timestamp() - make_interval(secs => %(window_s)s) END,
    'pending', %(pending)s::jsonb) END)
ON CONFLICT (name) DO UPDATE SET states = EXCLUDED.states, types = EXCLUDED.types
RETURNING generation, backfill
""")

# First the row: an open transaction can hold it, and nothing starts as long as `stop_claims` holds.
_SET_LIMIT = sql.SQL("""
WITH held AS MATERIALIZED (SELECT 1 FROM fronta.limits WHERE name = %(name)s FOR UPDATE),
    alone AS MATERIALIZED (SELECT fronta.stop_claims() FROM (SELECT count(*) FROM held) held)
INSERT INTO fronta.limits (name, rate, per_s, burst, running, running_per_key)
SELECT %(name)s, %(rate)s, %(per_s)s, %(burst)s, %(running)s, %(running_per_key)s FROM alone
ON CONFLICT (name) DO UPDATE SET rate = EXCLUDED.rate, per_s = EXCLUDED.per_s,
    burst = EXCLUDED.burst, running = EXCLUDED.running,
    running_per_key = EXCLUDED.running_per_key, updated_at = clock_timestamp()
""")
# The bucket was empty at `empty_at`, so it has its first token `per_s / rate` later. The bucket of
# a new limit was never empty.
_LIMITS = sql.SQL("""
WITH named AS (
    SELECT limit_name AS name, array_agg(name ORDER BY name) AS types
    FROM fronta.task_types WHERE limit_name IS NOT NULL GROUP BY limit_name
), busy AS MATERIALIZED (
    SELECT ty.limit_name, t.limit_key, count(*) AS n
    FROM fronta.tasks t JOIN fronta.task_types ty ON ty.name = t.type
    WHERE t.state = 'running' AND ty.limit_name IS NOT NULL GROUP BY ty.limit_name, t.limit_key
)
SELECT name, l.rate, coalesce(l.per_s, 1), l.burst, l.running, l.running_per_key, l.updated_at,
    l.per_s IS NOT NULL, coalesce(n.types, '{}'),
    (SELECT coalesce(sum(b.n), 0)::bigint FROM busy b WHERE b.limit_name = name),
    (SELECT count(*) FROM busy b WHERE b.limit_name = name AND b.limit_key IS NOT NULL
        AND b.n >= l.running_per_key),
    CASE WHEN l.rate IS NOT NULL THEN greatest(0, extract(epoch FROM l.empty_at)::float8
        + l.per_s / l.rate - extract(epoch FROM clock_timestamp())::float8) END
FROM fronta.limits l FULL JOIN named n USING (name) ORDER BY name
""")
_PUBLISHED_TYPES = """
SELECT t.name, ty.fingerprint, ty.name IS NOT NULL AND ty.limit_name IS DISTINCT FROM t.limit_name,
    t.limit_name IS NOT NULL AND t.limit_name NOT IN (SELECT l.name FROM fronta.limits l)
FROM unnest(%(names)s::text[], %(limits)s::text[]) WITH ORDINALITY t(name, limit_name, n)
    LEFT JOIN fronta.task_types ty ON ty.name = t.name
ORDER BY t.n
"""
_PAUSED_TYPES = """
SELECT name, paused FROM fronta.task_types
WHERE CASE %(kind)s WHEN 'task' THEN name = %(name)s ELSE %(name)s = ANY(tags) END
"""
_PAUSES = """
SELECT CASE kind WHEN 'task' THEN name END, CASE kind WHEN 'tag' THEN name END, created_at
FROM fronta.pauses ORDER BY kind, name
"""

_UNPARK_UNLIMITED = sql.SQL("""
WITH returned AS (
    UPDATE fronta.tasks SET parked = false WHERE id = ANY(ARRAY(
        SELECT q.id
        FROM fronta.task_types ty LEFT JOIN fronta.limits l ON l.name = ty.limit_name
        CROSS JOIN LATERAL (
            SELECT q.id FROM fronta.tasks q
            WHERE q.type = ty.name AND q.state = 'queued' AND q.parked
            ORDER BY q.limit_key LIMIT 1000 FOR UPDATE SKIP LOCKED) q
        WHERE l.running_per_key IS NULL LIMIT 1000))
    RETURNING type)
SELECT type, count(*) FROM returned GROUP BY type
""")
_REPAIR_CLOCK = (
    "UPDATE fronta.limits SET empty_at = clock_timestamp() WHERE empty_at > clock_timestamp()"
)
_FREE_KEYS = sql.SQL("""
WITH RECURSIVE parked(type, limit_key) AS (  -- one index step for each key, however many tasks
    (SELECT type, limit_key FROM fronta.tasks WHERE state = 'queued' AND parked
        ORDER BY type, limit_key LIMIT 1)
    UNION ALL
    SELECT n.type, n.limit_key FROM parked p CROSS JOIN LATERAL (
        SELECT t.type, t.limit_key FROM fronta.tasks t WHERE t.state = 'queued' AND t.parked
            AND (t.type, t.limit_key) > (p.type, p.limit_key)
        ORDER BY t.type, t.limit_key LIMIT 1) n
), busy AS MATERIALIZED (
    SELECT ty.limit_name, t.limit_key, count(*) AS n
    FROM fronta.tasks t JOIN fronta.task_types ty ON ty.name = t.type
    WHERE t.state = 'running' AND t.limit_key IS NOT NULL GROUP BY ty.limit_name, t.limit_key
)
SELECT min(p.type), p.limit_key  -- one type is enough: unpark() looks at all types of the limit
FROM parked p JOIN fronta.task_types ty ON ty.name = p.type
    JOIN fronta.limits l ON l.name = ty.limit_name
    LEFT JOIN busy b ON b.limit_name = l.name AND b.limit_key = p.limit_key
WHERE coalesce(b.n, 0) < l.running_per_key
GROUP BY l.name, p.limit_key
""")

_GET_TASK_TYPES = sql.SQL("SELECT {cols} FROM fronta.task_types ORDER BY name").format(
    cols=_columns(_TASK_TYPE_COLUMNS)
)
_GET_TASK_TYPE = sql.SQL("SELECT {cols} FROM fronta.task_types WHERE name = %(name)s").format(
    cols=_columns(_TASK_TYPE_COLUMNS)
)
_GET_TASK = sql.SQL(
    "SELECT {cols}, fronta.waiting(t) AS waiting FROM fronta.tasks t WHERE id = %(id)s"
).format(cols=_columns(_TASK_COLUMNS))
_LIST_TASKS = sql.SQL(
    "SELECT {cols} FROM fronta.tasks WHERE {conditions} ORDER BY id DESC LIMIT %(limit)s"
)
# The newest tasks of a state as one range of an index with the order (state, id). With
# `state = ... ORDER BY id`, the planner can walk the primary key, and then it reads all newer tasks
# of other states, or the whole table when the state has no task. `state >=` ends the range.
_LIST_STATE = sql.SQL("""
SELECT {cols} FROM fronta.tasks t
WHERE {range} AND t.state >= {state}
    AND (t.state, t.id) < ({state}, coalesce(%(before)s, 9223372036854775807))
ORDER BY t.state DESC, t.id DESC LIMIT %(limit)s
""")
_LIST_STATE_OF_ALL_TYPES = _LIST_STATE.format(
    cols=_columns(_SUMMARY_COLUMNS),
    range=sql.SQL("t.state <> 'succeeded'"),
    state=sql.SQL("%(state)s"),
)
# Merges one such range for each type and state.
_LIST_RANGES = sql.SQL("""
SELECT t.* FROM (
    SELECT %(type)s::text UNION ALL SELECT name FROM fronta.task_types WHERE %(type)s::text IS NULL
) ty(type) CROSS JOIN unnest(%(states)s::text[]) s(state) CROSS JOIN LATERAL (
    {one_range}
) t ORDER BY t.id DESC LIMIT %(limit)s
""").format(
    one_range=_LIST_STATE.format(
        cols=_columns(_SUMMARY_COLUMNS),
        range=sql.SQL("t.type = ty.type"),
        state=sql.SQL("s.state"),
    )
)
# The same for the tasks of one run.
_LIST_OF_RUN = sql.SQL("""
SELECT t.* FROM unnest(%(states)s::text[]) s(state) CROSS JOIN LATERAL (
    {one_range}
) t ORDER BY t.id DESC LIMIT %(limit)s
""").format(
    one_range=_LIST_STATE.format(
        cols=_columns(_SUMMARY_COLUMNS),
        range=sql.SQL("""t.run_id = %(run_id)s
    AND (%(type)s::text IS NULL OR t.type = %(type)s)
    AND (%(key)s::text IS NULL OR t.key = %(key)s)"""),
        state=sql.SQL("s.state"),
    )
)


def _in_state(state: str) -> sql.SQL:
    """The index of the states is partial, and a prepared statement knows only its text."""
    partial = "" if state == State.SUCCEEDED else " AND state <> 'succeeded'"
    return sql.SQL("state = %(state)s" + partial)


def _reason(value: str | None) -> Reason | None:
    return None if value is None else Reason(value)


def _task(rec: dict[str, Any]) -> TaskRow:
    waiting = rec.get("waiting")  # only `get_task` asks for it
    return TaskRow(
        **{
            **rec,
            "state": State(rec["state"]),
            "reason": _reason(rec["reason"]),
            "waiting": None if waiting is None else Waiting(waiting),
        }
    )


def _summary(rec: dict[str, Any]) -> TaskSummary:
    return TaskSummary(**{**rec, "state": State(rec["state"]), "reason": _reason(rec["reason"])})


def _task_type(rec: dict[str, Any]) -> TaskTypeRow:
    return TaskTypeRow(**{**rec, "executor": Executor(rec["executor"])})


def _shared_params(task: NewTask) -> dict[str, Any]:
    """What the tasks of one insert have in common."""
    return {
        "type": task.type,
        "priority": task.priority,
        "max_attempts": 1 + task.retries,
        "run_at": task.run_at,
        "metadata": task.metadata_json,
        "run_id": task.run_id,
        "workflow": task.workflow,
        "gate": task.gate,
    }


def _chunks(tasks: list[NewTask], places: list[int]) -> Iterator[list[int]]:
    """Cut the places into inserts of a limited size, each one in the order of the list."""
    chunk: list[int] = []
    size, shared = 0, None
    for n in places:
        length, params = codec.utf8_len(tasks[n].input_json), _shared_params(tasks[n])
        size += length
        if len(chunk) == _INSERT_ROWS or size > _INSERT_BYTES or params != shared:
            if chunk:
                yield sorted(chunk)
            chunk, size, shared = [], length, params
        chunk.append(n)
    if chunk:
        yield sorted(chunk)


def _applied(records: list[tuple[int, str, str, str | None, str | None]]) -> list[Applied]:
    return [Applied(id, type, State(state), *news) for id, type, state, *news in records]


def _refused(completion: Completion, exc: psycopg.DataError) -> Completion:
    """The outcome of a task whose value the database does not take."""
    log.error("task %s: the database refused its %s value: %s", completion.id, completion.kind, exc)
    error = codec.encode(
        {
            "type": ResultSerializationError.__name__,
            "message": f"the database refused the value (SQLSTATE {exc.sqlstate})",
        }
    )
    # The same result would be refused again; a failure keeps its reason.
    reason = completion.reason or Reason.INVALID_RESULT
    return Completion(completion.id, completion.token, "fail", reason, error)


async def _require_transaction(conn: Conn) -> None:
    """Raise when a commit would silently do nothing.

    The application may have caught the error that ended its transaction.
    """
    if conn.info.pipeline_status is not PipelineStatus.OFF:
        async with conn.pipeline():  # waits for the open results and raises their error
            pass
    if conn.closed:
        msg = "the transaction did not commit: its connection was lost"
        raise psycopg.OperationalError(msg)
    if conn.info.transaction_status is not TransactionStatus.INTRANS:
        msg = (
            "the transaction did not commit: a statement in it failed or ended it. Run a statement"
            " that may fail in a savepoint: `async with conn.transaction():`"
        )
        raise psycopg.errors.InFailedSqlTransaction(msg)


# One index step for each priority of the type and gate, highest first. A claim reads one range of
# due tasks for each, so scheduled tasks of a higher priority cost it nothing.
_PRIORITIES = """priorities(priority) AS (
    (SELECT t.priority FROM fronta.tasks t
        WHERE t.type = ty.name AND t.gate = g.gate AND t.state = 'queued' AND NOT t.parked
        ORDER BY t.priority DESC LIMIT 1)
    UNION ALL
    SELECT (SELECT t.priority FROM fronta.tasks t
        WHERE t.type = ty.name AND t.gate = g.gate AND t.state = 'queued' AND NOT t.parked
            AND t.priority < p.priority
        ORDER BY t.priority DESC LIMIT 1)
    FROM priorities p WHERE p.priority IS NOT NULL)"""


def schema_sql() -> str:
    """The complete DDL. It can run again on a database that has this version."""
    parts = {
        "{version}": str(SCHEMA_VERSION),
        "{advice}": _OTHER_SCHEMA,
        "{priorities}": _PRIORITIES,
        "{published}": _PUBLISHED,
        "{told}": _TOLD,
    }
    ddl = "\n".join(
        _resource(name) for name in ("schema.sql", "limits.sql", "runs.sql", "claim.sql")
    )
    for placeholder, text in parts.items():
        ddl = ddl.replace(placeholder, text)
    return ddl


async def init_schema(conn: Conn) -> None:
    try:
        async with conn.transaction():
            await conn.execute(sql.SQL(schema_sql()))
    except psycopg.errors.ObjectNotInPrerequisiteState as exc:  # raised by schema.sql itself
        raise ConfigurationError(exc.diag.message_primary or str(exc)) from exc


class _Connections(NamedTuple):
    short: AsyncConnectionPool[Connection]
    long: AsyncConnectionPool[Connection]
    workflow: AsyncConnectionPool[Connection]
    reserved: AsyncConnectionPool[Connection]
    hints: Hints


class PostgresStore(PostgresRuns):
    """`fronta.store.Store` on PostgreSQL. `tx` is a psycopg connection."""

    ERRORS: ClassVar[tuple[type[Exception], ...]] = (psycopg.Error,)
    TEMPORARY_ERRORS: ClassVar[tuple[type[Exception], ...]] = (
        psycopg.OperationalError,
        psycopg.InterfaceError,
    )
    NOT_FOUND_ERRORS: ClassVar[tuple[type[Exception], ...]] = (
        psycopg.errors.InvalidSchemaName,
        psycopg.errors.UndefinedTable,
        psycopg.errors.UndefinedFunction,
        psycopg.errors.UndefinedColumn,
    )

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._open: _Connections | None = None
        self._checks: set[asyncio.Task[None]] = set()

    # ------------------------------------------------------------------ connections

    @property
    def _dsn(self) -> str:
        if not self.settings.dsn:  # libpq takes its own defaults for an empty one
            msg = "FRONTA_DSN is required to open a database connection"
            raise ConfigurationError(msg)
        try:
            conninfo_to_dict(self.settings.dsn)
        except psycopg.ProgrammingError:  # its text can show the password
            msg = (
                "FRONTA_DSN is no valid address or has an unknown option: use"
                " `postgresql://user:password@host/database`, with %XX for special characters,"
                " or `sqlite:///file`"
            )
            raise ConfigurationError(msg) from None
        return self.settings.dsn

    def _connection_kwargs(self, name: str, timeout_s: float | None = None) -> dict[str, Any]:
        """`name` shows in `pg_stat_activity`, so operators can tell the connections apart."""
        timeout = self.settings.statement_timeout_s if timeout_s is None else timeout_s
        options = (
            f"-c statement_timeout={max(1, math.ceil(timeout * 1000))}"
            " -c default_transaction_isolation=read\\ committed"
        )
        if name not in ("fronta-transaction", "fronta-workflow"):  # there, your SQL can notify you
            # Plans that the server logs for its clients could fill the socket of a claim that is
            # not read, while it holds the lock of all claims. Fronta reads no notice.
            options += " -c client_min_messages=warning"
        return {
            "autocommit": True,
            "connect_timeout": max(1, math.ceil(self.settings.connect_timeout_s)),
            "options": options,
            "application_name": name,
        }

    def _hint_kwargs(self) -> dict[str, Any]:
        kwargs = self._connection_kwargs("fronta-hints", 5)
        kwargs["options"] += " -c synchronous_commit=off"
        return {**kwargs, "client_encoding": "utf8"}

    def _pool(
        self, name: str, max_size: int, timeout_s: float | None = None
    ) -> AsyncConnectionPool[Connection]:
        kwargs = self._connection_kwargs(name, timeout_s)
        if name != "fronta-transaction":  # there, the application runs its own SQL
            # Every statement of Fronta reads a short part of an index. A plan made while the table
            # was empty would read all of it: 200 ms for a claim after 200,000 new tasks,
            # until the next ANALYZE. And JIT needs 25 ms before such a statement can begin.
            kwargs["options"] += " -c enable_seqscan=off -c jit=off"

        async def limit_answers(conn: Connection) -> None:
            conn.answer_limit_s = self._answer_limit_s

        async def check(conn: Connection) -> None:
            """Find a closed connection without a round trip: an idle one has nothing to read."""
            try:
                unread = select.poll()
                unread.register(conn.fileno(), select.POLLIN)
                if unread.poll(0):
                    await pool.check_connection(conn)
            except psycopg.OperationalError:
                # Replace all closed ones now: the pool waits longer after each one that it meets.
                # In a task, since a cancellation would lose the connections that it looks at.
                look = asyncio.create_task(pool.check(), name="fronta-pool-check")
                self._checks.add(look)
                look.add_done_callback(self._checks.discard)
                raise

        pool = AsyncConnectionPool(
            self._dsn,
            connection_class=Connection,
            min_size=1,
            max_size=max_size,
            open=False,
            timeout=self.settings.connect_timeout_s,
            # No pauses of the pool itself: they grow to minutes. `Pace` gives them, and the check
            # begins the next try.
            reconnect_timeout=0,
            reconnect_failed=AsyncConnectionPool.check,
            kwargs={**kwargs, "pace": Pace()},
            configure=limit_answers,
            check=check,
        )
        return pool

    async def _connect(self, name: str, pace: Pace | None = None) -> Connection:
        conn = await Connection.connect(self._dsn, pace=pace, **self._connection_kwargs(name))
        conn.answer_limit_s = self._answer_limit_s
        return conn

    @property
    def _connections(self) -> _Connections:
        if self._open is None:
            msg = "the client is not open: use `async with client:` or `await client.open()`"
            raise RuntimeError(msg)
        return self._open

    async def open(self) -> None:
        settings = self.settings
        short = self._pool("fronta-client", settings.pool_size)
        await short.open()
        try:
            await short.wait(timeout=settings.connect_timeout_s)
        except BaseException:
            await finish_cleanup(short.close())
            raise
        self._open = _Connections(
            short,
            # These connect on first use: only workers renew leases and run workflow code, and an
            # application that never holds a transaction needs no connection for it.
            self._pool("fronta-transaction", settings.pool_size),
            self._pool("fronta-workflow", 2 * settings.workflow_concurrency),
            self._pool("fronta-renewal", 1, settings.renew_timeout_s),
            Hints(self._dsn, self._hint_kwargs()),
        )

    async def close(self, *, immediate: bool = False) -> None:
        if self._open is None:
            return
        short, long, workflow, reserved, hints = self._open
        try:
            await hints.close(immediate=immediate)
        finally:
            self._open = None
            pools = (reserved, workflow, long, short)
            # The limit is for tries to connect, which a silent server does not answer.
            await asyncio.gather(*(pool.close(timeout=1.0) for pool in pools))

    async def init(self) -> None:
        async with await self._connect("fronta-init") as conn:
            await init_schema(conn)

    async def check_schema(self, conn: Conn) -> None:
        """The schema of another release would fail in later statements."""
        try:
            row = await (
                await conn.execute("SELECT value FROM fronta.meta WHERE key = 'schema_version'")
            ).fetchone()
            installed = 0 if row is None else int(row[0])
        except (psycopg.errors.UndefinedTable, ValueError):
            installed = 0
        if installed == SCHEMA_VERSION:
            return
        msg = (
            f"the database has Fronta schema version {installed}, this release needs version"
            f" {SCHEMA_VERSION}; {_OTHER_SCHEMA}"
            if installed
            else "the database has no Fronta schema; run `fronta db init`"
        )
        raise ConfigurationError(msg)

    @property
    def _answer_limit_s(self) -> float:
        """The server limits each statement itself; this is for a connection that falls silent."""
        return self.settings.connect_timeout_s + self.settings.statement_timeout_s

    @contextlib.asynccontextmanager
    async def short(self, *, fresh: bool = False) -> AsyncIterator[Conn]:
        if fresh:
            async with await self._connect("fronta-client") as conn:
                yield conn
            return
        async with self._connections.short.connection() as conn:
            conn.answer_limit_s = self._answer_limit_s
            yield conn

    @contextlib.asynccontextmanager
    async def reserved(self, limit_s: float) -> AsyncIterator[Conn]:
        ends = time.monotonic() + limit_s
        pool = self._connections.reserved
        await pool.open()
        async with pool.connection(limit_s) as conn:
            conn.prepare_threshold = None  # PREPARE is a second round trip in the same limit
            conn.answer_limit_s = ends - time.monotonic()
            yield conn

    @contextlib.asynccontextmanager
    async def long(
        self, *, workflow: bool = False, limit: asyncio.Timeout | None = None
    ) -> AsyncIterator[Conn]:
        """The time of the application has no limit, the begin and the end of the block have one."""
        del limit  # workflow code waits for no other writer
        pool = self._connections.workflow if workflow else self._connections.long
        await pool.open()
        async with pool.connection() as conn:
            conn.answer_limit_s = self._answer_limit_s
            async with conn.transaction():
                conn.answer_limit_s = None
                try:
                    yield conn
                except BaseException:
                    conn.answer_limit_s = GIVE_UP_LIMIT_S  # only the rollback follows
                    raise
                conn.answer_limit_s = self._answer_limit_s
                await _require_transaction(conn)

    def join(self, conn: Any) -> Conn:  # noqa: ANN401  # the driver connection of the application
        if not isinstance(conn, psycopg.AsyncConnection):
            msg = (
                "bind() needs the psycopg AsyncConnection that runs your transaction, got "
                f"{type(conn).__module__}.{type(conn).__qualname__}"
            )
            raise TypeError(msg)
        return conn

    def in_transaction(self, conn: Conn) -> bool:
        info = conn.info
        return (
            info.pipeline_status is not PipelineStatus.OFF  # its commit waits for the end
            or info.transaction_status not in (TransactionStatus.IDLE, TransactionStatus.UNKNOWN)
        )

    # ------------------------------------------------------------------ hints

    def wake(self, hints: Iterable[Hint]) -> None:
        if self._open is not None:  # closed after a commit: the workers look themselves
            self._open.hints.send(hints)

    async def listen(self, on_hint: Callable[[Hint], None]) -> None:
        listen = sql.SQL("LISTEN {}").format(sql.Identifier(CHANNEL))
        pace = Pace()
        while True:
            try:
                async with await self._connect("fronta-listener", pace) as conn:
                    conn.answer_limit_s = self.settings.connect_timeout_s
                    await conn.execute(listen)
                    log.info("listening for notifications")
                    on_hint(Hint("missed", ""))
                    while True:
                        async for notice in conn.notifies(timeout=_LISTEN_CHECK_S):
                            on_hint(parse(notice.payload))
                        await conn.execute("SELECT 1")
            except (psycopg.Error, OSError) as exc:
                log.warning("listener lost the connection (%s); reconnecting", exc)
                pace.failed()

    # ------------------------------------------------------------------ tasks

    async def enqueue(self, conn: Conn, task: NewTask) -> int:
        params = {
            **_shared_params(task),
            "key": task.key,
            "limit_key": task.limit_key,
            "input": task.input_json,
        }
        deadline = time.monotonic() + self.settings.statement_timeout_s
        cur = conn.cursor(row_factory=tuple_row)  # not the caller's: it may fail on our columns
        while True:
            try:
                await cur.execute(_ENQUEUE, params)
            except psycopg.DataError as exc:  # backstop: the codec lets only known values pass
                msg = f"the database refused a value of {task.type!r}: {exc}"
                raise InvalidInput(msg) from exc
            rec = await cur.fetchone()
            if rec is not None:
                return int(rec[0])
            # Conflict with an active task of the same key: return its id, untouched.
            await cur.execute(_FIND_ACTIVE_BY_KEY, {"type": task.type, "key": task.key})
            existing = await cur.fetchone()
            if existing is not None:
                if task.run_id is not None and existing[1] != task.run_id:
                    raise key_in_use(existing[0], task)
                return int(existing[0])
            # The conflicting row turned terminal between the two statements: insert again.
            if time.monotonic() > deadline:
                msg = f"enqueue of {task.type!r} with key {task.key!r} kept losing the dedupe race"
                raise TimeoutError(msg)

    async def enqueue_many(self, conn: Conn, tasks: list[NewTask]) -> list[int]:
        names = [f"{task.type}\0{task.key or ''}" for task in tasks]  # no type contains NUL
        # Only the first task of each key. If the owner of the key ended between two statements, the
        # next task could get in, and one key would give two ids.
        firsts: dict[str | int, int] = {}
        places = [
            firsts.setdefault(n if task.key is None else names[n], n)
            for n, task in enumerate(tasks)
        ]
        chunks = list(_chunks(tasks, sorted(firsts.values(), key=names.__getitem__)))
        new_ids: list[int | None] = [None] * len(tasks)
        ids: dict[int, int] = {}
        if len(chunks) > 1:  # with keys, each insert has tasks from everywhere in the list
            # Not in the block below: on a connection of the application without autocommit, this
            # begins its transaction. A block that begins one also commits it.
            cur = conn.cursor(row_factory=tuple_row)
            await cur.execute(_NEW_IDS, (len(tasks),))
            new_ids = [id for (id,) in await cur.fetchall()]
        perhaps_foreign = any(t.run_id is not None and t.key is not None for t in tasks)
        block = len(chunks) > 1 or perhaps_foreign  # a run always has an open transaction
        async with conn.transaction() if block else contextlib.nullcontext():
            for chunk in chunks:
                some, some_ids = [tasks[n] for n in chunk], [new_ids[n] for n in chunk]
                found = await self._insert_many(conn, some, some_ids)
                ids.update(zip(chunk, found, strict=True))
        return [ids[n] for n in places]

    async def _insert_many(
        self, conn: Conn, tasks: list[NewTask], new_ids: list[int | None]
    ) -> list[int]:
        params = {
            **_shared_params(tasks[0]),
            "inputs": f"[{','.join(task.input_json for task in tasks)}]",
            "keys": [task.key for task in tasks],
            "limit_keys": [task.limit_key for task in tasks],
            "ids": new_ids,
        }
        cur = conn.cursor(row_factory=tuple_row)  # not the caller's: it may fail on our columns
        try:
            await cur.execute(_ENQUEUE_MANY, params)
        except psycopg.DataError as exc:  # backstop: the codec lets only known values pass
            msg = f"the database refused a value of {tasks[0].type!r}: {exc}"
            raise InvalidInput(msg) from exc
        ids = []
        for task, (id, owner) in zip(tasks, await cur.fetchall(), strict=True):
            if id is None and task.run_id is not None and owner[1] != task.run_id:
                raise key_in_use(owner[0], task)
            ids.append(owner[0] if id is None else id)
        return ids

    async def claim(  # noqa: PLR0913  # every argument is a distinct input of the claim
        self,
        conn: Conn,
        types: list[str],
        worker: str,
        lease_s: float,
        count: int,
        *,
        workflows: Sequence[str] = (),
        token: UUID | None = None,
    ) -> Claim:
        params = {
            "types": types,
            "workflows": list(workflows),
            "worker": worker,
            "lease_s": lease_s,
            "deadline_s": _CLAIM_DEADLINE_S,
            "count": count,
            "token": token or uuid4(),
        }
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_CLAIM, params, binary=True)
            rows = await cur.fetchall()
            again = bool(rows) and rows[-1]["id"] is None
            if again:
                rows.pop()
            if rows and rows[0]["type"] is None:
                claimed = {"ids": [rec["id"] for rec in rows], "token": params["token"]}
                await cur.execute(_CLAIMED, claimed, binary=True)
                rows = await cur.fetchall()
        return Claim([_task(rec) for rec in rows], again)

    async def next_wake(
        self, conn: Conn, types: list[str], since_s: float, *, workflows: Sequence[str] = ()
    ) -> float | None:
        cur = await conn.execute(
            "SELECT fronta.next_wake(%s, %s, %s)", (types, list(workflows), since_s)
        )
        row = await cur.fetchone()
        assert row is not None  # noqa: S101  # it always returns a row
        return row[0]  # type: ignore[no-any-return]

    async def complete(self, conn: Conn, completions: list[Completion]) -> list[Applied]:
        if len(completions) > 256 or len({c.id for c in completions}) != len(completions):  # noqa: PLR2004
            msg = "completion batches require at most 256 distinct task ids"
            raise InvalidInput(msg)
        if conn.info.transaction_status is TransactionStatus.INTRANS:
            # The answers of `decide_start` commit with their run, so they cannot come later. They
            # wait for their rows: each other transaction that locks a task of a run has the run.
            return await self._complete(conn, completions, _COMPLETE_WAITING)

        async def end(held: set[int] | None) -> tuple[list[Applied], set[int]]:
            some = [c for c in completions if held is None or c.id in held]
            applied = await self._complete(conn, some, _COMPLETE)
            sent = [(c.id, c.token) for c in some]
            return applied, await _held(conn, _STILL_VALID, sent, {task.id for task in applied})

        return await _until_free(end)

    async def _complete(
        self, conn: Conn, completions: list[Completion], statement: sql.Composed
    ) -> list[Applied]:
        in_transaction = conn.info.transaction_status is TransactionStatus.INTRANS
        try:  # an error must not end the transaction of the caller
            async with conn.transaction() if in_transaction else contextlib.nullcontext():
                return await self._settle(conn, completions, statement)
        except psycopg.DataError as exc:
            # The codec rejects what `jsonb` is known to refuse. This is the backstop for the rest.
            log.warning("completion batch refused (%s); writing its rows one by one", exc)
        applied: list[Applied] = []
        async with conn.transaction():  # all or nothing, so a lost connection repeats the batch
            for completion in sorted(completions, key=lambda c: c.id):  # the lock order of renewals
                try:
                    async with conn.transaction():
                        applied += await self._settle(conn, [completion], statement)
                except psycopg.DataError as exc:
                    applied += await self._settle(conn, [_refused(completion, exc)], statement)
        return applied

    async def _settle(
        self, conn: Conn, completions: list[Completion], statement: sql.Composed
    ) -> list[Applied]:
        params = {
            "ids": [c.id for c in completions],
            "tokens": [c.token for c in completions],
            "kinds": [c.kind for c in completions],
            "reasons": [c.reason for c in completions],
            "data": [c.data for c in completions],
            "run_at": [c.run_at for c in completions],
        }
        return await self._end_attempts(conn, statement, params)

    async def _end_attempts(
        self, conn: Conn, statement: sql.Composed, params: dict[str, Any]
    ) -> list[Applied]:
        cur = await conn.execute(statement, {**params, "backoff_s": self.settings.backoff_s})
        return _applied(await cur.fetchall())

    async def mark_started(
        self, conn: Conn, leases: list[tuple[int, UUID]], lease_s: float
    ) -> set[int]:
        async def start(held: set[int] | None) -> tuple[list[int], set[int]]:
            some = [lease for lease in leases if held is None or lease[0] in held]
            started: list[int] = []
            for part in batched(some, _START_IDS):
                params = {
                    "ids": [i for i, _ in part],
                    "tokens": [t for _, t in part],
                    "lease_s": lease_s,
                }
                rows = await (await conn.execute(_MARK_STARTED, params)).fetchall()
                started += [id for (id,) in rows]
            return started, await _held(conn, _STARTABLE, some, set(started))

        return set(await _until_free(start))

    async def renew(
        self, conn: Conn, leases: list[tuple[int, UUID]], lease_s: float
    ) -> dict[tuple[int, UUID], bool | None]:
        params = {
            "ids": [i for i, _ in leases],
            "tokens": [t for _, t in leases],
            "lease_s": lease_s,
        }
        renewed: dict[tuple[int, UUID], bool | None] = {
            (task_id, token): cancelled
            for task_id, token, cancelled in await (await conn.execute(_RENEW, params)).fetchall()
        }
        if len(renewed) < len(leases):
            for lease in await (await conn.execute(_STILL_VALID, params)).fetchall():
                renewed.setdefault(lease, None)
        return renewed

    async def reap(self, conn: Conn, limit: int = 100) -> list[Applied]:
        return await self._end_attempts(conn, _REAP, {"limit": limit})

    async def release_claim(self, conn: Conn, token: UUID) -> list[Applied]:
        async def release(_: set[int] | None) -> tuple[list[Applied], set[int]]:
            async with conn.transaction():
                # Two statements: the second one must see what the claim committed during the wait.
                await conn.execute(_AWAIT_CLAIM, {"token": token})
                applied = await self._end_attempts(conn, _RELEASE_CLAIM, {"token": token})
            rows = await (await conn.execute(_STILL_CLAIMED, {"token": token})).fetchall()
            return applied, {id for (id,) in rows}

        return await _until_free(release)

    async def set_progress(self, conn: Conn, task_id: int, token: UUID, progress_json: str) -> bool:
        params = {"id": task_id, "token": token, "progress": progress_json}
        return (await conn.execute(_PROGRESS, params)).rowcount == 1

    async def request_cancel(self, conn: Conn, task_id: int) -> State | None:
        rec = await (await conn.execute(_REQUEST_CANCEL, {"id": task_id})).fetchone()
        return None if rec is None else State(rec[0])

    async def requeue(self, conn: Conn, task_id: int) -> str:
        try:
            row = await (await conn.execute(_REQUEUE, {"id": task_id})).fetchone()
        except psycopg.errors.UniqueViolation as exc:
            raise NotRequeueable(f"task {task_id} has an active duplicate") from exc
        if row is not None:
            return str(row[0])
        task = await self.get_task(conn, task_id)
        if task is None:
            raise TaskNotFound(f"no task {task_id}")
        if task.run_id is not None:
            raise NotRequeueable(
                f"task {task_id} belongs to a run of {task.workflow!r}: only the workflow can start"
                " it again (`run.retry`)"
            )
        raise NotRequeueable(
            f"task {task_id} is {task.state.value}; only failed or cancelled tasks can be requeued"
        )

    async def get_task(self, conn: Conn, task_id: int) -> TaskRow | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK, {"id": task_id})
            rec = await cur.fetchone()
            return None if rec is None else _task(rec)

    async def list_tasks(self, conn: Conn, flt: TaskFilter) -> list[TaskSummary]:
        params: dict[str, Any] = asdict(flt)
        params["states"] = list(State) if flt.state is None else [flt.state]
        if flt.run_id is not None:
            query: sql.Composed = _LIST_OF_RUN
        elif flt.key is not None or (flt.type is None and flt.state is None):
            conditions = [sql.SQL("TRUE")] + [
                sql.SQL(f"{name} = %({name})s")
                for name in ("type", "state", "key")
                if params[name] is not None
            ]
            if flt.before is not None:
                conditions.append(sql.SQL("id < %(before)s"))
            query = _LIST_TASKS.format(
                cols=_columns(_SUMMARY_COLUMNS), conditions=sql.SQL(" AND ").join(conditions)
            )
        elif flt.type is None and flt.state != State.SUCCEEDED:
            query = _LIST_STATE_OF_ALL_TYPES
        else:
            query = _LIST_RANGES
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, params)
            return [_summary(rec) for rec in await cur.fetchall()]

    # ------------------------------------------------------------------ operation

    async def publish_types(self, conn: Conn, specs: list[TaskTypeSpec]) -> list[Published]:
        names = {"names": [s.name for s in specs], "limits": [s.limit_name for s in specs]}
        while True:  # until no other deployment comes between the look and the change
            cur = await conn.execute(_PUBLISHED_TYPES, names)
            found = [Published(*rec) for rec in await cur.fetchall()]
            if all(p.replaced == s.fingerprint for p, s in zip(found, specs, strict=True)):
                return found  # a worker that starts again stops no claim
            types = [
                {
                    "name": s.name,
                    "executor": s.executor.value,
                    "input_schema": s.input_schema,
                    "output_schema": s.output_schema,
                    "tags": s.tags,
                    "limit_name": s.limit_name,
                    "fingerprint": s.fingerprint,
                    "seen": p.replaced,
                }
                for p, s in zip(found, specs, strict=True)
            ]
            cur = await conn.execute("SELECT fronta.publish_types(%s::jsonb)", (json.dumps(types),))
            if await cur.fetchone() == (True,):
                return found

    async def get_task_types(self, conn: Conn) -> list[TaskTypeRow]:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK_TYPES)
            return [_task_type(rec) for rec in await cur.fetchall()]

    async def get_task_type(self, conn: Conn, name: str) -> TaskTypeRow | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK_TYPE, {"name": name})
            rec = await cur.fetchone()
            return None if rec is None else _task_type(rec)

    async def set_paused(
        self, conn: Conn, kind: Literal["task", "tag"], name: str, paused: bool
    ) -> dict[str, bool]:
        await conn.execute("SELECT fronta.set_paused(%s, %s, %s)", (kind, name, paused))
        cur = await conn.execute(_PAUSED_TYPES, {"kind": kind, "name": name})
        return dict(await cur.fetchall())

    async def set_limit(self, conn: Conn, limit: NewLimit) -> None:
        params = {
            "name": limit.name,
            "rate": limit.rate,
            "per_s": limit.per.total_seconds(),
            "burst": limit.burst,
            "running": limit.running,
            "running_per_key": limit.running_per_key,
        }
        await conn.execute(_SET_LIMIT, params)

    async def limits(self, conn: Conn) -> list[LimitRow]:
        return [
            LimitRow(name, rate, timedelta(seconds=per_s), *values)
            for name, rate, per_s, *values in await (await conn.execute(_LIMITS)).fetchall()
        ]

    async def pauses(self, conn: Conn) -> list[PauseRow]:
        return [PauseRow(*rec) for rec in await (await conn.execute(_PAUSES)).fetchall()]

    async def unpark_unlimited(self, conn: Conn) -> dict[str, int]:
        return dict(await (await conn.execute(_UNPARK_UNLIMITED)).fetchall())

    async def check_limits(self, conn: Conn) -> list[tuple[str, str]]:
        await conn.execute(_REPAIR_CLOCK)
        return await (await conn.execute(_FREE_KEYS)).fetchall()

    async def unpark(
        self, conn: Conn, keys: list[tuple[str, str]]
    ) -> tuple[dict[str, int], list[tuple[str, str]]]:
        types, limit_keys = [type for type, _ in keys], [key for _, key in keys]
        cur = await conn.execute("SELECT * FROM fronta.unpark(%s, %s, true)", (types, limit_keys))
        rows = await cur.fetchall()
        held = {key for _, _, key in rows if key is not None}
        return {name: n for name, n, key in rows if key is None}, [k for k in keys if k[1] in held]

    async def stats(self, conn: Conn) -> dict[str, Any]:
        row = await (await conn.execute(_STATS)).fetchone()
        assert row is not None  # noqa: S101  # SELECT always returns one JSON object
        return dict(row[0])

    async def purge_tasks(self, conn: Conn, retention_s: float, batch: int) -> int:
        cur = await conn.execute(_PURGE_TASKS, {"retention_s": retention_s, "batch": batch})
        return cur.rowcount

    async def purge_events(self, conn: Conn, retention_s: float, batch: int) -> dict[str, int]:
        cur = await conn.execute(_PURGE_EVENTS, {"retention_s": retention_s, "batch": batch})
        return dict(await cur.fetchall())

    # ------------------------------------------------------------------ feeds

    @contextlib.asynccontextmanager
    async def feed(self) -> AsyncIterator[Conn]:
        _ = self._connections  # like every other operation, only on an open client
        async with await self._connect("fronta-feed") as conn:
            await self.check_schema(conn)
            await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(FEED_CHANNEL)))
            yield conn

    async def register(
        self,
        conn: Conn,
        name: str,
        states: list[str],
        types: list[str] | None,
        backfill: bool | float,
    ) -> UUID | None:
        generation, marker = await self._register(conn, name, states, types, backfill)
        if marker is None or await self._backfill(conn, name, generation, marker):
            return generation
        return None

    async def _register(
        self,
        conn: Conn,
        name: str,
        states: list[str],
        types: list[str] | None,
        backfill: bool | float,
    ) -> tuple[UUID, Backfill | None]:
        # Only INSERT installs a generation and marker. The generation outlives backfill and
        # filter updates, so a consumer can never attach to a replacement with the same name.
        params = {
            "name": name,
            "states": states,
            "types": types,
            "backfill": backfill is not False,
            "window_s": None if isinstance(backfill, bool) else backfill,
            "pending": json.dumps(dict.fromkeys(states, 0)),
        }
        row = await (await conn.execute(_REGISTER, params)).fetchone()
        assert row is not None  # noqa: S101  # upsert returns the marker
        return row[0], row[1]

    async def _backfill(self, conn: Conn, name: str, generation: UUID, marker: Backfill) -> bool:
        started = time.monotonic()
        log.info(
            "feed backfill start/resume name=%s states=%s since=%s",
            name,
            sorted(marker["pending"]),
            marker["since"],
        )
        rows = chunks = 0
        if await self._wait_for_transactions(conn, name, generation):
            while True:
                result = await self._backfill_chunk(conn, name, generation, _BACKFILL_CHUNK)
                if result is None:
                    break
                count, pending = result
                rows += count
                chunks += 1
                log.debug("feed backfill chunk name=%s rows=%s pending=%s", name, count, pending)
                if not pending:
                    log.info(
                        "feed backfill finished name=%s rows=%s chunks=%s seconds=%.3f",
                        name,
                        rows,
                        chunks,
                        time.monotonic() - started,
                    )
                    return True
        log.info("feed backfill stopped name=%s: registration removed or replaced", name)
        return False

    async def _wait_for_transactions(self, conn: Conn, name: str, generation: UUID) -> bool:
        # Registration has committed. Every transaction that could have read the old subscription
        # set is either finished or owns one of these locks. Capture once: later transactions see
        # the registration and must not extend this wait. Autocommit releases our own transaction
        # between polls. A resumer captures afresh; no persisted transaction IDs are needed.
        blockers = await self._backfill_blockers(conn)
        transactions = [row[0] for row in blockers]
        warn_at = time.monotonic() + _BACKFILL_WARN_S
        while blockers:
            # An obsolete consumer need not wait for an unrelated old transaction to finish.
            registration = await (
                await conn.execute(
                    "SELECT generation FROM fronta.subscriptions WHERE name = %s", (name,)
                )
            ).fetchone()
            if registration is None or registration[0] != generation:
                return False
            if time.monotonic() >= warn_at:
                for vxid, pid, user, application, age in blockers:
                    log.warning(
                        "feed backfill waiting name=%s virtualxid=%s pid=%s user=%s "
                        "application=%s transaction_age=%s; finish this transaction before "
                        "awaiting the subscription (including this process's own batches)",
                        name,
                        vxid,
                        pid,
                        user,
                        application,
                        age,
                    )
                warn_at = time.monotonic() + _BACKFILL_WARN_S
            await asyncio.sleep(_BACKFILL_POLL_S)
            blockers = await self._backfill_blockers(conn, transactions)
        return True

    async def _backfill_blockers(
        self, conn: Conn, transactions: list[str] | None = None
    ) -> list[tuple[str, int, str | None, str | None, timedelta | None]]:
        """Capture owned virtual IDs, or inspect the remaining locks of a fixed captured set."""
        # Virtual IDs exist before snapshots/real XIDs and survive idle-in-transaction. Unlike
        # activity timestamps they need neither monitoring privileges nor track_activities.
        # pg_locks.database is NULL for virtual IDs: activity's public pid/datname scope the DB.
        # The other activity columns are diagnostics only and may be hidden or disabled.
        return await (
            await conn.execute(
                "SELECT l.virtualxid, l.pid, a.usename, a.application_name, "
                "clock_timestamp() - a.xact_start FROM pg_locks l "
                "JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.locktype = 'virtualxid' AND l.mode = 'ExclusiveLock' AND l.granted "
                "AND l.pid <> pg_backend_pid() AND a.datname = current_database() "
                "AND (%s::text[] IS NULL OR l.virtualxid = ANY(%s::text[]))",
                (transactions, transactions),
            )
        ).fetchall()

    async def _backfill_chunk(
        self, conn: Conn, name: str, generation: UUID, limit: int
    ) -> tuple[int, bool] | None:
        """Commit events and progress together; None means the registration was removed/replaced."""
        async with conn.transaction():
            row = await (
                await conn.execute(
                    "SELECT generation, types, backfill FROM fronta.subscriptions "
                    "WHERE name = %s FOR NO KEY UPDATE",
                    (name,),
                )
            ).fetchone()
            # Validate identity even when the replacement's backfill has already finished.
            if row is None or row[0] != generation:
                return None
            if row[2] is None:
                return 0, False
            _, types, marker = row
            pending = marker["pending"]
            count = 0
            if pending:
                state = min(pending)
                after = pending[state]
                inserted = await (
                    await conn.execute(
                        _BACKFILL.format(state=_in_state(state)),
                        {
                            "name": name,
                            "state": state,
                            "after": after,
                            "types": types,
                            "since": None
                            if state in (State.QUEUED, State.RUNNING)
                            else marker["since"],
                            "limit": limit,
                        },
                    )
                ).fetchone()
                assert inserted is not None  # noqa: S101  # aggregate always returns a row
                count, last_id = inserted
                if count < limit:
                    del pending[state]
                else:
                    pending[state] = last_id
            await conn.execute(
                "UPDATE fronta.subscriptions SET backfill = %s::jsonb WHERE name = %s",
                (json.dumps(marker) if pending else None, name),
            )
            return count, bool(pending)

    async def next_events(
        self, conn: Connection, name: str, generation: UUID, limit: int
    ) -> list[TaskEvent] | None:
        if conn.autocommit:
            await conn.set_autocommit(False)  # from here on, each delivery is one transaction
        # Notices are level-triggered hints: discard the backlog before checking rows.
        async with contextlib.aclosing(conn.notifies(timeout=0)) as pending:
            async for _ in pending:
                pass
        registration = await (
            await conn.execute(
                "SELECT generation FROM fronta.subscriptions WHERE name = %s FOR KEY SHARE", (name,)
            )
        ).fetchone()
        if registration is None or registration[0] != generation:
            return None
        rows = await (
            await conn.execute(
                "SELECT seq, task_id, type, state, attempt, reason FROM fronta.events "
                "WHERE subscription = %s ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED",
                (name, limit),
            )
        ).fetchall()
        if rows:
            conn.answer_limit_s = None  # until the application ends this batch
        else:
            await conn.rollback()
        return [
            TaskEvent(seq, task_id, typ, State(state), attempt, _reason(reason))
            for seq, task_id, typ, state, attempt, reason in rows
        ]

    async def wait_for_events(self, conn: Conn, timeout_s: float) -> None:
        async with contextlib.aclosing(conn.notifies(timeout=timeout_s, stop_after=1)) as notices:
            async for _ in notices:
                break

    async def ack(self, conn: Connection, name: str, seqs: list[int]) -> None:
        conn.answer_limit_s = self._answer_limit_s
        await _require_transaction(conn)
        await conn.execute(
            "DELETE FROM fronta.events WHERE subscription = %s AND seq = ANY(%s)",
            (name, seqs),
        )
        await conn.commit()

    async def rollback(self, conn: Connection) -> None:
        conn.answer_limit_s = self._answer_limit_s
        await conn.rollback()

    async def unregister(self, conn: Conn, name: str) -> None:
        await conn.execute("SELECT fronta.unregister(%s)", (name,))
