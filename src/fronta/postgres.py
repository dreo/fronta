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
import re
import time
from importlib import resources
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, TypedDict
from uuid import uuid4

import psycopg
from psycopg import sql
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
    UnknownTaskType,
)
from fronta.hints import CHANNELS, Hints
from fronta.model import (
    Applied,
    Completion,
    Executor,
    Hint,
    Reason,
    State,
    TaskEvent,
    TaskRow,
    TaskSummary,
    TaskTypeRow,
)
from fronta.silence import AnswerLimit

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable
    from datetime import timedelta
    from uuid import UUID

    from fronta.config import Settings
    from fronta.model import NewTask, TaskFilter, TaskTypeSpec

log = logging.getLogger(__name__)

type Conn = psycopg.AsyncConnection[Any]
"""Any connection. SQL that runs on a caller's connection must set its own row factory; Fronta's
own connections return tuples."""

SCHEMA_VERSION = 3
"""Raise it with every change of `schema.sql` or the claim function. Clients require exactly it."""

_OTHER_SCHEMA = (
    "install the Fronta release that matches the database, or stop all clients, drop the schema"
    " `fronta` with all its tasks and run `fronta db init`"
)
"""There is no migration."""

_LISTEN_RETRY_S = 1.0
_BACKFILL_CHUNK = 5_000
_BACKFILL_POLL_S = 0.25
_BACKFILL_WARN_S = 5.0


class Backfill(TypedDict):
    since: str | None
    pending: dict[str, int]


_TASK_COLUMNS = (
    "id", "type", "state", "reason", "priority", "key", "concurrency_key", "input", "result",
    "error", "progress", "attempt", "max_attempts", "token", "lease_until", "worker",
    "cancel_requested_at", "created_at", "run_at", "started_at", "finished_at", "metadata",
)  # fmt: skip

_SUMMARY_COLUMNS = (
    "id", "type", "state", "reason", "priority", "key", "concurrency_key", "attempt",
    "max_attempts", "worker", "cancel_requested_at", "created_at", "run_at", "started_at",
    "finished_at",
)  # fmt: skip

_TASK_TYPE_COLUMNS = (
    "name", "executor", "input_schema", "output_schema", "max_concurrency",
    "max_concurrency_per_key", "fingerprint", "updated_at", "paused",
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
INSERT INTO fronta.tasks (type, state, priority, key, concurrency_key, input, max_attempts, run_at,
    metadata)
VALUES (%(type)s, 'queued', %(priority)s, %(key)s, %(concurrency_key)s, %(input)s::jsonb,
    %(max_attempts)s, coalesce(%(run_at)s, now()), %(metadata)s::jsonb)
ON CONFLICT (type, key) WHERE key IS NOT NULL AND state IN ('queued', 'running') DO NOTHING
RETURNING id, type, state, attempt, reason
""")
_ENQUEUE = _with_events(_INSERT, "id")
_ENQUEUE_AND_NOTIFY = _with_events(  # one statement: both or nothing, also in autocommit mode
    _INSERT, "id, pg_notify('fronta_wake', type), pg_notify('fronta_feed', 'queued')"
)

_FIND_ACTIVE_BY_KEY = sql.SQL("""
SELECT id FROM fronta.tasks
WHERE type = %(type)s AND key = %(key)s AND state IN ('queued', 'running')
""")

# Shared by the server-side claim function and the benchmark EXPLAINs.
_CANDIDATE = sql.SQL(resources.files("fronta").joinpath("claim_candidate.sql").read_text())
_CLAIM = sql.SQL("""
SELECT {cols} FROM fronta.claim(
    %(types)s::text[], %(worker)s::text, %(lease_s)s::float8, %(deadline_s)s::float8,
    %(count)s::integer, %(token)s::uuid)
""").format(cols=_columns(_TASK_COLUMNS))


def _completion_statement(outcomes: str) -> sql.Composed:
    return sql.SQL(resources.files("fronta").joinpath("complete.sql").read_text()).format(
        outcomes=sql.SQL(outcomes),
        backoff=sql.SQL(_BACKOFF),
        published=sql.SQL(_PUBLISHED),
    )


_COMPLETE = _completion_statement("""
    SELECT * FROM unnest(%(ids)s::bigint[], %(tokens)s::uuid[], %(kinds)s::text[],
        %(reasons)s::text[], %(data)s::text[]) AS c(id, token, kind, reason, data)
""")
_AWAIT_CLAIM = "SELECT pg_advisory_xact_lock(hashtextextended(%(token)s::text, 0))"
_RELEASE_CLAIM = _completion_statement("""
    SELECT id, token, 'release' AS kind, NULL AS reason, NULL AS data FROM fronta.tasks
    WHERE token = %(token)s AND state = 'running'
""")
_REAP = _completion_statement("""
    SELECT id, token, 'fail' AS kind, 'worker_lost' AS reason, jsonb_build_object('message',
        'worker ' || worker || ' did not renew its lease; perhaps the handler ran')::text AS data
    FROM fronta.tasks WHERE state = 'running' AND lease_until < now()
    ORDER BY lease_until LIMIT %(limit)s FOR UPDATE SKIP LOCKED
""")


# The row is locked first: an UPDATE evaluates its new values before it waits for a row lock, so
# a heartbeat blocked behind another writer would otherwise carry a stamp from before the wait.
_RENEW = sql.SQL("""
WITH renewals AS (
    SELECT * FROM unnest(%(ids)s::bigint[], %(tokens)s::uuid[]) AS r(id, token)
), locked AS (
    SELECT t.id, t.token FROM fronta.tasks t JOIN renewals r ON t.id = r.id
    WHERE t.token = r.token ORDER BY t.id FOR UPDATE OF t
)
UPDATE fronta.tasks t
SET lease_until = clock_timestamp() + make_interval(secs => %(lease_s)s)
FROM locked WHERE t.id = locked.id AND t.token = locked.token
RETURNING t.id, t.token, t.cancel_requested_at IS NOT NULL
""")

_PROGRESS = sql.SQL("""
UPDATE fronta.tasks SET progress = %(progress)s::jsonb
WHERE id = %(id)s AND token = %(token)s
RETURNING id
""")

_REQUEST_CANCEL: sql.SQL | sql.Composed = sql.SQL("""
UPDATE fronta.tasks
SET cancel_requested_at = coalesce(cancel_requested_at, now()),
    state = CASE WHEN state = 'queued' THEN 'cancelled' ELSE state END,
    reason = CASE WHEN state = 'queued' THEN 'cancelled' ELSE reason END,
    finished_at = CASE WHEN state = 'queued' THEN now() ELSE finished_at END
WHERE id = %(id)s AND state IN ('queued', 'running')
RETURNING id, type, state, attempt, reason
""")
_REQUEST_CANCEL = _with_events(_REQUEST_CANCEL, "state", where=" WHERE a.state = 'cancelled'")

_REQUEUE = _with_events(
    sql.SQL("""
UPDATE fronta.tasks SET state = 'queued', reason = NULL, run_at = now(),
    max_attempts = attempt + 1, cancel_requested_at = NULL, finished_at = NULL
WHERE id = %(id)s AND state IN ('failed', 'cancelled')
RETURNING id, type, state, attempt, reason
"""),
    "type",
)

_STATS = sql.SQL("""
SELECT jsonb_build_object(
    'types', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.type) FROM (
        SELECT ty.name AS type,
            count(t.id) FILTER (WHERE t.state='queued' AND t.run_at <= now()) AS queued_due,
            count(t.id) FILTER (WHERE t.state='queued' AND t.run_at > now()) AS queued_scheduled,
            count(t.id) FILTER (WHERE t.state='running') AS running,
            extract(epoch FROM now() - min(t.run_at) FILTER (
                WHERE t.state='queued' AND t.run_at <= now())) AS oldest_due_age_s
        FROM fronta.task_types ty LEFT JOIN fronta.tasks t
            ON t.type=ty.name AND t.state IN ('queued','running') GROUP BY ty.name
    ) x), '[]'::jsonb),
    'subscriptions', coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.name) FROM (
        SELECT s.name, count(e.seq) AS backlog,
            s.backfill IS NOT NULL AS backfill_pending,
            extract(epoch FROM now()-min(e.created_at)) AS oldest_event_age_s
        FROM fronta.subscriptions s LEFT JOIN fronta.events e ON e.subscription=s.name
        GROUP BY s.name
    ) x), '[]'::jsonb))
""")

_BACKFILL = sql.SQL("""
WITH ins AS (
    INSERT INTO fronta.events (subscription, task_id, type, state, attempt, reason)
    SELECT %(name)s, t.id, t.type, t.state, t.attempt,
        CASE WHEN t.state <> 'running' THEN t.reason END
    FROM fronta.tasks t
    WHERE t.state = %(state)s AND t.id > %(after)s
      AND (%(types)s::text[] IS NULL OR t.type = ANY(%(types)s::text[]))
      AND (%(since)s::timestamptz IS NULL OR t.finished_at >= %(since)s)
    ORDER BY t.id LIMIT %(limit)s RETURNING task_id)
SELECT count(*), max(task_id) FROM ins
""")

_PURGE_TASKS = sql.SQL("""
DELETE FROM fronta.tasks WHERE id IN (
    SELECT id FROM fronta.tasks
    WHERE state IN ('succeeded', 'failed', 'cancelled')
      AND finished_at < now() - make_interval(secs => %(retention_s)s)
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

_PUBLISH = sql.SQL("""
INSERT INTO fronta.task_types (name, executor, input_schema, output_schema,
    max_concurrency, max_concurrency_per_key, fingerprint, updated_at)
SELECT t.name, t.executor, t.input_schema::jsonb, t.output_schema::jsonb,
    t.max_concurrency, t.max_concurrency_per_key, t.fingerprint, now()
FROM unnest(%(name)s::text[], %(executor)s::text[], %(input_schema)s::text[],
    %(output_schema)s::text[], %(max_concurrency)s::integer[],
    %(max_concurrency_per_key)s::integer[], %(fingerprint)s::text[])
    AS t(name, executor, input_schema, output_schema, max_concurrency, max_concurrency_per_key,
        fingerprint)
ORDER BY t.name  -- one order of the row locks for all workers
ON CONFLICT (name) DO UPDATE SET
    executor = EXCLUDED.executor, input_schema = EXCLUDED.input_schema,
    output_schema = EXCLUDED.output_schema, max_concurrency = EXCLUDED.max_concurrency,
    max_concurrency_per_key = EXCLUDED.max_concurrency_per_key,
    fingerprint = EXCLUDED.fingerprint, updated_at = now()
RETURNING name,
    (SELECT t.fingerprint FROM fronta.task_types t WHERE t.name = fronta.task_types.name)
""")

_GET_TASK_TYPES = sql.SQL("SELECT {cols} FROM fronta.task_types ORDER BY name").format(
    cols=_columns(_TASK_TYPE_COLUMNS)
)
_GET_TASK_TYPE = sql.SQL("SELECT {cols} FROM fronta.task_types WHERE name = %(name)s").format(
    cols=_columns(_TASK_TYPE_COLUMNS)
)
_GET_TASK = sql.SQL("SELECT {cols} FROM fronta.tasks WHERE id = %(id)s").format(
    cols=_columns(_TASK_COLUMNS)
)
_LIST_TASKS = sql.SQL(
    "SELECT {cols} FROM fronta.tasks WHERE {conditions} ORDER BY id DESC LIMIT %(limit)s"
)


def _reason(value: str | None) -> Reason | None:
    return None if value is None else Reason(value)


def _task(rec: dict[str, Any]) -> TaskRow:
    return TaskRow(**{**rec, "state": State(rec["state"]), "reason": _reason(rec["reason"])})


def _summary(rec: dict[str, Any]) -> TaskSummary:
    return TaskSummary(**{**rec, "state": State(rec["state"]), "reason": _reason(rec["reason"])})


def _task_type(rec: dict[str, Any]) -> TaskTypeRow:
    return TaskTypeRow(**{**rec, "executor": Executor(rec["executor"])})


def _applied(records: list[tuple[int, str, str]]) -> list[Applied]:
    return [Applied(task_id, task_type, State(state)) for task_id, task_type, state in records]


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
    if conn.info.transaction_status is not TransactionStatus.INTRANS:
        msg = (
            "the transaction did not commit: a statement in it failed or ended it. Run a statement"
            " that may fail in a savepoint: `async with conn.transaction():`"
        )
        raise psycopg.errors.InFailedSqlTransaction(msg)


def candidate_sql() -> str:
    names = {
        "types": "p_types",
        "skip": "v_skip",
        "skip_keys": "v_skip_keys",
        "skip_types": "v_skip_types",
        "skip_key_types": "v_skip_key_types",
        "count": "(v_cap - cardinality(v_ids))",
    }
    return re.sub(r"%\((\w+)\)s", lambda match: names[match[1]], _CANDIDATE.as_string())


def schema_sql() -> str:
    ddl = resources.files("fronta").joinpath("schema.sql").read_text()
    function = resources.files("fronta").joinpath("claim.sql").read_text()
    function = function.replace("{candidate}", candidate_sql()).replace("{published}", _PUBLISHED)
    return (
        ddl.replace("{version}", str(SCHEMA_VERSION)).replace("{advice}", _OTHER_SCHEMA)
        + "\n"
        + function
        + "\n"
        "INSERT INTO fronta.meta (key, value) "
        f"VALUES ('schema_version', '{SCHEMA_VERSION}') "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;\n"
    )


async def init_schema(conn: Conn) -> None:
    try:
        async with conn.transaction():
            await conn.execute(sql.SQL(schema_sql()))
    except psycopg.errors.ObjectNotInPrerequisiteState as exc:  # raised by schema.sql itself
        raise ConfigurationError(exc.diag.message_primary or str(exc)) from exc


class _Connections(NamedTuple):
    short: AsyncConnectionPool[Any]
    long: AsyncConnectionPool[Any]
    reserved: AsyncConnectionPool[Any]
    hints: Hints


class PostgresStore:
    """`fronta.store.Store` on PostgreSQL. `tx` is a psycopg connection."""

    ERRORS: ClassVar[tuple[type[Exception], ...]] = (psycopg.Error,)
    TEMPORARY_ERRORS: ClassVar[tuple[type[Exception], ...]] = (
        psycopg.OperationalError,
        psycopg.InterfaceError,
    )

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._open: _Connections | None = None

    # ------------------------------------------------------------------ connections

    @property
    def _dsn(self) -> str:
        if not self.settings.dsn:  # libpq takes its own defaults for an empty one
            msg = "FRONTA_DSN is required to open a database connection"
            raise ConfigurationError(msg)
        return self.settings.dsn

    def _connection_kwargs(self, name: str, timeout_s: float | None = None) -> dict[str, Any]:
        """`name` shows in `pg_stat_activity`, so operators can tell the connections apart."""
        timeout = self.settings.statement_timeout_s if timeout_s is None else timeout_s
        return {
            "autocommit": True,
            "connect_timeout": max(1, math.ceil(self.settings.connect_timeout_s)),
            "options": (
                f"-c statement_timeout={max(1, math.ceil(timeout * 1000))}"
                " -c default_transaction_isolation=read\\ committed"
            ),
            "application_name": name,
        }

    def _pool(
        self, name: str, max_size: int, timeout_s: float | None = None
    ) -> AsyncConnectionPool[Any]:
        return AsyncConnectionPool(
            self._dsn,
            min_size=1,
            max_size=max_size,
            open=False,
            timeout=self.settings.connect_timeout_s,
            # The pause between two tries doubles until this time is over, then the next user starts
            # a new series. With the default (5 min), an outage of 20 s ends a lease of 30 s.
            reconnect_timeout=self.settings.connect_timeout_s,
            kwargs=self._connection_kwargs(name, timeout_s),
        )

    async def _connect(self, name: str) -> Conn:
        return await psycopg.AsyncConnection.connect(self._dsn, **self._connection_kwargs(name))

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
            # These two connect on first use: only workers renew leases, and an application that
            # never holds a transaction needs no connection for it.
            self._pool("fronta-transaction", settings.pool_size),
            self._pool("fronta-renewal", 1, settings.renew_timeout_s),
            Hints(self._dsn, self._connection_kwargs("fronta-hints", 5)),
        )

    async def close(self, *, immediate: bool = False) -> None:
        if self._open is None:
            return
        short, long, reserved, hints = self._open
        try:
            await hints.close(immediate=immediate)
        finally:
            self._open = None
            for pool in (reserved, long, short):
                await pool.close()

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
    async def short(self) -> AsyncIterator[Conn]:
        async with self._connections.short.connection() as conn:
            with AnswerLimit(conn, self._answer_limit_s):
                yield conn

    @contextlib.asynccontextmanager
    async def reserved(self, limit_s: float) -> AsyncIterator[Conn]:
        ends = time.monotonic() + limit_s
        pool = self._connections.reserved
        await pool.open()
        async with pool.connection(limit_s) as conn:
            with AnswerLimit(conn, ends - time.monotonic()):
                conn.prepare_threshold = None  # PREPARE is a second round trip in the same limit
                yield conn

    @contextlib.asynccontextmanager
    async def long(self) -> AsyncIterator[Conn]:
        """The time of the application has no limit, the begin and the end of the block have one."""
        pool = self._connections.long
        await pool.open()
        async with pool.connection() as conn:
            with AnswerLimit(conn, self._answer_limit_s) as limit:
                async with conn.transaction():
                    limit.stop()
                    try:
                        yield conn
                    finally:
                        limit.start()
                    await _require_transaction(conn)

    def join(self, conn: Any) -> Conn:  # noqa: ANN401  # the driver connection of the application
        if not isinstance(conn, psycopg.AsyncConnection):
            msg = (
                "bind() needs the psycopg AsyncConnection that runs your transaction, got "
                f"{type(conn).__module__}.{type(conn).__qualname__}"
            )
            raise TypeError(msg)
        return conn

    # ------------------------------------------------------------------ hints

    def wake(self, hints: Iterable[Hint]) -> None:
        if self._open is not None:  # closed after a commit: polling finds the rows
            self._open.hints.add(hints)

    async def listen(self, on_hint: Callable[[Hint], None]) -> None:
        kinds: dict[str, Literal["task", "cancel"]] = {
            CHANNELS["task"]: "task",
            CHANNELS["cancel"]: "cancel",
        }
        while True:
            try:
                async with await self._connect("fronta-listener") as conn:
                    for channel in kinds:
                        await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
                    log.info("listening for notifications")
                    while True:
                        async for notice in conn.notifies(timeout=self.settings.poll_interval_s):
                            on_hint(Hint(kinds[notice.channel], notice.payload))
            except (psycopg.Error, OSError) as exc:
                log.warning("listener lost the connection (%s); reconnecting", exc)
                await asyncio.sleep(_LISTEN_RETRY_S)

    # ------------------------------------------------------------------ tasks

    async def enqueue(self, conn: Conn, task: NewTask, *, notify: bool) -> int:
        params = {
            "type": task.type,
            "priority": task.priority,
            "key": task.key,
            "concurrency_key": task.concurrency_key,
            "input": task.input_json,
            "max_attempts": 1 + task.retries,
            "run_at": task.run_at,
            "metadata": task.metadata_json,
        }
        deadline = time.monotonic() + self.settings.statement_timeout_s
        cur = conn.cursor(row_factory=tuple_row)  # not the caller's: it may fail on our columns
        while True:
            try:
                await cur.execute(_ENQUEUE_AND_NOTIFY if notify else _ENQUEUE, params)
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
                return int(existing[0])
            # The conflicting row turned terminal between the two statements: insert again.
            if time.monotonic() > deadline:
                msg = f"enqueue of {task.type!r} with key {task.key!r} kept losing the dedupe race"
                raise TimeoutError(msg)

    async def claim(  # noqa: PLR0913  # every argument is a distinct input of the claim
        self,
        conn: Conn,
        types: list[str],
        worker: str,
        lease_s: float,
        count: int,
        *,
        token: UUID | None = None,
    ) -> list[TaskRow]:
        """Claim bounded, globally ordered candidates across accepted types, skipping busy rows."""
        params = {
            "types": types,
            "worker": worker,
            "lease_s": lease_s,
            "deadline_s": self.settings.poll_interval_s,
            "count": count,
            "token": token or uuid4(),
        }
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_CLAIM, params, binary=True)
            return [_task(rec) for rec in await cur.fetchall()]

    async def complete(self, conn: Conn, completions: list[Completion]) -> list[Applied]:
        if len(completions) > 256 or len({c.id for c in completions}) != len(completions):  # noqa: PLR2004
            msg = "completion batches require at most 256 distinct task ids"
            raise InvalidInput(msg)
        in_transaction = conn.info.transaction_status is TransactionStatus.INTRANS
        try:  # an error must not end the transaction of the caller
            async with conn.transaction() if in_transaction else contextlib.nullcontext():
                return await self._settle(conn, completions)
        except psycopg.DataError as exc:
            # The codec rejects what `jsonb` is known to refuse. This is the backstop for the rest.
            log.warning("completion batch refused (%s); writing its rows one by one", exc)
        applied: list[Applied] = []
        async with conn.transaction():  # all or nothing, so a lost connection repeats the batch
            for completion in sorted(completions, key=lambda c: c.id):  # the lock order of renewals
                try:
                    async with conn.transaction():
                        applied += await self._settle(conn, [completion])
                except psycopg.DataError as exc:
                    applied += await self._settle(conn, [_refused(completion, exc)])
        return applied

    async def _settle(self, conn: Conn, completions: list[Completion]) -> list[Applied]:
        params = {
            "ids": [c.id for c in completions],
            "tokens": [c.token for c in completions],
            "kinds": [c.kind for c in completions],
            "reasons": [c.reason for c in completions],
            "data": [c.data for c in completions],
        }
        return await self._end_attempts(conn, _COMPLETE, params)

    async def _end_attempts(
        self, conn: Conn, statement: sql.Composed, params: dict[str, Any]
    ) -> list[Applied]:
        cur = await conn.execute(statement, {**params, "backoff_s": self.settings.backoff_s})
        return _applied(await cur.fetchall())

    async def renew(
        self, conn: Conn, leases: list[tuple[int, UUID]], lease_s: float
    ) -> dict[tuple[int, UUID], bool]:
        params = {
            "ids": [i for i, _ in leases],
            "tokens": [t for _, t in leases],
            "lease_s": lease_s,
        }
        renewed = await (await conn.execute(_RENEW, params)).fetchall()
        return {(task_id, token): cancelled for task_id, token, cancelled in renewed}

    async def reap(self, conn: Conn, limit: int = 100) -> list[Applied]:
        return await self._end_attempts(conn, _REAP, {"limit": limit})

    async def release_claim(self, conn: Conn, token: UUID) -> list[Applied]:
        async with conn.transaction():
            # Two statements: the second one must see what the claim committed during the wait.
            await conn.execute(_AWAIT_CLAIM, {"token": token})
            return await self._end_attempts(conn, _RELEASE_CLAIM, {"token": token})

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
        raise NotRequeueable(
            f"task {task_id} is {task.state.value}; only failed or cancelled tasks can be requeued"
        )

    async def get_task(self, conn: Conn, task_id: int) -> TaskRow | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK, {"id": task_id})
            rec = await cur.fetchone()
            return None if rec is None else _task(rec)

    async def list_tasks(self, conn: Conn, flt: TaskFilter) -> list[TaskSummary]:
        conditions = [sql.SQL("TRUE")]
        params: dict[str, Any] = {"limit": flt.limit}
        if flt.type is not None:
            conditions.append(sql.SQL("type = %(type)s"))
            params["type"] = flt.type
        if flt.state is not None:
            conditions.append(sql.SQL("state = %(state)s"))
            params["state"] = flt.state.value
        if flt.key is not None:
            conditions.append(sql.SQL("key = %(key)s"))
            params["key"] = flt.key
        if flt.before is not None:
            conditions.append(sql.SQL("id < %(before)s"))
            params["before"] = flt.before
        query = _LIST_TASKS.format(
            cols=_columns(_SUMMARY_COLUMNS), conditions=sql.SQL(" AND ").join(conditions)
        )
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, params)
            return [_summary(rec) for rec in await cur.fetchall()]

    # ------------------------------------------------------------------ operation

    async def publish_types(self, conn: Conn, specs: list[TaskTypeSpec]) -> dict[str, str]:
        params = {
            "name": [s.name for s in specs],
            "executor": [s.executor.value for s in specs],
            "input_schema": [json.dumps(s.input_schema) for s in specs],
            "output_schema": [
                None if s.output_schema is None else json.dumps(s.output_schema) for s in specs
            ],
            "max_concurrency": [s.max_concurrency for s in specs],
            "max_concurrency_per_key": [s.max_concurrency_per_key for s in specs],
            "fingerprint": [s.fingerprint for s in specs],
        }
        published = await (await conn.execute(_PUBLISH, params)).fetchall()
        return {name: previous for name, previous in published if previous is not None}

    async def get_task_types(self, conn: Conn) -> list[TaskTypeRow]:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK_TYPES)
            return [_task_type(rec) for rec in await cur.fetchall()]

    async def get_task_type(self, conn: Conn, name: str) -> TaskTypeRow | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET_TASK_TYPE, {"name": name})
            rec = await cur.fetchone()
            return None if rec is None else _task_type(rec)

    async def set_paused(self, conn: Conn, task_type: str, paused: bool) -> None:
        cur = await conn.execute(
            "UPDATE fronta.task_types SET paused = %s WHERE name = %s", (paused, task_type)
        )
        if cur.rowcount == 0:
            raise UnknownTaskType(f"unknown task type {task_type!r}")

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
            await conn.execute("LISTEN fronta_feed")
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
                        _BACKFILL,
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
        self, conn: Conn, name: str, generation: UUID, limit: int
    ) -> list[TaskEvent] | None:
        with AnswerLimit(conn, self._answer_limit_s):
            return await self._next_events(conn, name, generation, limit)

    async def _next_events(
        self, conn: Conn, name: str, generation: UUID, limit: int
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
        if not rows:
            await conn.rollback()
        return [
            TaskEvent(seq, task_id, typ, State(state), attempt, _reason(reason))
            for seq, task_id, typ, state, attempt, reason in rows
        ]

    async def wait_for_events(self, conn: Conn, timeout_s: float) -> None:
        async with contextlib.aclosing(conn.notifies(timeout=timeout_s, stop_after=1)) as notices:
            async for _ in notices:
                break

    async def ack(self, conn: Conn, name: str, events: list[TaskEvent]) -> None:
        with AnswerLimit(conn, self._answer_limit_s):
            await _require_transaction(conn)
            await conn.execute(
                "DELETE FROM fronta.events WHERE subscription = %s AND seq = ANY(%s)",
                (name, [e.seq for e in events]),
            )
            await conn.commit()

    async def rollback(self, conn: Conn) -> None:
        with AnswerLimit(conn, self._answer_limit_s):
            await conn.rollback()

    async def unregister(self, conn: Conn, name: str) -> None:
        async with conn.transaction():
            # Publishers and deliveries lock this registration before writing/locking events.
            # Only this subscription is blocked; no old reader can insert after its deletion.
            await conn.execute("DELETE FROM fronta.subscriptions WHERE name = %s", (name,))
            await conn.execute("DELETE FROM fronta.events WHERE subscription = %s", (name,))
