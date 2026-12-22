"""Workflow runs on PostgreSQL. The SQL is in `runs.sql`."""

from __future__ import annotations

import contextlib
import json
import math
from typing import TYPE_CHECKING, Any

from psycopg import errors, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row

from fronta.model import Applied, Reason, RunDetail, RunEvent, RunRow, State, WorkflowStats
from fronta.store import not_of_run, retried

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from datetime import datetime
    from uuid import UUID

    import psycopg

    from fronta.config import Settings

type Conn = psycopg.AsyncConnection[Any]

_COLUMNS = sql.SQL(
    "id, workflow, key, state, cancelled_at, failures, error, not_before, created_at, updated_at"
)
# One statement creates the run or locks it, waits for its last holder and sees what that one wrote.
_OPEN = sql.SQL("""
INSERT INTO fronta.runs (workflow, key) VALUES (%(workflow)s, %(key)s)
ON CONFLICT (workflow, key) DO UPDATE SET updated_at = clock_timestamp() RETURNING {columns}
""").format(columns=_COLUMNS)
_LOCK = sql.SQL("""
WITH locked AS (SELECT {columns} FROM fronta.runs WHERE id = %(id)s FOR UPDATE)
SELECT *, clock_timestamp() AS now FROM locked  -- the time after the wait
""").format(columns=_COLUMNS)
_NEXT = sql.SQL("SELECT {columns} FROM fronta.next_run(%(workflow)s, %(after)s)").format(
    columns=_COLUMNS
)
_LIST = sql.SQL("SELECT {columns} FROM fronta.runs {where} ORDER BY id DESC LIMIT %(limit)s")
_BIGINT = range(-(2**63), 2**63)
_NO_COMMIT = (TransactionStatus.IDLE, TransactionStatus.INERROR, TransactionStatus.UNKNOWN)
_PENDING = "SELECT task_id FROM fronta.pending_cancels WHERE xid = pg_current_xact_id_if_assigned()"
_CANCELLING = f"""
SELECT t.id FROM fronta.tasks t
WHERE t.id = ANY(%s) AND (t.cancel_requested_at IS NOT NULL OR t.id IN ({_PENDING}))
"""  # noqa: S608  # constant text
_APPLY_CANCELS = "SELECT * FROM fronta.apply_cancels(%s::bigint[], %s::bigint[], %s::uuid[], %s)"
_GET = sql.SQL("""
SELECT {columns}, (
    SELECT count(*) FROM fronta.run_events e WHERE e.workflow = r.workflow AND e.run_id = r.id
) AS events, (
    SELECT coalesce(jsonb_object_agg(t.state, t.n), '{{}}') FROM (
        SELECT state, count(*) AS n FROM fronta.tasks WHERE run_id = r.id GROUP BY state) t
) AS tasks
FROM fronta.runs r WHERE id = %(id)s
""").format(columns=_COLUMNS)


def _event(record: tuple[Any, ...]) -> RunEvent:
    id, type, state, reason, attempt, finished_at, *values = record
    input, result, error = (json.loads(text or "null") for text in values)
    known = None if reason is None else Reason(reason)
    return RunEvent(id, type, State(state), known, attempt, finished_at, input, result, error)


class PostgresRuns:
    """The run operations of `fronta.store.Store`."""

    settings: Settings

    @contextlib.asynccontextmanager
    async def atomic(self, conn: Conn) -> AsyncIterator[None]:
        if not conn.autocommit and conn.info.transaction_status is TransactionStatus.IDLE:
            # The transaction of the application begins here. Else the block below would be all of
            # it and commit at its end.
            await conn.execute("SELECT 1")
        async with conn.transaction():
            yield

    async def open_run(self, conn: Conn, workflow: str, key: str) -> RunRow:
        (run,) = await self._runs(conn, _OPEN, {"workflow": workflow, "key": key})
        return run

    async def lock_run(self, conn: Conn, run_id: int) -> tuple[RunRow, datetime] | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            rec = await (await cur.execute(_LOCK, {"id": run_id})).fetchone()
        if rec is None:
            return None
        now = rec.pop("now")
        return RunRow(**rec), now

    async def next_run(self, conn: Conn, workflow: str, after: int) -> RunRow | None:
        runs = await self._runs(conn, _NEXT, {"workflow": workflow, "after": after})
        return runs[0] if runs else None

    async def _runs(self, conn: Conn, query: sql.Composed, params: dict[str, Any]) -> list[RunRow]:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, params)
            return [RunRow(**rec) for rec in await cur.fetchall()]

    async def has_events(self, conn: Conn, workflow: str) -> bool:
        query = "SELECT 1 FROM fronta.run_events WHERE workflow = %s LIMIT 1"
        return await (await conn.execute(query, (workflow,))).fetchone() is not None

    async def run_events(
        self, conn: Conn, run: RunRow, limit: int, max_bytes: int
    ) -> tuple[list[int], list[RunEvent]]:
        cur = await conn.execute(
            "SELECT * FROM fronta.undelivered(%s, %s, %s, %s)",
            (run.workflow, run.id, limit, max_bytes),
        )
        rows = await cur.fetchall()
        return [row[0] for row in rows], [_event(row[1:]) for row in rows if row[2] is not None]

    async def save_run(
        self,
        conn: Conn,
        run: RunRow,
        state_json: str | None,
        seqs: list[int],
    ) -> None:
        await conn.execute(
            "SELECT fronta.save_run(%s, %s, %s::jsonb, %s::bigint[])",
            (run.workflow, run.id, state_json, seqs),
        )

    async def fail_run(self, conn: Conn, run: RunRow, seqs: list[int], error_json: str) -> float:
        params = (run.id, run.failures, seqs, error_json)
        cur = await conn.execute("SELECT fronta.fail_run(%s, %s, %s::bigint[], %s::jsonb)", params)
        row = await cur.fetchone()
        assert row is not None  # noqa: S101  # it always answers
        return float(row[0])

    async def record_cancel(self, conn: Conn, run: RunRow, task_id: int) -> bool:
        if task_id not in _BIGINT:
            raise not_of_run(run, task_id)
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute("SELECT fronta.record_cancel(%s, %s)", (run.id, task_id))
            row = await cur.fetchone()
        assert row is not None  # noqa: S101  # it always answers
        if row[0] is None:
            raise not_of_run(run, task_id)
        return bool(row[0])

    async def close_run(self, conn: Conn, run: RunRow) -> None:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute("SELECT fronta.close_run(%s, %s)", (run.workflow, run.id))

    async def pending_cancels(self, conn: Conn) -> set[int]:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_PENDING)
            return {task_id for (task_id,) in await cur.fetchall()}

    async def cancelling(self, conn: Conn, ids: list[int]) -> set[int]:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_CANCELLING, (ids,))
            return {task_id for (task_id,) in await cur.fetchall()}

    async def apply_cancels(
        self, conn: Conn, ids: list[int] | None, asked: list[tuple[int, UUID]]
    ) -> tuple[list[Applied], set[int]]:
        if ids is None and conn.info.transaction_status in _NO_COMMIT:
            return [], set()  # nothing of the transaction can commit, and the commit says why
        hold_ms = max(1, math.ceil(self.settings.statement_timeout_s * 1000))
        ids = None if ids is None else [i for i in ids if i in _BIGINT]  # no other id exists
        params = (ids, [i for i, _ in asked], [t for _, t in asked], hold_ms)
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_APPLY_CANCELS, params)
            rows = await cur.fetchall()
        applied = [
            Applied(id, type, State(state), limit, workflow, run_id=run_id)
            for id, type, state, limit, workflow, run_id, stale in rows
            if not stale
        ]
        return applied, {id for id, *_, stale in rows if stale}

    async def retry(  # every argument is a distinct input of the retry
        self,
        conn: Conn,
        run: RunRow,
        task_id: int,
        *,
        finished_at: datetime | None,
        delay_s: float,
    ) -> str | None:
        if task_id not in _BIGINT:
            return retried(run, task_id, "missing", None)
        async with conn.cursor(row_factory=tuple_row) as cur:
            try:
                await cur.execute(
                    "SELECT * FROM fronta.retry(%s, %s, %s, %s, %s)",
                    (run.workflow, run.id, task_id, finished_at, delay_s),
                )
                row = await cur.fetchone()
            except errors.UniqueViolation:  # it came in this moment; nothing commits
                row = ("duplicate", None)
        assert row is not None  # noqa: S101  # it always answers
        return retried(run, task_id, *row)

    async def list_runs(
        self,
        conn: Conn,
        workflow: str | None,
        key: str | None,
        before: int | None,
        limit: int,
    ) -> list[RunRow]:
        params = {"workflow": workflow, "key": key, "before": before, "limit": limit}
        conditions = [
            sql.SQL(text)
            for text, value in (
                ("workflow = %(workflow)s", workflow),
                ("key = %(key)s", key),
                ("id < %(before)s", before),
            )
            if value is not None
        ]
        where = sql.SQL("WHERE {}").format(sql.SQL(" AND ").join(conditions))
        query = _LIST.format(columns=_COLUMNS, where=where if conditions else sql.SQL(""))
        return await self._runs(conn, query, params)

    async def get_run(self, conn: Conn, run_id: int) -> RunDetail | None:
        async with conn.cursor(row_factory=dict_row) as cur:
            rec = await (await cur.execute(_GET, {"id": run_id})).fetchone()
        if rec is None:
            return None
        tasks, events = rec.pop("tasks"), rec.pop("events")
        return RunDetail(RunRow(**rec), events, {s: tasks[s] for s in State if s in tasks})

    async def workflow_backlog(self, conn: Conn, types: list[str]) -> list[WorkflowStats]:
        cur = await conn.execute("SELECT * FROM fronta.workflow_backlog(%s::text[])", (types,))
        return [WorkflowStats(*row) for row in await cur.fetchall()]

    async def purge_runs(
        self,
        conn: Conn,
        retention_s: float,
        run_retention_s: float,
        batch: int,
    ) -> int:
        cur = await conn.execute(
            "SELECT fronta.purge_runs(%s, %s, %s)", (retention_s, run_retention_s, batch)
        )
        row = await cur.fetchone()
        assert row is not None  # noqa: S101  # an aggregate
        return int(row[0])
