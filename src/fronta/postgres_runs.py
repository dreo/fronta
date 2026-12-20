"""Workflow runs on PostgreSQL. The SQL is in `runs.sql`."""

from __future__ import annotations

import contextlib
import json
from typing import TYPE_CHECKING, Any

from psycopg import errors, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row

from fronta.errors import NotRequeueable, TaskNotFound
from fronta.model import Reason, RunDetail, RunEvent, RunRow, State, WorkflowStats

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from datetime import datetime

    import psycopg

type Conn = psycopg.AsyncConnection[Any]

_COLUMNS = sql.SQL(
    "id, workflow, key, state, cancelled_at, failures, error, not_before, created_at, updated_at"
)
# One statement creates the run or locks it, waits for its last holder and sees what that one wrote.
_OPEN = sql.SQL("""
INSERT INTO fronta.runs (workflow, key) VALUES (%(workflow)s, %(key)s)
ON CONFLICT (workflow, key) DO UPDATE SET updated_at = now() RETURNING {columns}
""").format(columns=_COLUMNS)
_LOCK = sql.SQL("""
WITH locked AS (SELECT {columns} FROM fronta.runs WHERE id = %(id)s FOR UPDATE)
SELECT *, clock_timestamp() AS now FROM locked  -- the time after the wait
""").format(columns=_COLUMNS)
_NEXT = sql.SQL("SELECT {columns} FROM fronta.next_run(%(workflow)s, %(after)s)").format(
    columns=_COLUMNS
)
_LIST = sql.SQL("SELECT {columns} FROM fronta.runs {where} ORDER BY id DESC LIMIT %(limit)s")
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

    async def cancel_run(self, conn: Conn, run: RunRow) -> list[int]:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute("SELECT * FROM fronta.cancel_run(%s, %s)", (run.workflow, run.id))
            return [row[0] for row in await cur.fetchall()]

    async def retry(  # every argument is a distinct input of the retry
        self,
        conn: Conn,
        run: RunRow,
        task_id: int,
        *,
        finished_at: datetime | None,
        delay_s: float,
    ) -> str | None:
        duplicate = f"task {task_id} has an active duplicate"
        async with conn.cursor(row_factory=tuple_row) as cur:
            try:
                await cur.execute(
                    "SELECT * FROM fronta.retry(%s, %s, %s, %s, %s)",
                    (run.workflow, run.id, task_id, finished_at, delay_s),
                )
            except errors.UniqueViolation as exc:  # it came in this moment; nothing commits
                raise NotRequeueable(duplicate) from exc
            row = await cur.fetchone()
        assert row is not None  # noqa: S101  # it always answers
        outcome, task_type = row
        if outcome == "duplicate":
            raise NotRequeueable(duplicate)
        if outcome == "missing":
            msg = f"run {run.key!r} has no task {task_id}, or it was purged"
            raise TaskNotFound(msg)
        if outcome == State.SUCCEEDED:
            msg = f"task {task_id} has succeeded; only failed or cancelled tasks can run again"
            raise NotRequeueable(msg)
        return str(task_type) if outcome == State.QUEUED else None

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
