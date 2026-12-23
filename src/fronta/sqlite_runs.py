"""Workflow runs on SQLite.

A run has no lock of its own here: who writes has the one write lock of the file. `client.run` takes
it when it opens the run. Workflow code of a worker must not do this: while it runs, no task could
end and no lease could be renewed. So its transaction begins with its first write. If somebody has
changed the run since it was read, `RunChanged` says so, and the same code is called again with the
new values.

In one client, two calls for one run never happen at the same time: one of them would be in vain.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import time
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any, NamedTuple
from weakref import WeakValueDictionary

from fronta import codec
from fronta import sqlite_queue as queue
from fronta.cleanup import finish_cleanup
from fronta.model import Applied, Reason, RunDetail, RunEvent, RunRow, State, WorkflowStats
from fronta.sqlite_file import Bound, Open, row_id
from fronta.store import RunChanged, not_of_run, retried

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
    from contextlib import AbstractAsyncContextManager
    from uuid import UUID

    from fronta.config import Settings
    from fronta.sqlite_file import Connection, Handle, Params, Run

_VAIN_CALLS = 3
"""After so many calls in a row that `client.run` or another process made void, the next one takes
the write lock first. So a run that others change all the time goes on too."""

_COLUMNS = (
    "id, workflow, key, state, cancelled_at, failures, error, not_before, created_at, updated_at"
)
_OPEN = """
INSERT INTO fronta_runs (workflow, key, created_at, updated_at) VALUES (:workflow, :key, :now, :now)
ON CONFLICT (workflow, key) DO UPDATE SET updated_at = excluded.updated_at
RETURNING id, state, cancelled_at, failures, error, not_before, created_at, updated_at
"""
# One index step for each run with news. CROSS JOIN keeps this order, so the search ends with the
# first run that fits.
_NEXT = """
WITH RECURSIVE news(id) AS (
    SELECT min(run_id) FROM fronta_run_events WHERE workflow = :workflow AND run_id > :after
    UNION ALL
    SELECT (SELECT min(run_id) FROM fronta_run_events WHERE workflow = :workflow AND run_id > n.id)
    FROM news n WHERE n.id IS NOT NULL)
SELECT r.id FROM news CROSS JOIN fronta_runs r ON r.id = news.id
WHERE (r.not_before IS NULL OR r.not_before <= :now)
    AND r.id NOT IN (SELECT value FROM json_each(:taken))
LIMIT 1
"""
_EVENTS = """
SELECT e.seq, e.task_id, t.type, t.state, t.reason, t.attempt, t.finished_at, t.input, t.result,
    iif(t.state <> 'succeeded', t.error, NULL)
FROM fronta_run_events e LEFT JOIN fronta_tasks t ON t.id = e.task_id
WHERE e.workflow = ? AND e.run_id = ? ORDER BY e.seq LIMIT ?
"""
_DELIVERED = "FROM fronta_run_events WHERE seq IN (SELECT value FROM json_each(:seqs))"
_COUNT_EVENTS = f"SELECT count(*) {_DELIVERED}"
_FAIL = f"""
UPDATE fronta_runs SET failures = failures + 1, error = :error, updated_at = :now,
    not_before = :now + :pause
WHERE id = :run AND failures = :failures AND (:seqs = '[]' OR ({_COUNT_EVENTS}) > 0)
"""  # noqa: S608  # constant text
_RECORD = "INSERT INTO fronta_pending_cancels (task_id) VALUES (:id) ON CONFLICT DO NOTHING"
_RECORD_ALL = """
INSERT INTO fronta_pending_cancels (task_id)
SELECT id FROM fronta_tasks WHERE run_id = :run AND state IN ('queued', 'running')
ON CONFLICT DO NOTHING
"""
_PENDING = "SELECT task_id FROM fronta_pending_cancels"
_CANCELLING = f"""
SELECT id FROM fronta_tasks WHERE id IN (SELECT value FROM json_each(?))
    AND (cancel_requested_at IS NOT NULL OR id IN ({_PENDING}))
"""  # noqa: S608  # constant text
_CANCEL = """
UPDATE fronta_tasks SET cancel_requested_at = coalesce(cancel_requested_at, :now),
    state = iif(state = 'queued', 'cancelled', state),
    reason = iif(state = 'queued', 'cancelled', reason),
    finished_at = iif(state = 'queued', :now, finished_at)
WHERE id = :id AND state IN ('queued', 'running') RETURNING type, state, workflow, run_id, limit_key
"""
_NO_OPEN_TASKS = """
NOT EXISTS (SELECT 1 FROM fronta_tasks t WHERE t.run_id = r.id AND t.state IN ('queued', 'running'))
"""
_CLOSED = f"""
SELECT r.id FROM fronta_runs r WHERE r.cancelled_at < :closed AND {_NO_OPEN_TASKS}
ORDER BY r.cancelled_at LIMIT :batch
"""  # noqa: S608  # constant text
# The id ends the search: a younger run cannot be idle for long enough.
_IDLE = f"""
SELECT r.id FROM fronta_runs r WHERE r.cancelled_at IS NULL AND r.updated_at < :idle
    AND r.id < coalesce((SELECT y.id FROM fronta_runs y WHERE y.created_at >= :idle
        ORDER BY y.id LIMIT 1), 9223372036854775807)
    AND NOT EXISTS (SELECT 1 FROM fronta_run_events e
        WHERE e.workflow = r.workflow AND e.run_id = r.id)
    AND {_NO_OPEN_TASKS}
ORDER BY r.id LIMIT :batch
"""  # noqa: S608  # constant text


def _apply_cancels(
    ids: list[int] | None, asked: list[tuple[int, UUID]], db: sqlite3.Connection
) -> tuple[list[Applied], set[int]]:
    """`Store.apply_cancels`. With one writer, nothing changes between a look and a write here.

    The trigger of the run events leaves out closed runs, so none has an event to delete.
    """
    if ids is None:
        ids = [task_id for (task_id,) in db.execute("SELECT task_id FROM fronta_pending_cancels")]
    stale = {
        task_id
        for task_id, token in asked
        if db.execute(
            "SELECT 1 FROM fronta_tasks WHERE id = ? AND token = ?", (task_id, str(token))
        ).fetchone()
        is None
    }
    values = {"now": time.time()}
    changed: list[tuple[Any, ...]] = [
        (task_id, *row)
        for task_id in sorted(set(ids))
        if (row := db.execute(_CANCEL, {**values, "id": row_id(task_id)}).fetchone())
    ]
    ended = [one for one in changed if one[2] == State.CANCELLED]
    limit_of = queue.limits_of(db, {task_type for _, task_type, *_ in ended})
    woken = queue.unpark(
        db, {(limit_of[t], key) for _, t, *_, key in ended if t in limit_of and key is not None}
    )
    db.execute("DELETE FROM fronta_pending_cancels")
    applied = []
    for task_id, task_type, state, workflow, run, _ in changed:
        is_ended = state == State.CANCELLED
        limit = limit_of.get(task_type) if is_ended else None
        told = workflow if is_ended else None
        applied.append(
            Applied(
                task_id,
                task_type,
                State(state),
                limit if limit in woken else None,
                told,
                run_id=run,
            )
        )
    return applied, stale


def _has_pending(db: sqlite3.Connection) -> bool:
    return db.execute(f"{_PENDING} LIMIT 1").fetchone() is not None


async def _directly(operation: Awaitable[None]) -> None:
    await operation


async def _read(tx: Open | Bound, sql: str, params: Params) -> list[Any]:
    """Without the write lock, which workflow code takes with its first write."""
    if isinstance(tx, Bound):
        return await tx.rows(sql, params)
    return await tx.read(lambda db: db.execute(sql, params).fetchall())


async def _write_time(tx: Open | Bound) -> float:
    """Now, after the wait for the lock."""
    if isinstance(tx, CodeTransaction):
        await tx.begin()
    return time.time()


def _time(value: float | None) -> Any:  # noqa: ANN401  # None only if the column permits it
    return None if value is None else datetime.fromtimestamp(value, UTC)


def _json(text: str | bytes | None) -> Any:  # noqa: ANN401
    return None if text is None else json.loads(text)


def _run(row: tuple[Any, ...]) -> RunRow:
    id, workflow, key, state, cancelled_at, failures, error, *times = row
    closed = _time(cancelled_at)
    return RunRow(
        id, workflow, key, _json(state), closed, failures, _json(error), *map(_time, times)
    )


def _event(row: tuple[Any, ...]) -> RunEvent:
    id, type, state, reason, attempt, finished_at, *values = row
    known = None if reason is None else Reason(reason)
    end, (input, result, error) = _time(finished_at), map(_json, values)
    return RunEvent(id, type, State(state), known, attempt, end, input, result, error)


class _Seen(NamedTuple):
    """What workflow code has read of its run."""

    id: int
    state: str
    cancelled_at: float | None


class CodeTransaction(Open):
    """The transaction of workflow code. It begins with its first write; reads come before it."""

    def __init__(
        self, reader: Connection, limit_s: float, begin: Callable[[], Awaitable[Connection]]
    ) -> None:
        self._reader, self._limit_s, self._begin = reader, limit_s, begin
        self._beginning = asyncio.Lock()  # the code can write in several tasks at once
        self._has_begun = self._has_ended = self._cancelled = False
        self.lock: asyncio.Lock | None = None  # of the run, in this client
        self.seen: _Seen | None = None
        self.seqs: list[int] = []  # the events that the code gets
        self.watched: list[int] = []  # tasks without a cancel request, see `cancelling`
        self.is_void = False
        self.is_vain = False  # void, and nobody else has delivered the events

    async def begin(self) -> None:
        """Take the write lock. After `RunChanged`, every write raises it."""
        async with self._beginning:
            if self._has_ended:
                msg = "the transaction has ended"
                raise RuntimeError(msg)
            if not self._has_begun:
                self._connection = await self._begin()
                self._has_ended = True  # until the check has an answer
                self.is_void = not await self._connection.call(self._is_current)
                self._has_begun, self._has_ended = True, False
        if self.is_void:
            raise RunChanged

    def _is_current(self, db: sqlite3.Connection) -> bool:
        if self.seen is None:
            return True
        id, *known = self.seen
        run = db.execute("SELECT state, cancelled_at FROM fronta_runs WHERE id = ?", (id,))
        is_same = (
            run.fetchone() == tuple(known)
            and not db.execute(
                "SELECT 1 FROM fronta_tasks WHERE id IN (SELECT value FROM json_each(?))"
                " AND cancel_requested_at IS NOT NULL",
                (json.dumps(self.watched),),
            ).fetchone()
        )
        (events,) = db.execute(_COUNT_EVENTS, {"seqs": json.dumps(self.seqs)}).fetchone()
        if is_same and events == len(self.seqs):
            return True
        self.is_vain = events == len(self.seqs)
        db.execute("ROLLBACK")  # nobody needs to wait until the code has ended
        return False

    async def end(self) -> None:
        async with self._beginning:
            self._has_ended = True

    async def commit(self) -> None:
        if self._has_begun:
            await super().read(lambda db: db.execute("COMMIT"))

    async def write[T](self, run: Run[T]) -> T:
        await self.begin()
        return await super().write(run)

    async def read[T](self, run: Run[T]) -> T:
        if not self._has_begun:
            return await self._reader.read(run, self._limit_s)
        await self.begin()
        return await super().read(run)

    async def execute(self, sql: str, params: Params = ()) -> Any:  # noqa: ANN401  # `Rows`
        await self.begin()
        return await super().execute(sql, params)


class SqliteRuns:
    """The run operations of `fronta.store.Store`.

    What `client.bind(conn).run()` needs consists of single statements: a connection of the
    application can have its own thread, where we cannot run a function.
    """

    def __init__(self) -> None:
        self._locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
        self._vain_calls: dict[int, int] = {}  # run -> how many in a row

    @contextlib.asynccontextmanager
    async def _code_transaction(
        self,
        settings: Settings,
        reader: Connection,
        locked: Callable[[], AbstractAsyncContextManager[Connection]],
        limit: asyncio.Timeout | None,
    ) -> AsyncIterator[CodeTransaction]:
        """`limit`: the time of the code alone. The wait for the write lock is not its fault."""
        hold_s = settings.lease_s / 3  # meanwhile, the renewals of all leases wait
        hold = asyncio.timeout(None)
        stack = contextlib.AsyncExitStack()
        clock = asyncio.get_running_loop().time

        async def begin() -> Connection:
            ends, began = None if limit is None else limit.when(), clock()
            if limit is not None and ends is not None:
                limit.reschedule(None)
            try:
                connection = await stack.enter_async_context(locked())
            finally:
                if limit is not None and ends is not None:
                    limit.reschedule(ends + clock() - began)
            hold.reschedule(clock() + hold_s)
            return connection

        tx = CodeTransaction(reader, settings.statement_timeout_s, begin)
        try:
            async with hold, stack:
                try:
                    yield tx
                finally:
                    await finish_cleanup(tx.end())
                hold.reschedule(None)  # nobody should have to doubt if the commit has happened
                await finish_cleanup(tx.commit())
        except Exception as exc:
            if tx.is_void:
                raise RunChanged from exc
            if hold.expired():
                msg = (
                    f"workflow code had the write lock of SQLite for over {hold_s:g} s (a third of"
                    " `lease_s`). It gets the lock with its first write, or at its begin if others"
                    f" have changed the run during each of its last {_VAIN_CALLS} calls"
                )
                raise TimeoutError(msg) from exc
            raise
        finally:
            self._count(tx)
            if tx.lock is not None:
                tx.lock.release()

    def _count(self, tx: CodeTransaction) -> None:
        if tx.seen is None:
            return
        calls = self._vain_calls.pop(tx.seen.id, 0)
        if tx.is_vain:
            if len(self._vain_calls) >= 1000:  # noqa: PLR2004
                self._vain_calls.clear()  # other processes have finished them
            self._vain_calls[tx.seen.id] = calls + 1

    @contextlib.asynccontextmanager
    async def atomic(self, tx: Open | Bound) -> AsyncIterator[None]:
        async def end(*statements: str) -> None:
            for statement in statements:
                await tx.execute(statement)

        finish = finish_cleanup
        if isinstance(tx, Bound):
            await tx.begin()
            if not tx.waits:  # then nothing can cancel it in the middle
                finish = _directly
        await tx.execute("SAVEPOINT fronta_run")
        try:
            yield
        except BaseException:
            with contextlib.suppress(sqlite3.Error):  # the first error has ended the transaction
                await finish(end("ROLLBACK TO fronta_run", "RELEASE fronta_run"))
            raise
        await finish(end("RELEASE fronta_run"))

    async def open_run(self, tx: Open | Bound, workflow: str, key: str) -> RunRow:
        values = {"workflow": workflow, "key": key, "now": time.time()}
        [(id, *more)] = await tx.rows(_OPEN, values)
        return _run((id, workflow, key, *more))

    async def lock_run(self, tx: Open, run_id: int) -> tuple[RunRow, datetime] | None:
        run = await self._lock(tx, run_id)
        return None if run is None else (run, datetime.now(UTC))

    async def next_run(self, tx: Open, workflow: str, after: int) -> RunRow | None:
        values = {"workflow": workflow, "now": time.time()}
        while True:
            taken = json.dumps([id for id, lock in self._locks.items() if lock.locked()])

            def find(db: sqlite3.Connection, taken: str = taken) -> int | None:
                for start in (after, 0):
                    row = db.execute(_NEXT, {**values, "after": start, "taken": taken}).fetchone()
                    if row is not None:
                        return int(row[0])
                return None

            run_id = await tx.read(find)
            if run_id is None:
                return None
            lock = self._locks.get(run_id)
            if lock is None or not lock.locked():  # in this moment
                run = await self._lock(tx, run_id)
                if run is not None:
                    return run

    async def _lock(self, tx: Open, run_id: int) -> RunRow | None:
        if isinstance(tx, CodeTransaction):
            lock = self._locks.setdefault(run_id, asyncio.Lock())
            await lock.acquire()
            tx.lock = lock
            if self._vain_calls.get(run_id, 0) >= _VAIN_CALLS:
                await tx.begin()
        query = f"SELECT {_COLUMNS} FROM fronta_runs WHERE id = ?"  # noqa: S608  # our own names
        row = await tx.read(lambda db: db.execute(query, (run_id,)).fetchone())
        if row is None:  # purged in this moment
            if isinstance(tx, CodeTransaction) and tx.lock is not None:
                tx.lock.release()
                tx.lock = None
            return None
        run = _run(row)
        if isinstance(tx, CodeTransaction):
            tx.seen = _Seen(run.id, state=row[3], cancelled_at=row[4])
        return run

    async def has_events(self, tx: Handle, workflow: str) -> bool:
        query = "SELECT 1 FROM fronta_run_events WHERE workflow = ? LIMIT 1"
        return await tx.read(lambda db: db.execute(query, (workflow,)).fetchone()) is not None

    async def run_events(
        self, tx: Open, run: RunRow, limit: int, max_bytes: int
    ) -> tuple[list[int], list[RunEvent]]:
        def read(db: sqlite3.Connection) -> list[tuple[Any, ...]]:
            rows: list[tuple[Any, ...]] = []
            size = 0
            with contextlib.closing(db.execute(_EVENTS, (run.workflow, run.id, limit))) as found:
                for row in found:
                    size += sum(codec.utf8_len(text) for text in row[7:] if text is not None)
                    if rows and size > max_bytes:
                        break
                    rows.append(row)
            return rows

        rows = await tx.read(read)
        seqs = [row[0] for row in rows]
        if isinstance(tx, CodeTransaction):
            tx.seqs = seqs
        return seqs, [_event(row[1:]) for row in rows if row[2] is not None]

    async def save_run(
        self, tx: Open | Bound, run: RunRow, state_json: str | None, seqs: list[int]
    ) -> None:
        if not seqs:
            await tx.rows("UPDATE fronta_runs SET state = ? WHERE id = ?", (state_json, run.id))
            return
        await tx.rows(f"DELETE {_DELIVERED}", {"seqs": json.dumps(seqs)})
        await tx.rows(
            "UPDATE fronta_runs SET state = coalesce(?, state), updated_at = ?, failures = 0,"
            " error = NULL, not_before = NULL WHERE id = ?",
            (state_json, time.time(), run.id),
        )

    async def fail_run(self, tx: Handle, run: RunRow, seqs: list[int], error_json: str) -> float:
        pause = min(60, 0.5 * 2 ** min(run.failures, 10))
        values = {
            "run": run.id,
            "failures": run.failures,
            "seqs": json.dumps(seqs),
            "error": error_json,
            "now": time.time(),
            "pause": pause,
        }
        return pause if await tx.write(lambda db: db.execute(_FAIL, values).rowcount) else 0

    async def record_cancel(self, tx: Open | Bound, run: RunRow, task_id: int) -> bool:
        values = {"id": row_id(task_id), "run": run.id}
        found = await tx.rows(
            "SELECT finished_at IS NULL FROM fronta_tasks WHERE id = :id AND run_id = :run", values
        )
        if not found:
            raise not_of_run(run, task_id)
        if found[0][0]:
            await tx.rows(_RECORD, values)
        return bool(found[0][0])

    async def close_run(self, tx: Open | Bound, run: RunRow) -> None:
        values = {"run": run.id, "workflow": run.workflow, "now": await _write_time(tx)}
        await tx.rows(
            "UPDATE fronta_runs SET cancelled_at = :now, error = NULL, failures = 0"
            " WHERE id = :run",
            values,
        )
        await tx.rows(
            "DELETE FROM fronta_run_events WHERE workflow = :workflow AND run_id = :run", values
        )
        await tx.rows(_RECORD_ALL, values)

    async def pending_cancels(self, tx: Open | Bound) -> set[int]:
        return {task_id for (task_id,) in await _read(tx, _PENDING, ())}

    async def cancelling(self, tx: Open | Bound, ids: list[int]) -> set[int]:
        found = {task_id for (task_id,) in await _read(tx, _CANCELLING, (json.dumps(ids),))}
        if isinstance(tx, CodeTransaction):  # other processes: its begin looks again
            tx.watched += [task_id for task_id in ids if task_id not in found]
        return found

    async def apply_cancels(
        self, tx: Handle, ids: list[int] | None, asked: list[tuple[int, UUID]]
    ) -> tuple[list[Applied], set[int]]:
        if ids is None and not asked and not await tx.read(_has_pending):
            return [], set()  # no write: on workflow code, it would wait for the lock
        return await tx.write(partial(_apply_cancels, ids, asked))

    async def retry(
        self,
        tx: Open | Bound,
        run: RunRow,
        task_id: int,
        *,
        finished_at: datetime | None,
        delay_s: float,
    ) -> str | None:
        values = {"id": row_id(task_id), "run": run.id}
        # Bytes: the application can have its own type for a text.
        rows = await tx.rows(
            """
            SELECT CAST(t.type AS BLOB), CAST(t.state AS BLOB), t.finished_at,
                t.key IS NOT NULL AND EXISTS (SELECT 1 FROM fronta_tasks a
                    WHERE a.type = t.type AND a.key = t.key AND a.state IN ('queued', 'running'))
            FROM fronta_tasks t WHERE t.id = :id AND t.run_id = :run
            """,
            values,
        )
        if not rows:
            return retried(run, task_id, "missing", None)
        [(task_type, state, end, has_duplicate)] = rows
        outcome, name = state.decode(), task_type.decode()
        if end is None or finished_at not in (None, _time(end)):
            return None  # it runs, or it ran again since then
        if outcome != State.SUCCEEDED:
            outcome = "duplicate" if has_duplicate else State.QUEUED
        if outcome == State.QUEUED:
            await tx.rows(
                "UPDATE fronta_tasks SET state = 'queued', parked = 0, reason = NULL,"
                " run_at = :run_at, max_attempts = attempt + 1, cancel_requested_at = NULL,"
                " finished_at = NULL WHERE id = :id",
                {**values, "run_at": time.time() + delay_s},
            )
            await tx.rows("DELETE FROM fronta_run_events WHERE task_id = :id", {"id": task_id})
            # An earlier cancel in this transaction was for the attempt before.
            await tx.rows("DELETE FROM fronta_pending_cancels WHERE task_id = :id", {"id": task_id})
            await tx.rows(  # without any news, the last error of the run is solved
                "UPDATE fronta_runs SET failures = 0, error = NULL, not_before = NULL"
                " WHERE id = :run AND failures > 0 AND NOT EXISTS (SELECT 1 FROM fronta_run_events"
                " WHERE workflow = :workflow AND run_id = :run)",
                {"run": run.id, "workflow": run.workflow},
            )
        return retried(run, task_id, outcome, name)

    async def list_runs(
        self, tx: Handle, workflow: str | None, key: str | None, before: int | None, limit: int
    ) -> list[RunRow]:
        given = {"workflow = ?": workflow, "key = ?": key, "id < ?": before and row_id(before)}
        known = {text: value for text, value in given.items() if value is not None}
        query = (
            f"SELECT {_COLUMNS} FROM fronta_runs WHERE {' AND '.join([*known, 'true'])}"  # noqa: S608
            " ORDER BY id DESC LIMIT ?"
        )
        rows = await tx.read(lambda db: db.execute(query, (*known.values(), limit)).fetchall())
        return [_run(row) for row in rows]

    async def get_run(self, tx: Handle, run_id: int) -> RunDetail | None:
        query = f"SELECT {_COLUMNS} FROM fronta_runs WHERE id = ?"  # noqa: S608  # our own names

        def read(db: sqlite3.Connection) -> RunDetail | None:
            row = db.execute(query, (row_id(run_id),)).fetchone()
            if row is None:
                return None
            run = _run(row)
            (events,) = db.execute(
                "SELECT count(*) FROM fronta_run_events WHERE workflow = ? AND run_id = ?",
                (run.workflow, run.id),
            ).fetchone()
            tasks = dict(
                db.execute(
                    "SELECT state, count(*) FROM fronta_tasks INDEXED BY fronta_tasks_run_idx"
                    " WHERE run_id = ? GROUP BY state",
                    (run.id,),
                ).fetchall()
            )
            return RunDetail(run, events, {s: tasks[s] for s in State if s in tasks})

        return await tx.read(read)

    async def workflow_backlog(self, tx: Handle, types: list[str]) -> list[WorkflowStats]:
        return await tx.read(lambda db: backlog(db, types))

    async def purge_runs(
        self, tx: Handle, retention_s: float, run_retention_s: float, batch: int
    ) -> int:
        now = time.time()
        values = {"closed": now - retention_s, "idle": now - run_retention_s, "batch": batch}

        def old(db: sqlite3.Connection) -> list[int]:
            return [id for query in (_CLOSED, _IDLE) for (id,) in db.execute(query, values)]

        def purge(db: sqlite3.Connection) -> int:
            ids = (json.dumps(old(db)),)
            db.execute(
                "DELETE FROM fronta_run_events WHERE (workflow, run_id) IN (SELECT workflow, id"
                " FROM fronta_runs WHERE id IN (SELECT value FROM json_each(?)))",
                ids,
            )
            return db.execute(
                "DELETE FROM fronta_runs WHERE id IN (SELECT value FROM json_each(?))", ids
            ).rowcount

        return await tx.write(purge) if await tx.read(old) else 0


# ---------------------------------------------------------------------- statistics


def _gates(db: sqlite3.Connection, task_type: str) -> Iterable[str]:
    """The workflows whose `decide_start` waiting tasks of this type need. One index step each."""
    gate = ""
    while True:
        (gate,) = db.execute(
            "SELECT min(gate) FROM fronta_tasks INDEXED BY fronta_tasks_type_queue_idx"
            " WHERE type = ? AND state = 'queued' AND NOT parked AND gate > ?",
            (task_type, gate),
        ).fetchone()
        if gate is None:
            return
        yield gate


def _due(
    db: sqlite3.Connection, types: list[str] | None, now: float
) -> dict[str, tuple[int, float]]:
    """Workflow -> number and first `run_at` of the due tasks that wait for `decide_start`."""
    found: dict[str, tuple[int, float]] = {}
    published = db.execute("SELECT name, limit_name, paused FROM fronta_task_types").fetchall()
    for name, limit, paused in published:
        if types is not None and (
            name not in types or queue.blocked(db, limit, now, paused=bool(paused)) is not None
        ):
            continue
        for gate in _gates(db, name):
            if (
                types is not None
                and db.execute(
                    "SELECT 1 FROM fronta_tasks INDEXED BY fronta_tasks_running_key_idx"
                    " WHERE type = ? AND state = 'running' AND gate = ?",
                    (name, gate),
                ).fetchone()
            ):
                continue
            count, first = db.execute(
                "SELECT count(*), min(run_at) FROM fronta_tasks"
                " INDEXED BY fronta_tasks_type_queue_idx"
                " WHERE type = ? AND gate = ? AND state = 'queued' AND NOT parked AND run_at <= ?",
                (name, gate, now),
            ).fetchone()
            if count and types is not None:  # as in fronta.workflow_backlog()
                count += db.execute(
                    "SELECT count(*) FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx"
                    " WHERE type = ? AND gate = ? AND state = 'queued' AND parked AND run_at <= ?",
                    (name, gate, now),
                ).fetchone()[0]
            if count:
                before = found.get(gate, (0, first))
                found[gate] = (before[0] + count, min(before[1], first))
    return found


def backlog(db: sqlite3.Connection, types: list[str] | None) -> list[WorkflowStats]:
    """`Store.workflow_backlog`. None: all types, also those that cannot start now."""
    now = time.time()
    due = _due(db, types, now)
    news = {
        workflow: (count, oldest)
        for workflow, count, oldest in db.execute(
            "SELECT n.workflow, n.events, coalesce(t.finished_at, t.run_at) FROM ("
            "   SELECT workflow, count(*) AS events, min(seq) AS first FROM fronta_run_events"
            "   GROUP BY workflow) n JOIN fronta_run_events e ON e.seq = n.first"
            " LEFT JOIN fronta_tasks t ON t.id = e.task_id"
        )
    }
    failing = dict(
        db.execute(
            "SELECT workflow, count(*) FROM fronta_runs INDEXED BY fronta_runs_failing_idx"
            " WHERE failures > 0 GROUP BY workflow"
        ).fetchall()
    )
    found = []
    for workflow in sorted(news.keys() | failing.keys() | due.keys()):
        last_error = None
        if workflow in failing:
            error, key, id, failures = db.execute(
                "SELECT error, key, id, failures FROM fronta_runs"
                " INDEXED BY fronta_runs_failing_idx WHERE workflow = ? AND failures > 0"
                " ORDER BY updated_at DESC LIMIT 1",
                (workflow,),
            ).fetchone()
            last_error = {
                **json.loads(error or "{}"),
                "run": key,
                "run_id": id,
                "failures": failures,
            }
        events, oldest = news.get(workflow, (0, None))
        queued, first = due.get(workflow, (0, None))
        found.append(
            WorkflowStats(
                workflow,
                events=events,
                oldest_event_age_s=None if oldest is None else now - oldest,
                failing_runs=failing.get(workflow, 0),
                last_error=last_error,
                queued_due=queued,
                oldest_due_age_s=None if first is None else now - first,
            )
        )
    return found
