"""The SQLite store: one file for one machine, or a private temporary file for tests."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import shutil
import sqlite3
import sys
import tempfile
import time
import weakref
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from functools import cached_property, partial
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple
from uuid import UUID, uuid4

from fronta import sqlite_queue as queue
from fronta.cleanup import finish_cleanup
from fronta.errors import ConfigurationError, InvalidInput, NotRequeueable, TaskNotFound
from fronta.model import (
    Claim,
    Hint,
    LimitRow,
    PauseRow,
    Published,
    Reason,
    State,
    TaskRow,
    TaskSummary,
    TaskTypeRow,
    Waiting,
)
from fronta.sqlite_feed import Consumer, SqliteFeeds, subscriptions
from fronta.sqlite_file import (
    LOOK_S,
    Bound,
    Connection,
    File,
    Handle,
    Locked,
    Open,
    Params,
    Short,
    Unavailable,
    Writer,
    end,
    patiently,
    pause_s,
    row_id,
)
from fronta.sqlite_runs import SqliteRuns, backlog
from fronta.store import STREAM_ROWS, STREAM_TASKS, key_in_use, stream_news

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable, Sequence

    from fronta.config import Settings
    from fronta.model import (
        Applied,
        Completion,
        NewLimit,
        NewTask,
        StreamNews,
        StreamPart,
        StreamPlace,
        TaskFilter,
        TaskTypeSpec,
    )

log = logging.getLogger(__name__)

SCHEMA_VERSION = 7
"""The number of `fronta.postgres.SCHEMA_VERSION`: a release has one."""

_LISTEN_RETRY_S = 1.0
_OPEN_TRANSACTIONS = 2
_UNPARK_KEYS = 100
"""In one transaction: the other writers wait for it."""

_SUMMARY_COLUMNS = list(TaskSummary.__dataclass_fields__)
_TASK_TYPE_COLUMNS = list(TaskTypeRow.__dataclass_fields__)


def _time(value: float) -> datetime:
    return datetime.fromtimestamp(value, UTC)


_PYTHON_VALUES: dict[str, Callable[[Any], Any]] = {
    **dict.fromkeys(("input", "result", "error", "progress", "metadata"), json.loads),
    **dict.fromkeys(("input_schema", "output_schema", "tags"), json.loads),
    **dict.fromkeys(("lease_until", "cancel_requested_at", "created_at", "run_at"), _time),
    **dict.fromkeys(("started_at", "finished_at", "updated_at"), _time),
    "state": State,
    "reason": Reason,
    "paused": bool,
}


def _record(columns: list[str], row: tuple[Any, ...]) -> dict[str, Any]:
    return {
        name: value if value is None or name not in _PYTHON_VALUES else _PYTHON_VALUES[name](value)
        for name, value in zip(columns, row, strict=True)
    }


def _select(columns: list[str], rest: str) -> str:
    return f"SELECT {', '.join(columns)} FROM {rest}"  # noqa: S608  # only our own names


class _News(NamedTuple):
    version: int
    types: list[str]
    workflows: list[str]  # with undelivered events
    cancelled: set[int]


def _news(seen: int | None, db: sqlite3.Connection) -> _News | None:
    """What a listener must know after a commit. None: no other connection has committed."""
    (version,) = db.execute("PRAGMA data_version").fetchone()
    if version == seen:
        return None
    types = [name for (name,) in db.execute("SELECT name FROM fronta_task_types")]
    cancelled = db.execute(
        "SELECT id FROM fronta_tasks INDEXED BY fronta_tasks_cancel_idx"
        " WHERE state = 'running' AND cancel_requested_at IS NOT NULL"
    )
    workflows = db.execute(
        "WITH RECURSIVE news(name) AS (SELECT min(workflow) FROM fronta_run_events UNION ALL"
        " SELECT (SELECT min(workflow) FROM fronta_run_events WHERE workflow > n.name) FROM news n"
        " WHERE n.name IS NOT NULL) SELECT name FROM news WHERE name IS NOT NULL"
    )
    return _News(
        version, types, [name for (name,) in workflows], {task_id for (task_id,) in cancelled}
    )


def _begin_immediate(db: sqlite3.Connection) -> None:
    db.execute("BEGIN IMMEDIATE")


@dataclass
class _Connections:
    writer: Writer
    reader: Connection
    long: asyncio.LifoQueue[Connection | None]  # None: the client is closed
    code: asyncio.LifoQueue[Connection | None]  # workflow code: only one can have the write lock
    all: list[Connection]
    users: int = 0
    closed: bool = False

    async def close(self) -> None:
        for connection in self.all:
            await connection.close()


class _Code:
    """Workflow code. It will need the write lock, also if it does not have it yet."""

    def __init__(self, path: Path) -> None:
        self.path, self.runs = path, True


# A context variable is also set in the tasks that the code creates.
_CODE: ContextVar[_Code | None] = ContextVar("fronta_sqlite_code", default=None)


class SqliteStore(SqliteFeeds, SqliteRuns):
    """`fronta.store.Store` on SQLite. `tx` is a handle of `fronta.sqlite_file`."""

    ERRORS: ClassVar[tuple[type[Exception], ...]] = (sqlite3.Error,)
    TEMPORARY_ERRORS: ClassVar[tuple[type[Exception], ...]] = (Unavailable,)
    NOT_FOUND_ERRORS: ClassVar[tuple[type[Exception], ...]] = (sqlite3.OperationalError,)

    def __init__(self, settings: Settings) -> None:
        super().__init__()
        self.settings = settings
        self._open: _Connections | None = None
        self._in_transaction: set[asyncio.Task[Any] | None] = set()
        self._consumers: set[Consumer] = set()

    # ------------------------------------------------------------------ connections

    @cached_property
    def _file(self) -> File:
        address = self.settings.dsn or ""
        if address == "sqlite://":
            folder = tempfile.mkdtemp(prefix="fronta-")
            weakref.finalize(self, shutil.rmtree, folder, ignore_errors=True)
            return File(Path(folder, "fronta.db"), "OFF")
        path = address.removeprefix("sqlite:///")
        if path in (address, "") or path == ":memory:" or "?" in path:
            msg = (
                f"not a SQLite address: {address!r}. Use `sqlite:///app.db` (relative),"
                " `sqlite:////srv/app.db` (absolute) or `sqlite://` (a temporary file for tests)"
            )
            raise ConfigurationError(msg)
        return File(Path(path).absolute(), "FULL")

    @property
    def _connections(self) -> _Connections:
        if self._open is None:
            msg = "the client is not open: use `async with client:` or `await client.open()`"
            raise RuntimeError(msg)
        return self._open

    async def open(self) -> None:
        limit_s = self.settings.connect_timeout_s
        writer, reader = Writer(self._file, limit_s), Connection(self._file, limit_s)
        more = [Connection(self._file, limit_s) for _ in range(_OPEN_TRANSACTIONS + 1)]
        long: asyncio.LifoQueue[Connection | None] = asyncio.LifoQueue()
        code: asyncio.LifoQueue[Connection | None] = asyncio.LifoQueue()
        for connection in more:  # it connects on first use
            (code if code.empty() else long).put_nowait(connection)
        connections = _Connections(writer, reader, long, code, [*more, reader, writer])
        try:
            for connection in (writer, reader):
                await connection.call(lambda _: None)
        except BaseException:
            await finish_cleanup(connections.close())
            raise
        self._open = connections

    async def close(self, *, immediate: bool = False) -> None:
        """If operations or transactions are in flight, the last of them closes the connections."""
        del immediate  # no hints wait here
        consumers, self._consumers = self._consumers, set()  # from now on no new batch
        for consumer in consumers:
            with contextlib.suppress(*self.ERRORS):
                await self.rollback(consumer)
        connections, self._open = self._open, None
        if connections is None:
            return
        connections.closed = True
        connections.long.put_nowait(None)
        if not connections.users:
            await connections.close()

    @contextlib.asynccontextmanager
    async def _used(self) -> AsyncIterator[_Connections]:
        connections = self._connections
        connections.users += 1
        try:
            yield connections
        finally:
            connections.users -= 1
            if connections.closed and not connections.users:
                await finish_cleanup(connections.close())

    async def init(self) -> None:
        await asyncio.to_thread(self._init)

    def _init(self) -> None:
        ddl = resources.files("fronta").joinpath("sqlite.sql").read_text()
        limit_s = self.settings.statement_timeout_s
        db = self._file.connect(limit_s)
        try:
            patiently(lambda: db.execute("BEGIN IMMEDIATE"), limit_s)
            installed = self._installed(db)
            if installed not in (0, SCHEMA_VERSION):
                raise self._other_schema(installed)
            db.executescript(ddl)
            db.execute(
                "INSERT INTO fronta_meta (key, value) VALUES ('schema_version', ?)"
                " ON CONFLICT (key) DO NOTHING",
                (str(SCHEMA_VERSION),),
            )
            db.execute("COMMIT")
        except sqlite3.Error as exc:
            raise self._file.explained(exc) from exc
        finally:
            with contextlib.suppress(sqlite3.Error):
                end(db)
            db.close()

    @staticmethod
    def _installed(db: sqlite3.Connection) -> int:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'fronta_meta'").fetchone():
            return 0
        row = db.execute("SELECT value FROM fronta_meta WHERE key = 'schema_version'").fetchone()
        return 0 if row is None else int(row[0])

    def _other_schema(self, installed: int) -> ConfigurationError:
        if not installed:
            return ConfigurationError(
                f"{self._file.path} has no Fronta schema; run `fronta db init`"
                " or `await client.init()`"
            )
        return ConfigurationError(
            f"{self._file.path} has Fronta schema version {installed}, this release needs version"
            f" {SCHEMA_VERSION}; there is no migration: stop the other release, remove the tables"
            " that begin with `fronta_` and run `fronta db init`"
        )

    async def check_schema(self, tx: Handle) -> None:
        installed = await tx.read(self._installed)
        if installed != SCHEMA_VERSION:
            raise self._other_schema(installed)

    def _refuse_in_transaction(self) -> None:
        code = _CODE.get()
        is_in_code = code is not None and code.runs and code.path == self._file.path
        if is_in_code or asyncio.current_task() in self._in_transaction:
            msg = (
                "SQLite has one writer: this call would wait for the open transaction of its own"
                " code. Use the transaction object (in a feed batch: `batch.enqueue`, in a"
                " workflow: `run.enqueue`, `run.cancel_task`), or call it after the block"
            )
            raise RuntimeError(msg)

    @contextlib.asynccontextmanager
    async def short(self, *, fresh: bool = False) -> AsyncIterator[Short]:
        del fresh  # a file does not fall silent
        async with self._used() as connections:
            yield self._short(connections, self.settings.statement_timeout_s)

    @contextlib.asynccontextmanager
    async def reserved(self, limit_s: float) -> AsyncIterator[Short]:
        async with self._used() as connections:
            yield self._short(connections, limit_s, urgent=True)

    def _short(self, connections: _Connections, limit_s: float, *, urgent: bool = False) -> Short:
        return Short(
            connections.writer,
            connections.reader,
            limit_s,
            urgent=urgent,
            check=self._refuse_in_transaction,
        )

    @contextlib.asynccontextmanager
    async def long(
        self, *, workflow: bool = False, limit: asyncio.Timeout | None = None
    ) -> AsyncIterator[Open]:
        self._refuse_in_transaction()
        async with self._used() as connections:
            if workflow:
                locked, reader = partial(self._locked, connections.code), connections.reader
                code = _Code(self._file.path)
                _CODE.set(code)
                try:
                    async with self._code_transaction(self.settings, reader, locked, limit) as lazy:
                        yield lazy
                finally:
                    code.runs = False
                return
            task = asyncio.current_task()
            async with self._locked(connections.long) as connection:
                tx = Open(connection)
                self._in_transaction.add(task)
                try:
                    yield tx
                finally:
                    self._in_transaction.discard(task)
                await finish_cleanup(tx.commit())

    @contextlib.asynccontextmanager
    async def _locked(
        self, free: asyncio.LifoQueue[Connection | None]
    ) -> AsyncIterator[Connection]:
        """A connection with the write lock. What is not committed is rolled back."""
        limit_s = self.settings.statement_timeout_s
        try:
            async with asyncio.timeout(limit_s):
                connection = await free.get()
        except TimeoutError:
            msg = f"the open transactions of this client have not ended within {limit_s:g} s"
            raise Unavailable(msg) from None
        if connection is None:
            free.put_nowait(None)  # for the next one that waits
            msg = "the client was closed"
            raise Unavailable(msg)
        try:
            await self._begin(connection, limit_s)
            yield connection
        finally:
            try:
                await finish_cleanup(connection.end())
            finally:
                free.put_nowait(connection)

    async def _begin(self, connection: Connection, limit_s: float) -> None:
        ends = time.monotonic() + limit_s
        while True:
            try:
                await connection.call(_begin_immediate)
            except Locked:
                if time.monotonic() >= ends:
                    raise
                await asyncio.sleep(pause_s())
            else:
                return

    def join(self, conn: Any) -> Open | Bound:  # noqa: ANN401  # of the driver, or `run.conn`
        if isinstance(conn, Open):
            return conn
        aiosqlite = sys.modules.get("aiosqlite")  # not imported: then `conn` has another type
        if isinstance(conn, sqlite3.Connection) or (
            aiosqlite is not None and isinstance(conn, aiosqlite.Connection)
        ):
            return Bound(conn)
        msg = (
            "bind() needs the sqlite3.Connection or aiosqlite.Connection that runs your"
            f" transaction, got {type(conn).__module__}.{type(conn).__qualname__}"
        )
        raise TypeError(msg)

    def waits(self, tx: Handle | Bound) -> bool:
        return not isinstance(tx, Bound) or tx.waits

    def in_transaction(self, tx: Open | Bound) -> bool:
        """So the hints go out at once. Each worker sees the commit itself, see `listen()`.

        And nobody could wait for the end: `sqlite3.Connection` permits no weak reference.
        """
        del tx
        return False

    # ------------------------------------------------------------------ hints

    def wake(self, hints: Iterable[Hint]) -> None:
        """The other processes look at the file, see `listen()`."""

    async def listen(self, on_hint: Callable[[Hint], None]) -> None:
        """Look at the change counter of the file: it sees the commits of every process."""
        seen: int | None = None
        cancelled: set[int] = set()  # a running task keeps its request: tell each one once
        while True:
            try:
                news = await self._connections.reader.call(partial(_news, seen))
            except sqlite3.Error as exc:
                log.warning("cannot look for changes (%s); trying again", exc)
                seen = None
                await asyncio.sleep(_LISTEN_RETRY_S)
                continue
            if news is not None:
                if seen is None:
                    on_hint(Hint("missed", ""))
                else:
                    for name in news.types:
                        on_hint(Hint("task", name))
                    for name in news.workflows:
                        on_hint(Hint("run", name))
                seen = news.version
                for task_id in news.cancelled - cancelled:
                    on_hint(Hint("cancel", str(task_id)))
                cancelled = news.cancelled
            await asyncio.sleep(LOOK_S)

    # ------------------------------------------------------------------ tasks

    async def enqueue(self, tx: Handle | Bound, task: NewTask) -> int:
        values = {
            **_shared_values(task),
            "key": task.key,
            "limit_key": task.limit_key,
            "input": task.input_json,
        }
        [(task_id, _, run_id)] = await tx.rows(queue.ENQUEUE, values)
        if task.run_id is not None and run_id != task.run_id:
            raise key_in_use(task_id, task)
        return int(task_id)

    async def enqueue_many(self, tx: Handle | Bound, tasks: list[NewTask]) -> list[int]:
        """`tasks` differ only in input, key and limit key."""
        if not tasks:
            return []
        compute = asyncio.to_thread if self.waits(tx) else _at_once
        texts = await compute(_json_list, tasks)  # a large call: not on the event loop
        values = {**_shared_values(tasks[0]), "tasks": texts}
        if tasks[0].run_id is None:
            rows = await tx.rows(queue.ENQUEUE_MANY, values)
            return await compute(_ids, tasks, rows)
        assert not isinstance(tx, Short)  # noqa: S101  # a run always has an open transaction
        async with self.atomic(tx):
            rows = await tx.rows(queue.ENQUEUE_MANY, values)
            foreign = {id for id, _, run_id in rows if run_id != tasks[0].run_id}
            ids = await compute(_ids, tasks, rows)
            for task, task_id in zip(tasks, ids, strict=True) if foreign else ():
                if task_id in foreign:
                    raise key_in_use(task_id, task)
        return ids

    async def claim(  # noqa: PLR0913  # every argument is a distinct input of the claim
        self,
        tx: Handle,
        types: list[str],
        worker: str,
        lease_s: float,
        count: int,
        *,
        workflows: Sequence[str] = (),
        token: UUID | None = None,
    ) -> Claim:
        token = token or uuid4()
        if not await tx.read(lambda db: queue.can_start(db, types, workflows)):
            return Claim([])
        start = partial(queue.claim, worker=worker, lease_s=lease_s, token=token)
        rows, again = await tx.write(lambda db: start(db, types, workflows, count))
        return Claim([TaskRow(**_record(queue.TASK_COLUMNS, row)) for row in rows], again)

    async def next_wake(
        self, tx: Handle, types: list[str], since_s: float, *, workflows: Sequence[str] = ()
    ) -> float | None:
        return await tx.read(lambda db: queue.next_wake(db, types, workflows, since_s))

    async def complete(self, tx: Handle, completions: list[Completion]) -> list[Applied]:
        if len(completions) > 256 or len({c.id for c in completions}) != len(completions):  # noqa: PLR2004
            msg = "completion batches require at most 256 distinct task ids"
            raise InvalidInput(msg)
        backoff_s = self.settings.backoff_s
        return await tx.write(lambda db: queue.complete(db, completions, backoff_s))

    async def mark_started(
        self, tx: Handle, leases: list[tuple[int, UUID]], lease_s: float
    ) -> set[int]:
        return await tx.write(lambda db: queue.mark_started(db, leases, lease_s))

    async def renew(
        self, tx: Handle, leases: list[tuple[int, UUID]], lease_s: float
    ) -> dict[tuple[int, UUID], bool | None]:
        def renew(db: sqlite3.Connection) -> dict[tuple[int, UUID], bool | None]:
            lease_until = time.time() + lease_s
            renewed: dict[tuple[int, UUID], bool | None] = {}
            for task_id, token in leases:
                row = db.execute(
                    "UPDATE fronta_tasks SET lease_until = ? WHERE id = ? AND token = ?"
                    " RETURNING cancel_requested_at IS NOT NULL",
                    (lease_until, task_id, str(token)),
                ).fetchone()
                if row is not None:
                    renewed[task_id, token] = bool(row[0])
            return renewed

        return await tx.write(renew)

    async def reap(self, tx: Handle, limit: int = 100) -> list[Applied]:
        backoff_s = self.settings.backoff_s
        if not await _finds(tx, queue.EXPIRED, (time.time(), 1)):
            return []
        return await tx.write(lambda db: queue.reap(db, limit, backoff_s))

    async def release_claim(self, tx: Handle, token: UUID) -> list[Applied]:
        backoff_s = self.settings.backoff_s
        return await tx.write(lambda db: queue.release_claim(db, token, backoff_s))

    async def set_progress(self, tx: Handle, task_id: int, token: UUID, progress_json: str) -> bool:
        values = (progress_json, task_id, str(token))
        update = "UPDATE fronta_tasks SET progress = ? WHERE id = ? AND token = ?"
        return await tx.write(lambda db: db.execute(update, values).rowcount == 1)

    async def requeue(self, tx: Handle, task_id: int) -> str:
        try:
            row = await tx.write(
                lambda db: db.execute(
                    """
                    UPDATE fronta_tasks SET state = 'queued', parked = 0, reason = NULL,
                        run_at = ?, max_attempts = attempt + 1, cancel_requested_at = NULL,
                        finished_at = NULL
                    WHERE id = ? AND state IN ('failed', 'cancelled') AND run_id IS NULL
                    RETURNING type
                    """,
                    (time.time(), row_id(task_id)),
                ).fetchone()
            )
        except sqlite3.IntegrityError as exc:
            raise NotRequeueable(f"task {task_id} has an active duplicate") from exc
        if row is not None:
            return str(row[0])
        task = await self.get_task(tx, task_id)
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

    async def get_task(self, tx: Handle, task_id: int) -> TaskRow | None:
        columns = [*queue.TASK_COLUMNS, "gate"]
        query = _select(columns, "fronta_tasks WHERE id = ?")

        def get(db: sqlite3.Connection) -> TaskRow | None:
            row = db.execute(query, (row_id(task_id),)).fetchone()
            if row is None:
                return None
            waiting = queue.waiting(db, dict(zip(columns, row, strict=True)), time.time())
            return TaskRow(**_record(queue.TASK_COLUMNS, row[:-1]), waiting=waiting)

        return await tx.read(get)

    async def list_tasks(self, tx: Handle, flt: TaskFilter) -> list[TaskSummary]:
        conditions = ["id < :before"]
        values: dict[str, Any] = {
            "before": sys.maxsize if flt.before is None else row_id(flt.before),
            "type": flt.type,
            "key": flt.key,
            "run_id": None if flt.run_id is None else row_id(flt.run_id),
            "limit": flt.limit,
        }
        states: list[State | None] = [flt.state]
        if flt.run_id is not None:
            source = "fronta_tasks INDEXED BY fronta_tasks_run_idx"
            conditions.append("run_id = :run_id")
            states = list(State) if flt.state is None else states
        elif flt.key is not None:
            source = "fronta_tasks INDEXED BY fronta_tasks_key_idx"
        elif flt.type is not None:
            # One range for each state: the index gives the order of the ids only within one.
            source = "fronta_tasks INDEXED BY fronta_tasks_type_state_idx"
            states = list(State) if flt.state is None else states
        elif flt.state is not None:
            source = "fronta_tasks INDEXED BY fronta_tasks_state_idx"
        else:
            source = "fronta_tasks"
        if flt.key is not None:
            conditions.append("key = :key")
        if flt.type is not None:
            conditions.append("type = :type")
        if states != [None]:
            conditions.append("state = :state")
        query = _select(
            _SUMMARY_COLUMNS,
            f"{source} WHERE {' AND '.join(conditions)} ORDER BY id DESC LIMIT :limit",
        )

        def listed(db: sqlite3.Connection) -> list[TaskSummary]:
            rows = [
                TaskSummary(**_record(_SUMMARY_COLUMNS, row))
                for state in states
                for row in db.execute(query, {**values, "state": state})
            ]
            rows.sort(key=lambda row: row.id, reverse=True)
            return rows[: flt.limit]

        return await tx.read(listed)

    # ------------------------------------------------------------------ operation

    async def publish_types(self, tx: Handle, specs: list[TaskTypeSpec]) -> list[Published]:
        return await tx.write(lambda db: [_publish(db, spec) for spec in specs])

    async def get_task_types(self, tx: Handle) -> list[TaskTypeRow]:
        query = _select(_TASK_TYPE_COLUMNS, "fronta_task_types ORDER BY name")
        rows = await tx.read(lambda db: db.execute(query).fetchall())
        return [TaskTypeRow(**_record(_TASK_TYPE_COLUMNS, row)) for row in rows]

    async def get_task_type(self, tx: Handle, name: str) -> TaskTypeRow | None:
        query = _select(_TASK_TYPE_COLUMNS, "fronta_task_types WHERE name = ?")
        row = await tx.read(lambda db: db.execute(query, (name,)).fetchone())
        return None if row is None else TaskTypeRow(**_record(_TASK_TYPE_COLUMNS, row))

    async def set_paused(
        self, tx: Handle, kind: Literal["task", "tag"], name: str, paused: bool
    ) -> dict[str, bool]:
        def change(db: sqlite3.Connection) -> dict[str, bool]:
            if paused:
                db.execute(
                    "INSERT INTO fronta_pauses (kind, name, created_at) VALUES (?, ?, ?)"
                    " ON CONFLICT DO NOTHING",
                    (kind, name, time.time()),
                )
            else:
                db.execute("DELETE FROM fronta_pauses WHERE kind = ? AND name = ?", (kind, name))
            types = {}
            for task_type, text in db.execute(
                "SELECT name, tags FROM fronta_task_types"
            ).fetchall():
                tags = json.loads(text)
                if name == task_type if kind == "task" else name in tags:
                    types[task_type] = _is_paused(db, task_type, tags)
                    db.execute(
                        "UPDATE fronta_task_types SET paused = ? WHERE name = ?",
                        (types[task_type], task_type),
                    )
            return types

        return await tx.write(change)

    async def set_limit(self, tx: Handle, limit: NewLimit) -> None:
        values = {
            "name": limit.name,
            "rate": limit.rate,
            "per_s": limit.per.total_seconds(),
            "burst": limit.burst,
            "running": limit.running,
            "running_per_key": limit.running_per_key,
        }
        upsert = """
            INSERT INTO fronta_limits (name, rate, per_s, burst, running, running_per_key,
                updated_at)
            VALUES (:name, :rate, :per_s, :burst, :running, :running_per_key, :now)
            ON CONFLICT (name) DO UPDATE SET rate = excluded.rate, per_s = excluded.per_s,
                burst = excluded.burst, running = excluded.running,
                running_per_key = excluded.running_per_key, updated_at = excluded.updated_at
            """
        # The time when the writer changes it: a claim that the writer did before is older.
        await tx.write(lambda db: db.execute(upsert, {**values, "now": time.time()}))

    async def limits(self, tx: Handle) -> list[LimitRow]:
        return await tx.read(_limits)

    async def pauses(self, tx: Handle) -> list[PauseRow]:
        return await tx.read(_pauses)

    async def unpark_unlimited(self, tx: Handle) -> dict[str, int]:
        if not await _finds(tx, _PARKED):
            return {}
        return await tx.write(_unpark_unlimited)

    async def check_limits(self, tx: Handle) -> list[tuple[str, str]]:
        now = {"now": time.time()}
        if await _finds(tx, "SELECT 1 FROM fronta_limits WHERE empty_at > :now", now):
            await tx.execute("UPDATE fronta_limits SET empty_at = :now WHERE empty_at > :now", now)
        return await tx.read(_free_keys) if await _finds(tx, _PARKED) else []

    async def unpark(self, tx: Handle, keys: list[tuple[str, str]]) -> dict[str, int]:
        returned: dict[str, int] = {}
        for start in range(0, len(keys), _UNPARK_KEYS):
            part = partial(_unpark, keys[start : start + _UNPARK_KEYS])
            for name, count in (await tx.write(part)).items():
                returned[name] = returned.get(name, 0) + count
        return returned

    async def stats(self, tx: Handle) -> dict[str, Any]:
        return await tx.read(_stats)

    async def write_stream(self, tx: Handle, parts: list[StreamPart]) -> None:
        await tx.write(partial(_write_stream, parts=parts))

    async def read_streams(self, tx: Handle, places: list[StreamPlace]) -> list[StreamNews]:
        return await tx.read(partial(_read_streams, places=places))

    async def purge_streams(self, tx: Handle, retention_s: float) -> int:
        params = (time.time() - retention_s, STREAM_TASKS)
        if not await _finds(tx, _OLD_STREAMS, params):
            return 0
        purge = "DELETE FROM fronta_stream WHERE task_id IN (" + _OLD_STREAMS + ")"  # noqa: S608
        return await tx.write(lambda db: db.execute(purge, params).rowcount)

    async def purge_tasks(self, tx: Handle, retention_s: float, batch: int) -> int:
        # The event of a run brings the result of its task.
        old = """
            SELECT id FROM fronta_tasks t INDEXED BY fronta_tasks_finished_idx
            WHERE state IN ('succeeded', 'failed', 'cancelled') AND finished_at < ?
                AND (run_id IS NULL OR NOT EXISTS (
                    SELECT 1 FROM fronta_run_events e WHERE e.task_id = t.id))
            ORDER BY finished_at LIMIT ?
        """
        before = time.time() - retention_s
        if not await _finds(tx, old, (before, 1)):
            return 0
        purge = f"DELETE FROM fronta_tasks WHERE id IN ({old})"  # noqa: S608  # constant text
        return await tx.write(lambda db: db.execute(purge, (before, batch)).rowcount)


def _shared_values(task: NewTask) -> dict[str, Any]:
    """What the tasks of one `enqueue_many` have in common."""
    return {
        "type": task.type,
        "priority": task.priority,
        "max_attempts": 1 + task.retries,
        "run_at": None if task.run_at is None else task.run_at.timestamp(),
        "metadata": task.metadata_json,
        "now": time.time(),
        "run_id": task.run_id,
        "workflow": task.workflow,
        "gate": task.gate,
    }


def _json_list(tasks: list[NewTask]) -> str:
    """The input is JSON in a string: so it arrives unchanged, as that of `enqueue`."""
    texts = (
        json.dumps([task.key, task.limit_key, task.input_json], ensure_ascii=False)
        for task in tasks
    )
    return f"[{','.join(texts)}]"


def _ids(tasks: list[NewTask], rows: list[tuple[int, str | bytes | None, Any]]) -> list[int]:
    """The ids in the order of `tasks`. That of RETURNING is not specified.

    A connection of the application can give its texts as bytes: these are always UTF-8.
    """
    of_key = {
        key if isinstance(key, str) else key.decode(): task_id
        for task_id, key, _ in rows
        if key is not None
    }
    without_key = iter(sorted(task_id for task_id, key, _ in rows if key is None))
    return [next(without_key) if task.key is None else of_key[task.key] for task in tasks]


def _is_paused(db: sqlite3.Connection, task_type: str, tags: Iterable[str]) -> bool:
    """The truth behind `fronta_task_types.paused`."""
    return any(
        db.execute("SELECT 1 FROM fronta_pauses WHERE kind = ? AND name = ?", pause).fetchone()
        for pause in [("task", task_type), *(("tag", tag) for tag in tags)]
    )


def _publish(db: sqlite3.Connection, spec: TaskTypeSpec) -> Published:
    before = db.execute(
        "SELECT fingerprint, limit_name FROM fronta_task_types WHERE name = ?", (spec.name,)
    ).fetchone()
    moved = before is not None and before[1] != spec.limit_name
    columns = _TASK_TYPE_COLUMNS
    values = {
        "name": spec.name,
        "input_schema": json.dumps(spec.input_schema),
        "output_schema": None if spec.output_schema is None else json.dumps(spec.output_schema),
        "tags": json.dumps(spec.tags),
        "limit_name": spec.limit_name,
        "retries": spec.retries,
        "paused": _is_paused(db, spec.name, spec.tags),
        "fingerprint": spec.fingerprint,
        "updated_at": time.time(),
    }
    if before is None or before[0] != spec.fingerprint:
        db.execute(
            f"INSERT INTO fronta_task_types ({', '.join(columns)})"  # noqa: S608  # our own names
            f" VALUES ({', '.join(f':{c}' for c in columns)}) ON CONFLICT (name) DO UPDATE SET "
            + ", ".join(f"{c} = excluded.{c}" for c in columns[1:]),
            values,
        )
    return Published(
        spec.name,
        None if before is None else before[0],
        moved=moved,
        unset=spec.limit_name is not None and queue.get_limit(db, spec.limit_name) is None,
    )


def _run_of(started_at: float) -> int:
    return int(started_at * 1_000_000)


def _write_stream(db: sqlite3.Connection, parts: list[StreamPart]) -> None:
    for part in parts:
        started = db.execute(
            "SELECT started_at FROM fronta_tasks WHERE id = ? AND token = ?",
            (part.task_id, str(part.token)),
        ).fetchone()
        if started is not None:
            run = _run_of(started[0])
            db.execute(
                "DELETE FROM fronta_stream WHERE task_id = ? AND (run, start) < (?, ?)",
                (part.task_id, run, part.keep_from),
            )
            db.execute(
                "INSERT OR IGNORE INTO fronta_stream (task_id, run, start, text)"
                " VALUES (?, ?, ?, ?)",
                (part.task_id, run, part.start, part.text),
            )


def _read_streams(db: sqlite3.Connection, places: list[StreamPlace]) -> list[StreamNews]:
    rows: list[tuple[Any, ...]] = []
    for number, place in enumerate(places, 1):
        id = row_id(place.task_id)
        # The state first: an ended task has no more text than what the next query finds.
        task = db.execute(
            "SELECT state IN ('succeeded', 'failed', 'cancelled'), started_at FROM fronta_tasks"
            " WHERE id = ?",
            (id,),
        ).fetchone()
        last = _run_of(task[1]) if task and task[1] else 0
        begin = (place.run, place.end) if last in (0, place.run) else (last, 0)
        texts = db.execute(
            "SELECT run, start, text FROM fronta_stream"
            " WHERE task_id = ? AND ? IN (0, run) AND (run, start) >= (?, ?)"
            " ORDER BY run, start LIMIT ?",
            (id, last, *begin, STREAM_ROWS),
        ).fetchall()
        state = (number, task is not None, bool(task and task[0]), last)
        rows += [(*state, *text) for text in texts] or [(*state, None, None, None)]
    return stream_news(len(places), rows)


_OLD_STREAMS = """
    SELECT s.task_id FROM (SELECT DISTINCT task_id FROM fronta_stream) s
    LEFT JOIN fronta_tasks t ON t.id = s.task_id
    WHERE t.id IS NULL OR t.finished_at < ? LIMIT ?
"""


_PARKED = (
    "SELECT 1 FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx"
    " WHERE state = 'queued' AND parked"
)


async def _finds(tx: Handle, sql: str, params: Params = ()) -> bool:
    """Whether there is something to write. Workers without work leave the write lock alone."""
    return await tx.read(lambda db: db.execute(sql, params).fetchone()) is not None


async def _at_once[*Ts, T](function: Callable[[*Ts], T], *args: *Ts) -> T:
    return function(*args)


def _unpark_unlimited(db: sqlite3.Connection) -> dict[str, int]:
    """After a limit lost its `running_per_key`, or a type its limit."""
    returned: dict[str, int] = {}
    types = db.execute(
        "SELECT ty.name FROM fronta_task_types ty LEFT JOIN fronta_limits l"
        " ON l.name = ty.limit_name WHERE l.running_per_key IS NULL"
    ).fetchall()
    for (name,) in types:
        count = db.execute(
            "UPDATE fronta_tasks SET parked = 0 WHERE id IN ("
            " SELECT id FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx"
            " WHERE type = ? AND state = 'queued' AND parked LIMIT ?)",
            (name, 1000 - sum(returned.values())),
        ).rowcount
        if count:
            returned[name] = count
    return returned


def _free_keys(db: sqlite3.Connection) -> list[tuple[str, str]]:
    """The (type, limit_key) of parked tasks whose key has a free slot."""
    free: dict[tuple[str, str], str] = {}  # (limit, key) -> one type is enough for `unpark()`
    limited = db.execute(
        "SELECT ty.name, l.name, l.running_per_key FROM fronta_task_types ty JOIN fronta_limits l"
        " ON l.name = ty.limit_name WHERE l.running_per_key IS NOT NULL"
    ).fetchall()
    for name, limit, slots in limited:
        key = ""
        while True:  # one index step for each key, however many tasks wait
            row = db.execute(
                "SELECT limit_key FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx"
                " WHERE type = ? AND limit_key > ? AND state = 'queued' AND parked"
                " ORDER BY limit_key LIMIT 1",
                (name, key),
            ).fetchone()
            if row is None:
                break
            (key,) = row
            if (limit, key) not in free and queue.running(db, limit, key) < slots:
                free[limit, key] = name
    return [(name, key) for (_, key), name in free.items()]


def _unpark(keys: list[tuple[str, str]], db: sqlite3.Connection) -> dict[str, int]:
    limit_of = queue.limits_of(db, {name for name, _ in keys})
    return queue.unpark(db, {(limit_of[name], key) for name, key in keys if name in limit_of})


def _limits(db: sqlite3.Connection) -> list[LimitRow]:
    now, rows = time.time(), []
    types: dict[str, list[str]] = {
        name: [] for (name,) in db.execute("SELECT name FROM fronta_limits")
    }
    for name, limit in db.execute("SELECT name, limit_name FROM fronta_task_types ORDER BY name"):
        if limit is not None:
            types.setdefault(limit, []).append(name)
    for name in sorted(types):
        found = queue.get_limit(db, name)
        limit = found or queue.Limit(name, None, 1, None, None, None, 0, 0)
        running = queue.running_by_key(db, name)
        most = math.inf if limit.running_per_key is None else limit.running_per_key
        rows.append(
            LimitRow(
                name=name,
                rate=limit.rate,
                per=timedelta(seconds=limit.per_s),
                burst=limit.burst,
                running=limit.running,
                running_per_key=limit.running_per_key,
                updated_at=None if found is None else _time(limit.updated_at),
                is_set=found is not None,
                types=types[name],
                running_now=sum(running.values()),
                full_keys=sum(n >= most for key, n in running.items() if key is not None),
                next_start_s=limit.next_start_s(now),
            )
        )
    return rows


def _pauses(db: sqlite3.Connection) -> list[PauseRow]:
    return [
        PauseRow(
            task=name if kind == "task" else None,
            tag=name if kind == "tag" else None,
            created_at=_time(created_at),
        )
        for kind, name, created_at in db.execute(
            "SELECT kind, name, created_at FROM fronta_pauses ORDER BY kind, name"
        )
    ]


_ACTIVE = """
SELECT count(*) FILTER (WHERE state = 'queued' AND run_at <= :now),
    count(*) FILTER (WHERE state = 'queued' AND run_at > :now),
    count(*) FILTER (WHERE state = 'queued' AND parked),
    count(*) FILTER (WHERE state = 'running'),
    min(run_at) FILTER (WHERE state = 'queued'), min(lease_until),
    max(state = 'queued' AND NOT parked AND run_at < :since)
        AND NOT max(max(coalesce(started_at, 0), coalesce(claimed_at, 0)) > :since),
    max(gate)
FROM fronta_tasks INDEXED BY fronta_tasks_type_state_idx
WHERE type = :type AND state IN ('queued', 'running')
"""


def _stats(db: sqlite3.Connection) -> dict[str, Any]:
    now = time.time()
    since = now - 60
    published = {
        name: row
        for name, *row in db.execute("SELECT name, tags, limit_name, paused FROM fronta_task_types")
    }
    # One index step for each type, however many tasks.
    named = db.execute(
        "WITH RECURSIVE types(name) AS (SELECT min(type) FROM fronta_tasks UNION ALL"
        " SELECT (SELECT min(type) FROM fronta_tasks WHERE type > name) FROM types"
        " WHERE name IS NOT NULL) SELECT name FROM types WHERE name IS NOT NULL"
    )
    types = []
    for name in sorted({name for (name,) in named} | published.keys()):
        values = {"type": name, "now": now, "since": since}
        queues = db.execute(_ACTIVE, values).fetchall()
        if queues[0][-1]:  # each workflow with `decide_start` counts for itself: it needs its class
            queues = db.execute(f"{_ACTIVE} GROUP BY gate", values).fetchall()
        due, scheduled, parked, running = (sum(q[n] for q in queues) for n in range(4))
        oldest = min((q[4] for q in queues if q[4] is not None), default=0.0)
        lease_until = min((q[5] for q in queues if q[5] is not None), default=0.0)
        workflow = None
        tags, limit, paused = published.get(name, ("[]", None, False))
        if name not in published:
            if not due + scheduled + running:
                continue
            waiting: Waiting | None = Waiting.NOT_PUBLISHED
        else:
            waiting = queue.blocked(db, limit, now, paused=bool(paused))
            if waiting is None and due and due == parked:
                waiting = Waiting.KEY_LIMIT
            elif waiting is None:
                late = (gate for *_, is_late, gate in queues if is_late)
                stuck = next((gate for gate in late if not _has_ended(db, name, gate, since)), None)
                if stuck is not None:
                    waiting = Waiting.WORKFLOW if stuck else Waiting.NO_STARTS
                    workflow = stuck or None
        types.append(
            {
                "type": name,
                "tags": json.loads(tags),
                "limit": limit,
                "waiting": waiting,
                "workflow": workflow,
                "queued_due": due,
                "queued_scheduled": scheduled,
                "queued_parked": parked,
                "running": running,
                "oldest_due_age_s": now - oldest if due else None,
                "lease_ended_s": now - lease_until if running and lease_until < now else None,
            }
        )
    failed = "FROM fronta_tasks INDEXED BY fronta_tasks_failed_idx WHERE state = 'failed'"
    (recent,) = db.execute(
        f"SELECT count(*) FROM (SELECT 1 {failed} AND finished_at > ? LIMIT 1000)",  # noqa: S608
        (now - 900,),
    ).fetchone()
    columns = ["id", "type", "reason", "attempt", "finished_at"]
    last = db.execute(
        f"SELECT {', '.join(columns)} {failed} ORDER BY finished_at DESC, id DESC LIMIT 5"
    )
    return {
        "types": types,
        "pauses": _pauses(db),
        "subscriptions": subscriptions(db, now),
        "workflows": [asdict(found) for found in backlog(db, None)],
        "recent_failures": recent,
        "last_failures": [_record(columns, row) for row in last],
    }


def _has_ended(db: sqlite3.Connection, task_type: str, gate: str, since: float) -> bool:
    """Whether a task of this type and gate has started and ended since then."""
    row = db.execute(
        "SELECT 1 FROM fronta_tasks INDEXED BY fronta_tasks_finished_idx"
        " WHERE state IN ('succeeded', 'failed', 'cancelled') AND finished_at > :since"
        " AND max(coalesce(started_at, 0), coalesce(claimed_at, 0)) > :since AND type = :type"
        " AND gate = :gate LIMIT 1",
        {"type": task_type, "gate": gate, "since": since},
    ).fetchone()
    return row is not None
