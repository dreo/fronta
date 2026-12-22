"""The SQLite file: its connections and their threads. No SQLite call runs on the event loop.

One thread writes. Operations that wait at the same moment share one transaction and so one fsync,
each in its own savepoint. Reads have a connection with its own thread, and so has each transaction
that stays open over application code.

Several processes can use the file. SQLite has no queue for its write lock: who tries at the right
moment gets it. So a waiting writer tries again every 1 to 3 ms. The application can write with its
own connection, where the busy handler of SQLite tries only every 100 ms. Without help, such a
writer waits for seconds beside a busy worker, and then it gets "database is locked". So a writer
thread leaves the lock free for a fifth of the time: after each commit, for a fourth of its hold
time. Beside other busy writers this does not help, because they take the lock at once.
Then all of them leave it free at the same time, at the begin of each second. Only the renewals of
leases do not wait.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import random
import sqlite3
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from fronta.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Mapping, Sequence
    from pathlib import Path

type Params = Sequence[Any] | Mapping[str, Any]
type Run[T] = Callable[[sqlite3.Connection], T]

_OLDEST_SQLITE = (3, 37)
"""The first release with STRICT tables."""

_CACHE_KIB = 16 * 1024
"""At most, for each connection. With the 2 MiB of SQLite, many keys in one call need 40% more."""

_BATCH_JOBS = 256
_BATCH_HOLD_S = 0.02
"""What shares one commit. The other processes wait for the lock during this time."""

_FREE = 0.2
"""The part of the time that a writer leaves to others. Of a second, it must be more than 100 ms."""

LOOK_S = 0.05
"""The interval of the looks for commits of other processes. One look costs some microseconds."""

_BUSY_S = 0.5
"""A thread that wrote, or waited for the lock, for a longer part of the last second is busy."""

_UNAVAILABLE = {
    sqlite3.SQLITE_BUSY,
    sqlite3.SQLITE_LOCKED,
    sqlite3.SQLITE_FULL,
    sqlite3.SQLITE_IOERR,
    sqlite3.SQLITE_READONLY,
    sqlite3.SQLITE_CANTOPEN,
    sqlite3.SQLITE_PROTOCOL,
    sqlite3.SQLITE_NOMEM,
    sqlite3.SQLITE_INTERRUPT,
}


class Unavailable(sqlite3.OperationalError):
    """The file cannot be used now: locked, full, read-only, broken disk. Later it can work."""


class Locked(Unavailable):
    """Another connection holds the write lock."""


def _code(exc: BaseException) -> int:
    """The primary result code of SQLite."""
    return getattr(exc, "sqlite_errorcode", 0) & 0xFF


def _is_busy(exc: BaseException) -> bool:
    return _code(exc) == sqlite3.SQLITE_BUSY


def pause_s() -> float:
    """The time until the next try to get a lock."""
    return random.uniform(0.001, 0.003)  # noqa: S311  # two writers must not stay in step


def patiently[T](run: Callable[[], T], limit_s: float) -> T:
    """Repeat while another connection holds a lock."""
    ends = time.monotonic() + limit_s
    while True:
        try:
            return run()
        except sqlite3.OperationalError as exc:
            if not _is_busy(exc) or time.monotonic() >= ends:
                raise
        time.sleep(pause_s())


def row_id(id: int) -> int:
    """The driver refuses a number of more than 64 bits. No row has the largest id."""
    return max(-1, min(id, 2**63 - 1))


def in_savepoint[T](db: sqlite3.Connection, run: Run[T]) -> T:
    """Everything that `run` writes, or nothing of it. The transaction goes on after an error."""
    db.execute("SAVEPOINT fronta")
    try:
        result = run(db)
    except BaseException:
        if db.in_transaction:  # a full disk ends the whole transaction
            db.execute("ROLLBACK TO fronta")
            db.execute("RELEASE fronta")
        raise
    db.execute("RELEASE fronta")
    return result


def _in_snapshot[T](db: sqlite3.Connection, run: Run[T]) -> T:
    """All reads of `run` see the same commits."""
    db.execute("BEGIN")
    try:
        return run(db)
    finally:
        end(db)


def end(db: sqlite3.Connection) -> None:
    """Roll back what is open."""
    if db.in_transaction:
        db.execute("ROLLBACK")


def _commit(db: sqlite3.Connection) -> None:
    db.execute("COMMIT")


class File(NamedTuple):
    path: Path
    synchronous: Literal["FULL", "OFF"]

    def connect(self, limit_s: float) -> sqlite3.Connection:
        if sqlite3.sqlite_version_info < _OLDEST_SQLITE:
            msg = f"Fronta needs SQLite 3.37 or later, this Python has {sqlite3.sqlite_version}"
            raise ConfigurationError(msg)
        folder = self.path.parent
        if not folder.is_dir():
            msg = (
                f"cannot open {self.path}: there is no directory {folder}. `sqlite:///app.db` is"
                " relative to the working directory, `sqlite:////srv/app.db` is absolute"
            )
            raise ConfigurationError(msg)
        if not all(os.access(p, os.W_OK) for p in (folder, self.path) if p.exists()):
            msg = f"cannot write to {self.path}: the file and its directory must be writable"
            raise ConfigurationError(msg)
        try:
            # `autocommit`: the driver never begins or ends a transaction by itself.
            db = sqlite3.connect(self.path, timeout=0, autocommit=True, check_same_thread=False)
            try:
                mode = patiently(lambda: db.execute("PRAGMA journal_mode=WAL"), limit_s).fetchone()
                if mode != ("wal",):
                    msg = f"{self.path}: its file system does not support the WAL mode of SQLite"
                    raise ConfigurationError(msg)
                db.execute(f"PRAGMA synchronous={self.synchronous}")
                db.execute(f"PRAGMA cache_size=-{_CACHE_KIB}")
            except BaseException:
                db.close()
                raise
        except sqlite3.Error as exc:
            if _code(exc) in _UNAVAILABLE:
                raise self.explained(exc) from exc
            raise ConfigurationError(f"cannot open {self.path}: {exc}") from exc
        return db

    def identity(self) -> tuple[int, int] | None:
        """Of the file that has the path now. It costs a microsecond."""
        try:
            found = self.path.stat()
        except FileNotFoundError:
            return None
        return found.st_dev, found.st_ino

    def explained(self, exc: Exception) -> Exception:
        """An error of the file gets its own type: the same call can work later."""
        if isinstance(exc, Unavailable) or _code(exc) not in _UNAVAILABLE:
            return exc
        if _is_busy(exc):
            return Locked(f"{self.path}: another connection holds the write lock")
        return Unavailable(f"{self.path}: {exc}")


class Connection:
    """One connection with its own thread. It connects on first use."""

    def __init__(self, file: File, limit_s: float) -> None:
        self._file, self._limit_s = file, limit_s
        self._thread = ThreadPoolExecutor(1, thread_name_prefix="fronta-sqlite")
        self._db: sqlite3.Connection | None = None
        self._identity: tuple[int, int] | None = None

    def _check_file(self) -> None:
        """SQLite writes also to a file that nobody can open any more: the work would be lost."""
        if self._file.identity() != self._identity:
            msg = (
                f"{self._file.path} was deleted or replaced while it was open; restart every"
                " process that uses it"
            )
            raise Unavailable(msg)

    def _call[T](self, run: Run[T]) -> T:
        if self._db is None:
            self._db = self._file.connect(self._limit_s)
            self._identity = self._file.identity()
        self._check_file()
        try:
            return run(self._db)
        except sqlite3.Error as exc:
            raise self._file.explained(exc) from exc

    async def call[T](self, run: Run[T]) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._thread, self._call, run)

    def _end(self) -> None:
        if self._db is not None:
            end(self._db)

    async def end(self) -> None:
        """Roll back what is open, also if the file is gone."""
        await asyncio.get_running_loop().run_in_executor(self._thread, self._end)

    async def read[T](self, run: Run[T], limit_s: float) -> T:
        try:
            async with asyncio.timeout(limit_s):
                return await self.call(
                    lambda db: patiently(lambda: _in_snapshot(db, run), self._limit_s)
                )
        except TimeoutError:
            if self._db is not None:
                self._db.interrupt()
            msg = f"{self._file.path}: no answer within {limit_s:g} s"
            raise Unavailable(msg) from None

    def _close(self) -> None:
        if self._db is not None:
            self._db.close()

    async def close(self) -> None:
        """After the calls that still run. The last connection of a file moves the WAL into it."""
        await asyncio.get_running_loop().run_in_executor(self._thread, self._close)
        self._thread.shutdown(wait=False)


@dataclass(slots=True)
class _Job:
    run: Run[Any]
    answer: asyncio.Future[Any]  # cancelled: nobody waits for it any more
    committing: bool = False


class _Withdrawn(Exception):
    """The caller of a job has given up before the commit."""


class _Outcome(NamedTuple):
    job: _Job
    result: Any = None
    error: Exception | None = None


def _settle(outcomes: list[_Outcome]) -> None:
    for job, result, error in outcomes:
        if job.answer.done():
            continue  # its caller has given up
        if error is None:
            job.answer.set_result(result)
        else:
            job.answer.set_exception(error)


class Writer(Connection):
    """The connection of all short writes of this client."""

    def __init__(self, file: File, limit_s: float) -> None:
        super().__init__(file, limit_s)
        self._loop = asyncio.get_running_loop()
        self._urgent: deque[_Job] = deque()
        self._alone: deque[_Job] = deque()  # their common transaction failed
        self._jobs: deque[_Job] = deque()
        self._lock = threading.Lock()  # makes "no more jobs" and "not active" one step
        self._active = False
        self._second = 0  # of the clock: all processes have the same one
        self._busy_s = 0.0  # in this second, like the next two
        self._commits = 0
        self._commits_after_others = 0
        self._shared = False  # other busy writers used the file in the last second
        self._version: int | None = None  # changes with the commits of other connections

    async def write[T](self, run: Run[T], limit_s: float, *, urgent: bool = False) -> T:
        """Run and commit. Without an answer within the limit, nothing is stored.

        If the commit itself has begun at this moment, nobody can stop it. Then the caller waits for
        it, as long again. An urgent caller does not: it can repeat its write without harm.
        """
        answer: asyncio.Future[T] = self._loop.create_future()
        job = _Job(run, answer)
        with self._lock:
            (self._urgent if urgent else self._jobs).append(job)
            idle, self._active = not self._active, True
        if idle:
            self._thread.submit(self._work)
        try:
            for _ in range(1 if urgent else 2):
                await asyncio.wait({answer}, timeout=limit_s)
                if answer.done():
                    return answer.result()
                if self._withdraw(job):
                    msg = (
                        f"{self._file.path}: no commit within {limit_s:g} s; another connection"
                        " holds the write lock, or the disk does not answer"
                    )
                    raise Unavailable(msg)
        finally:
            answer.cancel()  # also if the caller was cancelled
        msg = f"{self._file.path}: the disk does not answer; nobody knows if the write is stored"
        raise Unavailable(msg)

    def _withdraw(self, job: _Job) -> bool:
        with self._lock:
            return not job.committing and job.answer.cancel()

    def _decide(self, jobs: list[_Job]) -> None:
        """From now on, nobody can withdraw these jobs. Raises if one of them is withdrawn."""
        with self._lock:
            if any(job.answer.cancelled() for job in jobs):
                raise _Withdrawn
            for job in jobs:
                job.committing = True

    def _next(self) -> _Job | None:
        """The next job whose caller still waits."""
        for jobs in (self._urgent, self._alone, self._jobs):
            while jobs:
                job = jobs.popleft()
                if not job.answer.cancelled():
                    return job
        return None

    def _waiting(self) -> bool:
        with self._lock:
            for jobs in (self._urgent, self._alone, self._jobs):
                while jobs and jobs[0].answer.cancelled():
                    jobs.popleft()
            self._active = bool(self._urgent or self._alone or self._jobs)
            return self._active

    def _work(self) -> None:
        db = self._db
        assert db is not None  # noqa: S101  # `SqliteStore.open()` has connected it
        while self._waiting():
            self._leave_free()
            began = time.monotonic()
            try:
                self._check_file()
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.Error as exc:
                if _is_busy(exc):  # twenty times more tries let a lease renewal pass the others
                    time.sleep(pause_s() / (20 if self._urgent else 1))
                elif (job := self._next()) is not None:
                    self._answer([_Outcome(job, error=exc)])
            else:
                locked = time.monotonic()
                (version,) = db.execute("PRAGMA data_version").fetchone()
                others, self._version = version != self._version, version
                self._commits += 1
                self._commits_after_others += others
                self._answer(self._commit(db))
                held_s = time.monotonic() - locked
                if others:
                    time.sleep(pause_s())
                elif not self._shared and not self._urgent:
                    time.sleep(held_s * _FREE / (1 - _FREE))
            self._busy_s += time.monotonic() - began

    def _leave_free(self) -> None:
        if (second := int(time.time())) == self._second:
            return
        self._shared = self._commits_after_others > self._commits / 2
        wait = self._shared and self._busy_s > _BUSY_S
        self._second, self._busy_s = second, 0.0
        self._commits = self._commits_after_others = 0
        while wait and not self._urgent and time.time() % 1 < _FREE:
            time.sleep(pause_s())

    def _commit(self, db: sqlite3.Connection) -> list[_Outcome]:
        """Run the waiting jobs in the open transaction and commit them."""
        began = time.monotonic()
        outcomes: list[_Outcome] = []
        most = 1 if self._alone else _BATCH_JOBS
        job = self._next()
        try:
            while job is not None:
                try:
                    outcomes.append(_Outcome(job, in_savepoint(db, job.run)))
                except Exception as exc:  # its caller gets it
                    outcomes.append(_Outcome(job, error=exc))
                    if not db.in_transaction:
                        raise
                if len(outcomes) >= most or time.monotonic() - began > _BATCH_HOLD_S:
                    break
                job = self._next()
            self._decide([outcome.job for outcome in outcomes])
            _commit(db)
        except Exception as exc:  # nothing of this transaction is in the file
            with contextlib.suppress(sqlite3.Error):
                end(db)
            if len(outcomes) > 1:  # one was withdrawn, or perhaps one large value fills the disk
                for outcome in outcomes:
                    outcome.job.committing = False
                    self._alone.append(outcome.job)
                return []
            return [_Outcome(outcome.job, error=exc) for outcome in outcomes]
        return outcomes

    def _answer(self, outcomes: list[_Outcome]) -> None:
        explained = [
            o if o.error is None else o._replace(error=self._file.explained(o.error))
            for o in outcomes
        ]
        with contextlib.suppress(RuntimeError):  # the event loop is closed: nobody waits
            self._loop.call_soon_threadsafe(_settle, explained)


# ---------------------------------------------------------------------- handles (`tx` of the store)


class Rows:
    """The answer of a statement, with the methods of the cursors of psycopg and aiosqlite."""

    def __init__(self, cursor: sqlite3.Cursor) -> None:
        self._rows = iter(cursor.fetchall())
        self.rowcount, self.lastrowid = cursor.rowcount, cursor.lastrowid

    async def fetchone(self) -> Any:  # noqa: ANN401  # a row of the application
        return next(self._rows, None)

    async def fetchall(self) -> list[Any]:
        return list(self._rows)

    async def __aiter__(self) -> AsyncIterator[Any]:
        for row in self._rows:
            yield row


class Short:
    """Each write commits by itself, together with others that wait at the same moment."""

    def __init__(
        self,
        writer: Writer,
        reader: Connection,
        limit_s: float,
        *,
        urgent: bool,
        check: Callable[[], None],  # raises if the caller would wait for itself
    ) -> None:
        self._writer, self._reader = writer, reader
        self._limit_s, self._urgent, self._check = limit_s, urgent, check

    async def write[T](self, run: Run[T]) -> T:
        self._check()
        return await self._writer.write(run, self._limit_s, urgent=self._urgent)

    async def read[T](self, run: Run[T]) -> T:
        return await self._reader.read(run, self._limit_s)

    async def execute(self, sql: str, params: Params = ()) -> Rows:
        return await self.write(lambda db: Rows(db.execute(sql, params)))

    async def rows(self, sql: str, params: Params) -> list[Any]:
        return await self.write(lambda db: db.execute(sql, params).fetchall())


class Open:
    """A transaction that stays open over application code, on a connection of its own.

    An error can end it, for example with `INSERT OR ROLLBACK`. The next statement would begin a new
    one, without the writes before it. So each operation first looks if it is still open.
    """

    def __init__(self, connection: Connection) -> None:
        self._connection = connection
        self._cancelled = False

    async def read[T](self, run: Run[T]) -> T:
        def checked(db: sqlite3.Connection) -> T:
            if self._cancelled or not db.in_transaction:
                msg = (
                    "nothing of this transaction is stored: "
                    + ("a call in it was cancelled" if self._cancelled else "an error ended it")
                    + ". Leave the block and begin again"
                )
                raise sqlite3.OperationalError(msg)
            return run(db)

        try:
            return await self._connection.call(checked)
        except asyncio.CancelledError:
            self._cancelled = True  # its thread goes on: nobody knows if the write has happened
            raise

    async def write[T](self, run: Run[T]) -> T:
        return await self.read(lambda db: in_savepoint(db, run))

    async def execute(self, sql: str, params: Params = ()) -> Rows:
        return await self.read(lambda db: Rows(db.execute(sql, params)))

    async def commit(self) -> None:
        await self.read(_commit)

    async def rows(self, sql: str, params: Params) -> list[Any]:
        return await self.write(lambda db: db.execute(sql, params).fetchall())


async def _awaited(value: Any) -> Any:  # noqa: ANN401  # sqlite3 answers at once, aiosqlite later
    return await value if inspect.isawaitable(value) else value


class Bound:
    """A connection of the application: `sqlite3` on the thread of the caller, or aiosqlite."""

    def __init__(self, conn: Any) -> None:  # noqa: ANN401  # aiosqlite is no dependency of Fronta
        self._conn = conn
        self.waits = not isinstance(conn, sqlite3.Connection)
        """False: no call may give control back to the event loop. The application holds the lock of
        the file, and its next request would block the loop until the first one has committed."""

    async def execute(self, sql: str, params: Params = ()) -> Any:  # noqa: ANN401  # its own cursor
        cursor = await _awaited(self._conn.execute(sql, params))
        return Rows(cursor) if isinstance(cursor, sqlite3.Cursor) else cursor

    async def begin(self) -> None:
        """Raise if no transaction is open, because then each statement commits by itself.

        In the default mode of `sqlite3`, the first write opens the transaction. This one changes
        nothing.
        """
        if not self._conn.in_transaction:
            await self.execute("DELETE FROM fronta_meta WHERE false")
        if not self._conn.in_transaction:
            msg = (
                "client.bind(conn) needs an open transaction, and this connection commits each"
                " statement by itself: execute BEGIN IMMEDIATE first"
            )
            raise ConfigurationError(msg)

    async def rows(self, sql: str, params: Params) -> list[Any]:
        """One statement of Fronta in the transaction of the application."""
        await self.begin()
        cursor = await _awaited(self._conn.cursor())
        try:
            cursor.row_factory = None  # not the one of the application
            await _awaited(cursor.execute(sql, params))
            return list(await _awaited(cursor.fetchall()))
        finally:
            await _awaited(cursor.close())


type Handle = Short | Open
