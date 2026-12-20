"""The event feed on SQLite.

Triggers write the events, see `sqlite.sql`. On PostgreSQL a consumer locks the rows of its batch.
Here the only lock is the write lock of the whole file, and an application works on a batch for an
unknown time. So a delivery marks its events for `lease_s`, and the consumer renews the mark like a
worker the leases of its tasks. The first use of the batch begins its transaction, which lasts until
`ack()` or the rollback. It looks if the batch still has its events; from then on nobody can take
them.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import time
from collections import Counter
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import UUID, uuid4

from fronta.cleanup import finish_cleanup
from fronta.model import Reason, State, TaskEvent
from fronta.sqlite_file import LOOK_S, Connection, Open, Unavailable

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from contextlib import AbstractAsyncContextManager

    from fronta.config import Settings
    from fronta.sqlite_file import File, Handle, Run, Short

log = logging.getLogger(__name__)

_BACKFILL_CHUNK = 5000
"""Tasks in one transaction: the other writers wait for it."""

_RENEW_RETRY_S = 1.0

_REGISTER = """
INSERT INTO fronta_subscriptions (name, states, types, backfill, generation, created_at)
VALUES (:name, :states, :types, :backfill, :generation, :now)
ON CONFLICT (name) DO UPDATE SET states = excluded.states, types = excluded.types
RETURNING generation, backfill
"""
_REGISTRATION = """
SELECT types, backfill FROM fronta_subscriptions WHERE name = :name AND generation = :generation
"""
_IS_OPEN = """
SELECT coalesce(closing_until, 0) <= :now FROM fronta_subscriptions
WHERE name = :name AND generation = :generation
"""
_FREE = """
SELECT seq FROM fronta_events INDEXED BY fronta_events_subscription_idx
WHERE subscription = :name AND (batch IS NULL OR held_until <= :now) ORDER BY seq LIMIT :limit
"""
_TAKE = f"""
UPDATE fronta_events SET batch = :batch, held_until = :now + :lease_s WHERE seq IN ({_FREE})
RETURNING seq, task_id, type, state, attempt, reason
"""  # noqa: S608  # constant text
_MARK_ENDS = """
SELECT min(held_until) FROM fronta_events INDEXED BY fronta_events_subscription_idx
WHERE subscription = ?
"""
_IS_HELD = """
SELECT 1 FROM fronta_events INDEXED BY fronta_events_batch_idx
WHERE batch IS NOT NULL AND subscription = ? AND held_until > ?
"""
_MATCHES = "(:types IS NULL OR type IN (SELECT value FROM json_each(:types)))"
_RETAINED = f"""
SELECT id FROM fronta_tasks INDEXED BY fronta_tasks_state_idx
WHERE state = :state AND id > :after AND {_MATCHES}
    AND (:since IS NULL OR finished_at >= :since)
ORDER BY id LIMIT :limit
"""  # noqa: S608  # constant text
_PROJECT = f"""
INSERT INTO fronta_events (subscription, task_id, type, state, attempt, reason)
SELECT :name, id, type, state, attempt, CASE WHEN state <> 'running' THEN reason END
FROM fronta_tasks
WHERE id IN (SELECT value FROM json_each(:ids)) AND state = :state AND {_MATCHES} ORDER BY id
"""  # noqa: S608  # constant text
_OLD = """
SELECT seq FROM fronta_events INDEXED BY fronta_events_created_idx
WHERE created_at < ? AND (batch IS NULL OR held_until <= ?) LIMIT ?
"""


class Backfill(TypedDict):
    since: float | None
    pending: dict[str, int]
    """For each state that is not complete, the last task that is."""


class _Part(TypedDict):
    """The next tasks of a backfill, read without the write lock."""

    state: str
    after: int
    ids: list[int]


def _is_open(db: sqlite3.Connection, name: str, generation: str) -> bool | None:
    """Whether the subscription delivers now. None: it was removed or replaced."""
    row = db.execute(
        _IS_OPEN, {"name": name, "generation": generation, "now": time.time()}
    ).fetchone()
    return None if row is None else bool(row[0])


def _take(db: sqlite3.Connection, values: dict[str, Any]) -> list[tuple[Any, ...]]:
    if not _is_open(db, values["name"], values["generation"]):
        return []
    rows = db.execute(_TAKE, {**values, "now": time.time()}).fetchall()
    return sorted(rows)  # RETURNING has no order


def _remove(db: sqlite3.Connection, name: str, closing_until: float) -> bool:
    if _is_held(db, name):
        db.execute(
            "UPDATE fronta_subscriptions SET closing_until = ? WHERE name = ?",
            (closing_until, name),
        )
        return False
    db.execute("DELETE FROM fronta_subscriptions WHERE name = ?", (name,))
    db.execute("DELETE FROM fronta_events WHERE subscription = ?", (name,))
    return True


def _is_held(db: sqlite3.Connection, name: str) -> bool:
    """Whether a consumer works on a batch of this subscription."""
    return db.execute(_IS_HELD, (name, time.time())).fetchone() is not None


def _registration(
    db: sqlite3.Connection, name: str, generation: str
) -> tuple[str | None, Backfill | None] | None:
    row = db.execute(_REGISTRATION, {"name": name, "generation": generation}).fetchone()
    return None if row is None else (row[0], None if row[1] is None else json.loads(row[1]))


def _next_part(db: sqlite3.Connection, name: str, generation: str, limit: int) -> _Part | None:
    """None: there is nothing more to read."""
    types, marker = _registration(db, name, generation) or (None, None)
    if marker is None or not marker["pending"]:
        return None
    state = min(marker["pending"])
    after = marker["pending"][state]
    since = None if state in (State.QUEUED, State.RUNNING) else marker["since"]
    values = {"state": state, "after": after, "types": types, "since": since, "limit": limit}
    return _Part(state=state, after=after, ids=[i for (i,) in db.execute(_RETAINED, values)])


def _project(
    db: sqlite3.Connection, name: str, generation: str, part: _Part | None, limit: int
) -> tuple[int, bool] | None:
    """Write the events of this part and the progress together.

    A task that has left the state since the read has its events from the triggers, because the
    registration has committed before the backfill.
    """
    registration = _registration(db, name, generation)
    if registration is None:
        return None
    types, marker = registration
    if marker is None:
        return 0, False
    pending, count = marker["pending"], 0
    if part is not None:
        state, ids = part["state"], part["ids"]
        if pending.get(state) != part["after"]:  # another consumer has done this part
            return 0, True
        values = {"name": name, "state": state, "types": types, "ids": json.dumps(ids)}
        count = db.execute(_PROJECT, values).rowcount
        if len(ids) < limit:
            del pending[state]
        else:
            pending[state] = ids[-1]
    db.execute(
        "UPDATE fronta_subscriptions SET backfill = ? WHERE name = ?",
        (json.dumps(marker) if pending else None, name),
    )
    return count, bool(pending)


def subscriptions(db: sqlite3.Connection, now: float) -> list[dict[str, Any]]:
    """For `Store.stats`."""
    rows = db.execute(
        "SELECT s.name, count(e.seq), s.backfill IS NOT NULL, :now - min(e.created_at)"
        " FROM fronta_subscriptions s LEFT JOIN fronta_events e ON e.subscription = s.name"
        " GROUP BY s.name ORDER BY s.name",
        {"now": now},
    )
    return [
        {
            "name": name,
            "backlog": backlog,
            "backfill_pending": bool(pending),
            "oldest_event_age_s": age,
        }
        for name, backlog, pending, age in rows
    ]


class Consumer(Open):
    """The `tx` of one feed. The first use in a batch begins its transaction."""

    def __init__(
        self, connection: Connection, begin: Callable[[Consumer], Awaitable[None]]
    ) -> None:
        super().__init__(connection)
        self.batch: str | None = None
        self.events = 0
        self.begun = False
        self.beginning = asyncio.Lock()  # two calls of the application can be the first at once
        self.ending = asyncio.Lock()  # `close()` waits for the rollback of another task
        self.renewal: asyncio.Task[None] | None = None
        self.tasks: set[asyncio.Task[Any] | None] = set()
        """They would wait for their own transaction in a write of the client."""
        self.seen: int | None = None
        """The change counter of the file at the last look for events."""
        self.mark_ends: float | None = None
        """If others had all the events at that look: when the first of them can come again."""
        self._begin = begin

    async def read[T](self, run: Run[T]) -> T:
        """`write` and `execute` go through this."""
        await self._begin(self)
        return await super().read(run)


class SqliteFeeds:
    """The feed operations of `fronta.store.Store`."""

    if TYPE_CHECKING:  # from `SqliteStore`
        settings: Settings
        _consumers: set[Consumer]
        _in_transaction: set[asyncio.Task[Any] | None]

        @property
        def _file(self) -> File: ...
        def short(self) -> AbstractAsyncContextManager[Short]: ...
        def reserved(self, limit_s: float) -> AbstractAsyncContextManager[Short]: ...
        async def _begin(self, connection: Connection, limit_s: float) -> None: ...
        def _refuse_in_transaction(self) -> None: ...
        async def check_schema(self, tx: Handle) -> None: ...

    @contextlib.asynccontextmanager
    async def feed(self) -> AsyncIterator[Consumer]:
        async with self.short() as tx:
            await self.check_schema(tx)
        connection = Connection(self._file, self.settings.connect_timeout_s)
        consumer = Consumer(connection, self._begin_batch)
        self._consumers.add(consumer)
        try:
            yield consumer
        finally:
            self._consumers.discard(consumer)
            try:
                await self.rollback(consumer)
            finally:
                await finish_cleanup(connection.close())

    # ------------------------------------------------------------------ registration

    async def register(
        self,
        tx: Consumer,
        name: str,
        states: list[str],
        types: list[str] | None,
        backfill: bool | float,
    ) -> UUID | None:
        generation, marker = await self._register(tx, name, states, types, backfill)
        if marker is None or await self._backfill(tx, name, generation, marker):
            return generation
        return None

    async def _register(
        self,
        tx: Handle,
        name: str,
        states: list[str],
        types: list[str] | None,
        backfill: bool | float,
    ) -> tuple[UUID, Backfill | None]:
        del tx  # it is for the batches
        now = time.time()
        since = None if isinstance(backfill, bool) else now - backfill
        marker = Backfill(since=since, pending=dict.fromkeys(states, 0))
        values = {
            "name": name,
            "states": json.dumps(states),
            "types": None if types is None else json.dumps(types),
            "backfill": None if backfill is False else json.dumps(marker),
            "generation": str(uuid4()),
            "now": now,
        }
        async with self.short() as short:
            [(generation, pending)] = await short.write(
                lambda db: db.execute(_REGISTER, values).fetchall()
            )
        return UUID(generation), None if pending is None else json.loads(pending)

    async def _backfill(self, tx: Consumer, name: str, generation: UUID, marker: Backfill) -> bool:
        started, rows = time.monotonic(), 0
        log.info(
            "feed backfill start/resume name=%s states=%s since=%s",
            name,
            sorted(marker["pending"]),
            marker["since"],
        )
        while chunk := await self._backfill_chunk(tx, name, generation, _BACKFILL_CHUNK):
            count, pending = chunk
            rows += count
            if not pending:
                seconds = time.monotonic() - started
                log.info("feed backfill finished name=%s rows=%s seconds=%.3f", name, rows, seconds)
                return True
        log.info("feed backfill stopped name=%s: registration removed or replaced", name)
        return False

    async def _backfill_chunk(
        self, tx: Consumer, name: str, generation: UUID, limit: int
    ) -> tuple[int, bool] | None:
        """The number of events, and if there are more. None: the registration was removed."""
        of = str(generation)
        part = await tx._connection.read(
            lambda db: _next_part(db, name, of, limit), self.settings.statement_timeout_s
        )
        async with self.short() as short:
            return await short.write(lambda db: _project(db, name, of, part, limit))

    async def unregister(self, tx: Handle, name: str) -> None:
        """Consumers get no new batch while this waits for the open ones."""
        ends = time.monotonic() + self.settings.statement_timeout_s
        until = time.time() + self.settings.statement_timeout_s
        while not await tx.write(lambda db: _remove(db, name, until)):
            while await tx.read(lambda db: _is_held(db, name)):
                if time.monotonic() >= ends:
                    msg = f"a consumer of {name!r} still works on a batch"
                    raise Unavailable(msg)
                await asyncio.sleep(LOOK_S)

    async def purge_events(self, tx: Handle, retention_s: float, batch: int) -> dict[str, int]:
        now = time.time()
        before = now - retention_s
        if await tx.read(lambda db: db.execute(_OLD, (before, now, 1)).fetchone()) is None:
            return {}
        purge = f"DELETE FROM fronta_events WHERE seq IN ({_OLD}) RETURNING subscription"  # noqa: S608
        rows = await tx.write(lambda db: db.execute(purge, (before, now, batch)).fetchall())
        return dict(Counter(name for (name,) in rows))

    # ------------------------------------------------------------------ batches

    async def next_events(
        self, tx: Consumer, name: str, generation: UUID, limit: int
    ) -> list[TaskEvent] | None:
        of = str(generation)

        def look(db: sqlite3.Connection) -> bool | None:
            (tx.seen,) = db.execute("PRAGMA data_version").fetchone()
            tx.mark_ends = None
            is_open = _is_open(db, name, of)
            if not is_open:
                return is_open
            values = {"name": name, "now": time.time(), "limit": 1}
            if db.execute(_FREE, values).fetchone() is not None:
                return True
            (tx.mark_ends,) = db.execute(_MARK_ENDS, (name,)).fetchone()
            return False

        found = await tx._connection.read(look, self.settings.statement_timeout_s)
        if not found:
            return None if found is None else []
        if tx not in self._consumers:
            msg = "the client of this feed was closed"
            raise RuntimeError(msg)
        tx.batch = batch = str(uuid4())  # now: `rollback()` must find it if this is cancelled
        take = {
            "name": name,
            "generation": of,
            "batch": batch,
            "lease_s": self.settings.lease_s,
            "limit": limit,
        }
        async with self.short() as short:
            rows = await short.write(lambda db: _take(db, take))
        if not rows or tx.batch != batch:  # the client was closed meanwhile
            tx.batch = None
            return []
        tx.events = len(rows)
        tx.tasks = {asyncio.current_task()}
        tx.renewal = asyncio.create_task(self._renew(batch), name="fronta-feed-renewal")
        return [
            TaskEvent(
                seq, task_id, typ, State(state), attempt, None if reason is None else Reason(reason)
            )
            for seq, task_id, typ, state, attempt, reason in rows
        ]

    async def wait_for_events(self, tx: Consumer, timeout_s: float) -> None:
        """Return after a commit of anybody, at the end of a mark, or after the timeout."""
        if tx.mark_ends is not None:  # a consumer that was killed makes no commit
            timeout_s = min(timeout_s, tx.mark_ends - time.time())
        ends = time.monotonic() + timeout_s
        while time.monotonic() < ends:
            [(version,)] = await tx._connection.call(
                lambda db: db.execute("PRAGMA data_version").fetchall()
            )
            if version != tx.seen:
                return
            await asyncio.sleep(LOOK_S)

    async def _renew(self, batch: str) -> None:
        pause_s = self.settings.heartbeat_s
        while True:
            await asyncio.sleep(pause_s)
            pause_s = self.settings.heartbeat_s
            try:
                async with self.reserved(self.settings.renew_timeout_s) as short:
                    await short.write(
                        lambda db: db.execute(
                            "UPDATE fronta_events SET held_until = ? WHERE batch = ?",
                            (time.time() + self.settings.lease_s, batch),
                        )
                    )
            except sqlite3.Error as exc:
                log.warning("cannot renew the batch of a feed (%s); trying again", exc)
                pause_s = min(pause_s, _RENEW_RETRY_S)

    async def _begin_batch(self, tx: Consumer) -> None:
        async with tx.beginning:
            if tx.begun:
                return
            if tx.batch is None:
                msg = "batch is no longer active"
                raise RuntimeError(msg)
            self._refuse_in_transaction()
            try:
                await self._begin(tx._connection, self.settings.statement_timeout_s)
                await self._check_events(tx)
            except BaseException:  # also a timeout of the application, which can try again
                await finish_cleanup(tx._connection.end())
                raise
            tx.begun = True
            tx.tasks.add(asyncio.current_task())
            self._in_transaction |= tx.tasks
            await self._stop_renewal(tx)

    async def _check_events(self, tx: Consumer) -> None:
        [(events,)] = await tx._connection.call(
            lambda db: db.execute(
                "SELECT count(*) FROM fronta_events WHERE batch = ?", (tx.batch,)
            ).fetchall()
        )
        if events != tx.events:
            msg = "batch is no longer active"
            if tx.batch is not None:  # else the client was closed
                msg += (
                    f": this process did not renew it for {self.settings.lease_s:g} s, so its"
                    " events went to another consumer. Nothing of it was stored"
                )
            raise RuntimeError(msg)

    async def _stop_renewal(self, tx: Consumer) -> None:
        renewal, tx.renewal = tx.renewal, None
        if renewal is not None:
            renewal.cancel()
            await asyncio.wait({renewal})

    async def ack(self, tx: Consumer, name: str, seqs: list[int]) -> None:
        del name, seqs  # the batch has them
        await tx.execute("DELETE FROM fronta_events WHERE batch = ?", (tx.batch,))
        await finish_cleanup(tx.commit())
        self._forget(tx)

    def _forget(self, tx: Consumer) -> None:
        self._in_transaction -= tx.tasks
        tx.batch, tx.begun = None, False
        tx._cancelled = False  # it was about this batch only

    async def rollback(self, tx: Consumer) -> None:
        async with tx.ending:
            if tx.batch is not None:
                await finish_cleanup(self._give_back(tx, tx.batch))

    async def _give_back(self, tx: Consumer, batch: str) -> None:
        self._forget(tx)
        await self._stop_renewal(tx)
        await tx._connection.end()
        free = "UPDATE fronta_events SET batch = NULL, held_until = NULL WHERE batch = ?"
        async with self.short() as short:
            await short.execute(free, (batch,))
