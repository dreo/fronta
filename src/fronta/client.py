"""The client: one database with its tasks, transactions and feeds. Nothing in it is global."""

from __future__ import annotations

import asyncio
import contextlib
import sys
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self
from weakref import WeakValueDictionary

from fronta import codec
from fronta.cleanup import finish_cleanup
from fronta.config import Settings
from fronta.errors import InvalidInput, NotCancellable, PayloadTooLarge, TaskNotFound
from fronta.model import Hint, NewTask, State, TaskFilter, check_name
from fronta.postgres import PostgresStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
    from datetime import datetime
    from uuid import UUID

    from pydantic import BaseModel

    from fronta.definitions import TaskDefinition
    from fronta.model import JSON, Applied, TaskEvent, TaskRow, TaskSummary
    from fronta.store import Store


class Transaction:
    """Tasks that commit together with everything else on `conn`.

    `client.transaction()` commits at the end of its block. With `client.bind(conn)` the application
    commits. `await tx.conn.execute(sql, params)` runs your own SQL in the same transaction.
    """

    def __init__(self, client: Client, conn: Any, *, owned: bool) -> None:  # noqa: ANN401
        self.conn = conn
        self._client = client
        self._owned = owned  # Fronta sees the commit: the hints wait for it
        self._hints: set[Hint] = set()
        self._ended = False

    async def enqueue[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        *,
        retries: int = 0,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        concurrency_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        """`Client.enqueue` as a part of this transaction."""
        if self._ended:
            msg = "the transaction has ended"
            raise RuntimeError(msg)
        new = _new_task(
            self._client.settings,
            task,
            input,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            concurrency_key=concurrency_key,
            metadata=metadata,
        )
        task_id = await self._client.store.enqueue(self.conn, new, notify=not self._owned)
        self._hints |= _queued(task.name)
        return task_id


class Batch(Transaction):
    """Events of a feed, locked for this consumer until `ack()`."""

    def __init__(self, client: Client, conn: Any, name: str, events: list[TaskEvent]) -> None:  # noqa: ANN401
        super().__init__(client, conn, owned=True)
        self.name, self.events = name, events

    async def ack(self) -> None:
        """Delete the events and commit, together with the tasks and writes of this batch."""
        if self._ended:
            msg = "batch is no longer active"
            raise RuntimeError(msg)
        await self._client.store.ack(self.conn, self.name, self.events)
        self._ended = True
        self._client._wake(self._hints)


class Feed:
    """`async for batch in feed`. A batch without `ack()` rolls back and comes again."""

    def __init__(
        self,
        client: Client,
        conn: Any,  # noqa: ANN401
        name: str,
        generation: UUID | None,
        batch_size: int,
    ) -> None:
        self.conn, self.name, self.batch_size = conn, name, batch_size
        self._client = client
        self._generation = generation  # None: the subscription was removed or replaced
        self._batch: Batch | None = None

    def __aiter__(self) -> Self:
        return self

    async def _rollback(self) -> None:
        if self._batch is not None:
            self._batch._ended = True
            self._batch = None
        await self._client.store.rollback(self.conn)

    async def _abandon(self) -> None:
        """Roll back after an error, which a lost connection must not replace."""
        with contextlib.suppress(*self._client.store.ERRORS):
            await self._rollback()

    async def __anext__(self) -> Batch:
        store = self._client.store
        try:
            await self._rollback()
            while self._generation is not None:
                events = await store.next_events(
                    self.conn, self.name, self._generation, self.batch_size
                )
                if events is None:
                    self._generation = None
                elif events:
                    self._batch = Batch(self._client, self.conn, self.name, events)
                    return self._batch
                else:
                    await store.wait_for_events(self.conn, self._client.settings.poll_interval_s)
        except BaseException:
            await self._abandon()
            raise
        await self._rollback()
        raise StopAsyncIteration


class Client:
    """One database. Create it once, open it once and share it in the whole application.

    Every `open()` needs its `close()`: a client stays open until the last of its users has closed
    it, so a `Worker` and the application can share one. Without `settings`, they come from the
    `FRONTA_*` environment variables when the client is first used; `dsn` replaces their DSN.
    """

    def __init__(self, dsn: str | None = None, *, settings: Settings | None = None) -> None:
        self._dsn, self._settings = dsn, settings
        self._users = 0
        self._locks: WeakValueDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            WeakValueDictionary()
        )
        self._listeners: set[Callable[[Hint], None]] = set()  # the workers of this process

    @cached_property
    def settings(self) -> Settings:
        """Resolved on first use: importing a module that creates a Client needs no environment."""
        settings = Settings() if self._settings is None else self._settings  # type: ignore[call-arg]  # Field defaults
        return settings if self._dsn is None else settings.model_copy(update={"dsn": self._dsn})

    @cached_property
    def store(self) -> Store[Any]:
        """The database behind this client. Internal: use the methods of the client."""
        return PostgresStore(self.settings)

    # ------------------------------------------------------------------ lifecycle

    @property
    def _lock(self) -> asyncio.Lock:
        """One for each event loop: a lock works only on the loop that first waited for it.

        It lives as long as somebody holds it or waits for it, so no closed loop stays in memory.
        """
        return self._locks.setdefault(asyncio.get_running_loop(), asyncio.Lock())

    async def open(self) -> Self:
        """Connect, or raise when the database cannot be reached within `connect_timeout_s`."""
        async with self._lock:
            if self._users == 0:
                await self.store.open()
            self._users += 1
        return self

    async def close(self, *, immediate: bool = False) -> None:
        """Send the waiting wake-up hints and disconnect; `immediate` does not send them.

        A cancelled `close()` also disconnects before the cancellation goes on.
        """
        await finish_cleanup(self._close(immediate=immediate))

    async def _close(self, *, immediate: bool) -> None:
        async with self._lock:
            if self._users > 0:
                self._users -= 1
                if self._users == 0:
                    await self.store.close(immediate=immediate)

    async def __aenter__(self) -> Self:
        return await self.open()

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def init(self) -> None:
        """Create the database schema, like `fronta db init`. Safe to repeat."""
        await self.store.init()

    # ------------------------------------------------------------------ enqueue

    async def enqueue[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        *,
        retries: int = 0,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        concurrency_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        """Add a task and commit. Returns its id, or the id of the active task with this `key`.

        The task starts at most `1 + retries` times, whatever stops it: an error, a timeout, the
        shutdown or the loss of its worker. Some errors permit no retry, see `Reason`.
        """
        return await self._enqueue(
            _new_task(
                self.settings,
                task,
                input,
                retries=retries,
                priority=priority,
                run_at=run_at,
                key=key,
                concurrency_key=concurrency_key,
                metadata=metadata,
            )
        )

    async def _enqueue(self, new: NewTask) -> int:
        async with self.store.short() as conn:
            task_id = await self.store.enqueue(conn, new, notify=False)
        self._wake(_queued(new.type))
        return task_id

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[Transaction]:
        """Commit tasks and your own writes together at the end of the block, or nothing."""
        async with self.store.long() as conn:
            tx = Transaction(self, conn, owned=True)
            try:
                yield tx
            finally:
                tx._ended = True
        self._wake(tx._hints)

    def bind(self, conn: Any) -> Transaction:  # noqa: ANN401  # the driver connection
        """Join a transaction of the application, which commits it.

        `conn` is the psycopg `AsyncConnection` to the database of this client.
        """
        return Transaction(self, self.store.join(conn), owned=False)

    def _wake(self, hints: Iterable[Hint]) -> None:
        """After a commit: workers of this process wake directly, the others through the store."""
        hints = list(hints)
        for listener in self._listeners:
            for hint in hints:
                listener(hint)
        self.store.wake(hints)

    def _announce(self, applied: Iterable[Applied]) -> None:
        """After a commit of the worker: the new states for feeds, the queued tasks for workers."""
        hints = set()
        for task in applied:
            hints.add(Hint("feed", task.state))
            if task.state is State.QUEUED:
                hints.add(Hint("task", task.type))
        self._wake(hints)

    # ------------------------------------------------------------------ tasks

    async def get_task(self, id: int) -> TaskRow:
        """The latest state of a task; raises `TaskNotFound` when it is absent or purged."""
        async with self.store.short() as conn:
            row = await self.store.get_task(conn, id)
        if row is None:
            msg = f"no task {id}"
            raise TaskNotFound(msg)
        return row

    async def list_tasks(
        self,
        *,
        type: str | None = None,
        state: State | str | None = None,
        key: str | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> list[TaskSummary]:
        """Newest first. `before`: the last id of the previous page."""
        flt = TaskFilter(type, None if state is None else State(state), key, before, limit)
        async with self.store.short() as conn:
            return await self.store.list_tasks(conn, flt)

    async def cancel(self, id: int) -> State:
        """Cancel a queued task at once, or ask a running one to stop. Returns its state."""
        async with self.store.short() as conn:
            state = await self.store.request_cancel(conn, id)
        if state is None:
            row = await self.get_task(id)
            msg = f"task {id} is {row.state.value}"
            raise NotCancellable(msg)
        self._wake([Hint("cancel", str(id)) if state is State.RUNNING else Hint("feed", state)])
        return state

    async def requeue(self, id: int) -> None:
        """Start a failed or cancelled task once more, now. This attempt has no retries."""
        async with self.store.short() as conn:
            task_type = await self.store.requeue(conn, id)
        self._wake(_queued(task_type))

    # ------------------------------------------------------------------ operation

    async def pause(self, *, task: str) -> None:
        """Start no more tasks of this type. Running tasks continue."""
        await self._set_paused(task, True)

    async def resume(self, *, task: str) -> None:
        """Start tasks of this type again."""
        await self._set_paused(task, False)
        self._wake([Hint("task", task)])

    async def _set_paused(self, task: str, paused: bool) -> None:
        check_name(task)
        async with self.store.short() as conn:
            await self.store.set_paused(conn, task, paused)

    async def stats(self) -> dict[str, Any]:
        """Queue counts by task type and the backlog of each subscription."""
        async with self.store.short() as conn:
            return await self.store.stats(conn)

    # ------------------------------------------------------------------ feeds

    @contextlib.asynccontextmanager
    async def subscribe(
        self,
        name: str,
        *,
        states: Sequence[State | str] = (State.SUCCEEDED, State.FAILED, State.CANCELLED),
        types: Sequence[str] | None = None,
        backfill: bool | float | timedelta | None = None,
        batch_size: int = 256,
    ) -> AsyncIterator[Feed]:
        """Consume durable events, optionally projecting retained tasks on first registration.

        Backfill accepts True (all retained matches), seconds, or a timedelta. A duration limits
        terminal rows by finished_at; queued/running rows always describe current state. Pending
        backfills resume even when this call omits the argument. Concurrent live events may
        duplicate backfilled (id, attempt, state) snapshots.
        """
        check_name(name)
        selected = [State(s).value for s in states]
        for typ in types or ():
            check_name(typ)
        if not 1 <= batch_size <= 1000:  # noqa: PLR2004  # bounded delivery
            msg = "feed batch_size must be between 1 and 1000"
            raise ValueError(msg)
        window = _normalize_backfill(backfill)
        async with self.store.feed() as conn:
            generation = await self.store.register(
                conn, name, selected, None if types is None else list(types), window
            )
            feed = Feed(self, conn, name, generation, batch_size)
            try:
                yield feed
            except BaseException:
                await feed._abandon()
                raise
            await feed._rollback()

    async def unsubscribe(self, name: str) -> None:
        """Remove a subscription and its backlog; coordinate with transitions already in flight."""
        check_name(name)
        async with self.store.short() as conn:
            await self.store.unregister(conn, name)


def _new_task[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
    settings: Settings,
    task: TaskDefinition[I, Any],
    input: I | Mapping[str, Any],
    *,
    retries: int,
    priority: int,
    run_at: datetime | None,
    key: str | None,
    concurrency_key: str | None,
    metadata: JSON,
) -> NewTask:
    return NewTask(
        type=task.name,
        input_json=task.encode_input(input, settings.payload_cap),
        retries=retries,
        priority=priority,
        run_at=run_at,
        key=key,
        concurrency_key=concurrency_key,
        metadata_json=encode_metadata(metadata, settings.progress_cap),
    )


def encode_metadata(value: JSON, cap: int) -> str | None:
    if value is None:
        return None
    try:
        return codec.encode_capped(value, cap, "metadata")
    except codec.OverCap as exc:
        raise PayloadTooLarge(str(exc)) from exc
    except (codec.Unstorable, TypeError) as exc:
        raise InvalidInput(str(exc)) from exc


def _queued(task_type: str) -> set[Hint]:
    return {Hint("task", task_type), Hint("feed", State.QUEUED)}


def _normalize_backfill(backfill: bool | float | timedelta | None) -> bool | float:
    if backfill is None or isinstance(backfill, bool):
        return bool(backfill)
    window = backfill.total_seconds() if isinstance(backfill, timedelta) else backfill
    if not isinstance(window, (int, float)) or not 0 <= window <= sys.float_info.max:
        msg = "backfill must be a boolean or a finite, nonnegative duration in seconds"
        raise ValueError(msg)
    return float(window)
