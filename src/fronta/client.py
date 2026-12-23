"""The client: one database with its tasks, transactions and feeds. Nothing in it is global."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
import time
from dataclasses import replace
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, Self
from weakref import WeakValueDictionary

from pydantic import TypeAdapter

from fronta import codec, schedule
from fronta.cleanup import finish_cleanup
from fronta.config import Settings
from fronta.definitions import check_definition
from fronta.errors import (
    FrontaError,
    InvalidInput,
    NotCancellable,
    PayloadTooLarge,
    RunNotFound,
    TaskNotFound,
)
from fronta.model import (
    MIB,
    Hint,
    NewLimit,
    NewTask,
    State,
    Stats,
    TaskFilter,
    check_name,
)
from fronta.store import key_cancelled
from fronta.stream import StreamReaders
from fronta.transactions import OpenTransactions
from fronta.workflow import Run, check_run_id, workflow_name

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Container, Iterable, Mapping, Sequence
    from datetime import datetime
    from uuid import UUID

    from pydantic import BaseModel

    from fronta.definitions import TaskDefinition
    from fronta.model import (
        JSON,
        Applied,
        LimitRow,
        RunDetail,
        RunRow,
        StreamChunk,
        TaskEvent,
        TaskRow,
        TaskSummary,
    )
    from fronta.store import Store
    from fronta.workflow import Workflow

log = logging.getLogger(__name__)

_STATS = TypeAdapter(Stats)  # from the JSON of the store

LOOK_S = 1.0
"""The safety net: a consumer looks for new events this often, also without a hint."""

_UNPARK_KEYS = 500
"""In one transaction, so that a check with many keys does not hold many locks for long."""

_ENCODE_SLICE_S = 0.005
"""`enqueue_many` gives the event loop back this often while it checks its inputs."""

_MAX_CALL_BYTES = 256 * MIB
"""JSON of all inputs of one `enqueue_many` in UTF-8; the client holds it in memory."""


_RUN_BLOCKS: dict[int, tuple[asyncio.Task[Any] | None, int]] = {}
"""The asyncio task and the depth of the open run blocks of each connection, see `_reserved()`."""


class Transaction:
    """Tasks that commit together with everything else on `conn`.

    `client.transaction()` commits at the end of its block. With `client.bind(conn)` the application
    commits. `await tx.conn.execute(sql, params)` runs your own SQL in the same transaction.
    """

    def __init__(self, client: Client, conn: Any, *, owned: bool, user: Any = None) -> None:  # noqa: ANN401
        self.conn = conn
        self._client = client
        self._owned = owned  # Fronta commits, so it knows when the hints can go out
        self._hints: set[Hint] = set()
        self._open_runs = 0
        self._ended = False
        self._closed_runs: set[int] = set()  # for one hint to all running tasks of each
        self._connection = id(conn if user is None else user)  # shared by handles, see _reserved()

    async def enqueue[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        *,
        retries: int | None = None,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        limit_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        """`Client.enqueue` as a part of this transaction."""
        return await self._enqueue(
            task,
            input,
            None,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )

    @contextlib.asynccontextmanager
    async def run(self, workflow: Workflow, id: str) -> AsyncIterator[Run]:
        """`Client.run` as a part of this transaction. An error in the block undoes only the block.

        The run stays locked until the transaction ends.
        """
        client = self._client
        async with (
            self._reserved(),
            client._advised(),
            client.store.atomic(self.conn),
            self._run(workflow, id) as run,
        ):
            self._open_runs += 1
            try:
                yield run
            finally:
                self._open_runs -= 1

    @contextlib.asynccontextmanager
    async def _run(self, workflow: Workflow, id: str) -> AsyncIterator[Run]:
        self._check_active()
        check_run_id(id)
        name = workflow_name(workflow)
        async with self._client._in_use_by_others(f"{id!r} of {name!r}"):
            row = await self._client.store.open_run(self.conn, name, id)
        async with Run(self, row, workflow)._block() as run:
            yield run

    async def _close_run(self, run: RunRow) -> None:
        """Close a locked run; its open tasks are cancelled at the commit."""
        await self._client.store.close_run(self.conn, run)
        self._closed_runs.add(run.id)

    async def _apply(self, asked: Sequence[tuple[int, UUID]] = ()) -> set[int]:
        """Apply the recorded cancels, as the last write before each try to commit.

        The store has the only record of them: other handles of this connection can add some, a
        savepoint can undo some, and a commit that fails leaves them for the next try. `asked`: the
        leases of `decide_start` questions. Returns those that are not valid any more.
        """
        applied, stale = await self._client.store.apply_cancels(self.conn, None, list(asked))
        self._wake_at_the_end(self._client._cancelled(applied, self._closed_runs))
        return stale

    async def _cancelling(self, tasks: Sequence[NewTask]) -> set[int]:
        """What this transaction cancels, if a key could belong to it: that one is not free yet."""
        if all(task.key is None for task in tasks):
            return set()
        return await self._client.store.pending_cancels(self.conn)

    @contextlib.asynccontextmanager
    async def _reserved(self) -> AsyncIterator[None]:
        """The block of a run is a savepoint, so the connection belongs to its task until its end.

        Another task would write into it, or end its own block first: on SQLite that commits the
        wrong one. So all handles of this connection refuse the others, also of other clients.
        """
        self._check_active()
        owner, depth = _RUN_BLOCKS.get(self._connection, (asyncio.current_task(), 0))
        _RUN_BLOCKS[self._connection] = (owner, depth + 1)
        try:
            yield
        finally:
            if depth:
                _RUN_BLOCKS[self._connection] = (owner, depth)
            else:
                del _RUN_BLOCKS[self._connection]

    def _check_user(self) -> None:
        owner, _ = _RUN_BLOCKS.get(self._connection, (None, 0))
        if owner not in (None, asyncio.current_task()):
            msg = (
                "another task has a run block open in this transaction: use a transaction in one"
                " task at a time, or give each task a transaction of its own"
            )
            raise RuntimeError(msg)

    def _check_active(self) -> None:
        if self._ended:
            msg = "the transaction has ended"
            raise RuntimeError(msg)
        self._check_user()
        if not self._owned:
            self._open_transactions = self._client._check_open()

    def _wake_at_the_end(self, hints: Iterable[Hint]) -> None:
        if self._owned:
            self._hints.update(hints)
        else:
            self._open_transactions.add(self.conn, hints)

    async def _enqueue[I: BaseModel](
        self,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        run: Run | None,
        **options: Any,  # noqa: ANN401  # the options of `enqueue`
    ) -> int:
        self._check_active()
        return await self._add(_new_task(self._client.settings, task, input, **options), run)

    async def _add(self, new: NewTask, run: Run | None) -> int:
        if run is not None:
            new = _of_run(new, run)
        async with self._client._advised():
            cancelling = await self._cancelling([new])
            task_id = await self._client.store.enqueue(self.conn, new)
        if task_id in cancelling:
            raise key_cancelled(task_id, new)
        self._wake_at_the_end(_queued(new.type))
        return task_id

    async def enqueue_many[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        inputs: Sequence[I | Mapping[str, Any]],
        *,
        retries: int | None = None,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | Sequence[str | None] | None = None,
        limit_key: str | Sequence[str | None] | None = None,
        metadata: JSON = None,
    ) -> list[int]:
        """`Client.enqueue_many` as a part of this transaction."""
        return await self._enqueue_many(
            task,
            inputs,
            None,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )

    async def _enqueue_many[I: BaseModel](
        self,
        task: TaskDefinition[I, Any],
        inputs: Sequence[I | Mapping[str, Any]],
        run: Run | None,
        **options: Any,  # noqa: ANN401  # the options of `enqueue_many`
    ) -> list[int]:
        waits = self._client.store.waits(self.conn)
        new = await _new_tasks(self._client.settings, task, inputs, waits=waits, **options)
        self._check_active()
        if run is not None:
            await run._check_open()
            new = [_of_run(one, run) for one in new]
        store = self._client.store
        async with self._client._advised():
            cancelling = await self._cancelling(new)
            async with store.atomic(self.conn) if cancelling else contextlib.nullcontext():
                ids = await store.enqueue_many(self.conn, new)
                if found := [n for n, task_id in enumerate(ids) if task_id in cancelling]:
                    raise key_cancelled(ids[found[0]], new[found[0]])
        self._wake_at_the_end(_queued(task.name))
        return ids


class Batch(Transaction):
    """Events of a feed, locked for this consumer until `ack()`."""

    def __init__(self, client: Client, conn: Any, name: str, events: list[TaskEvent]) -> None:  # noqa: ANN401
        super().__init__(client, conn, owned=True)
        self.name, self.events = name, events
        self._seqs = [event.seq for event in events]  # the application can change `events`

    async def ack(self) -> None:
        """Delete the events and commit, together with the tasks and writes of this batch."""
        if self._ended:
            msg = "batch is no longer active"
            raise RuntimeError(msg)
        if self._open_runs:
            msg = "call ack() after the block of batch.run(): the end of the block saves the run"
            raise RuntimeError(msg)
        await self._apply()
        await self._client.store.ack(self.conn, self.name, self._seqs)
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
                    await store.wait_for_events(self.conn, LOOK_S)
        except BaseException:
            await self._abandon()
            raise
        await self._rollback()
        raise StopAsyncIteration


class Client:
    """One database. Create it once, open it once and share it in the whole application.

    `dsn` is a PostgreSQL connection string, `sqlite:///app.db` for a file (four slashes for an
    absolute path) or `sqlite://` for a private temporary file, for tests.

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
        self._loop: asyncio.AbstractEventLoop | None = None  # while it is open
        self._bound: OpenTransactions | None = None  # a new one for each time that it is open
        self._streams: StreamReaders | None = None  # the same

    @cached_property
    def settings(self) -> Settings:
        """Resolved on first use: importing a module that creates a Client needs no environment."""
        settings = Settings() if self._settings is None else self._settings  # type: ignore[call-arg]  # Field defaults
        return settings if self._dsn is None else settings.model_copy(update={"dsn": self._dsn})

    @cached_property
    def store(self) -> Store[Any]:
        """The database behind this client. Internal: use the methods of the client.

        Only the module of this database is loaded: a program with SQLite does not import psycopg.
        """
        if (self.settings.dsn or "").startswith("sqlite:"):
            from fronta.sqlite import SqliteStore  # noqa: PLC0415

            return SqliteStore(self.settings)
        from fronta.postgres import PostgresStore  # noqa: PLC0415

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
                self._loop = asyncio.get_running_loop()
                self._bound = OpenTransactions(self.store.in_transaction, self._wake)
                self._streams = StreamReaders(self.store)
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
                if self._users == 0 and self._bound is not None:
                    self._bound.close()
                    if self._streams is not None:
                        await self._streams.close()
                    self._loop = self._bound = self._streams = None
                    await self.store.close(immediate=immediate)

    def _check_open(self) -> OpenTransactions:
        if self._bound is None:
            msg = "the client is not open: use `async with client:` or `await client.open()`"
            raise RuntimeError(msg)
        if asyncio.get_running_loop() is not self._loop:
            msg = "the client works only on the event loop that opened it"
            raise RuntimeError(msg)
        return self._bound

    async def __aenter__(self) -> Self:
        return await self.open()

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def init(self) -> None:
        """Create the database schema, like `fronta db init`. Safe to repeat."""
        await self.store.init()

    @contextlib.asynccontextmanager
    async def _advised(self) -> AsyncIterator[None]:
        """If a statement does not find a table, look if the schema of this release is there.

        Not for the worker: it has checked the schema at its start, and a database that somebody
        restores while it runs is an outage for it.
        """
        store = self.store
        try:
            yield
        except store.NOT_FOUND_ERRORS as exc:
            if not isinstance(exc, store.TEMPORARY_ERRORS):
                with contextlib.suppress(*store.ERRORS):  # the first error says more
                    async with store.short() as conn:
                        await store.check_schema(conn)
            raise

    @contextlib.asynccontextmanager
    async def _short(self) -> AsyncIterator[Any]:
        """One operation for the application, which must hear if the schema is missing."""
        async with self._advised(), self.store.short() as conn:
            yield conn

    # ------------------------------------------------------------------ enqueue

    async def enqueue[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        *,
        retries: int | None = None,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        limit_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        """Add a task and commit. Returns its id, or the id of the active task with this `key`.

        The task starts at most `1 + retries` times, whatever stops it: an error, a timeout or the
        loss of its worker. Some errors permit no retry, see `Reason`. A shutdown uses no start:
        the task is queued again at once. Without `retries`, the number of the definition counts.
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
                limit_key=limit_key,
                metadata=metadata,
            )
        )

    async def _enqueue(self, new: NewTask) -> int:
        async with self._short() as conn:
            task_id = await self.store.enqueue(conn, new)
        self._wake(_queued(new.type))
        return task_id

    async def enqueue_many[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        inputs: Sequence[I | Mapping[str, Any]],
        *,
        retries: int | None = None,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | Sequence[str | None] | None = None,
        limit_key: str | Sequence[str | None] | None = None,
        metadata: JSON = None,
    ) -> list[int]:
        """Add a task for each input in one commit, or none. Returns the ids in the same order.

        `key` and `limit_key` are one value for all tasks, or a sequence with one for each input.
        An input whose key belongs to an active task, or to an input before it, gets the id of that
        task. The other options are those of `enqueue` and the same for all. A wrong input raises
        `InvalidInput` or `PayloadTooLarge` with its position. The tasks of one `priority` start in
        the order of the inputs.
        """
        new = await _new_tasks(
            self.settings,
            task,
            inputs,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )
        async with self._short() as conn:
            ids = await self.store.enqueue_many(conn, new)
        self._wake(_queued(task.name))
        return ids

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[Transaction]:
        """Commit tasks and your own writes together at the end of the block, or nothing."""
        async with self._advised(), self._transaction() as tx:
            yield tx

    @contextlib.asynccontextmanager
    async def _transaction(
        self, *, workflow: bool = False, limit: asyncio.Timeout | None = None
    ) -> AsyncIterator[Transaction]:
        async with self.store.long(workflow=workflow, limit=limit) as conn:
            tx = Transaction(self, conn, owned=True)
            try:
                yield tx
                await tx._apply()
            finally:
                tx._ended = True
        self._wake(tx._hints)

    @contextlib.asynccontextmanager
    async def run(self, workflow: Workflow, id: str) -> AsyncIterator[Run]:
        """Open the run of this workflow with this id, or create it, and commit at the end.

        Changes of `run.state`, new tasks and retries commit together, or nothing after an error.
        The run is locked: others who open it wait, and so does `on_events`. Keep the block short.
        `TimeoutError`: somebody else had it for longer than `statement_timeout_s`.

        `workflow` is an object of your class, like the one in `Worker(workflows=[...])`.
        """
        async with self.transaction() as tx, tx._run(workflow, id) as run:
            yield run

    @contextlib.asynccontextmanager
    async def _in_use_by_others(self, run: str) -> AsyncIterator[None]:
        """Who opens a run waits for its lock, but not for ever."""
        limit = self.settings.statement_timeout_s
        try:
            async with asyncio.timeout(limit):
                yield
        except TimeoutError:
            msg = f"run {run} is in use for longer than {limit:g} s"
            raise TimeoutError(msg) from None

    def bind(self, conn: Any) -> Transaction:  # noqa: ANN401  # the driver connection
        """Join a transaction of the application, which commits it.

        `conn` is the connection to the database of this client: the `AsyncConnection` of psycopg,
        or for SQLite the one of `aiosqlite` or `sqlite3`. Fronta changes nothing on it. The client
        must be open: it wakes the workers from its own connection, some milliseconds after the end
        of the transaction.
        """
        self._check_open()
        return Transaction(self, self.store.join(conn), owned=False, user=conn)

    def _wake(self, hints: Iterable[Hint]) -> None:
        """After a commit: workers of this process wake directly, the others through the store."""
        hints = list(hints)
        for listener in self._listeners:
            for hint in hints:
                listener(hint)
        self.store.wake(hints)

    def _announce(self, applied: Iterable[Applied]) -> None:
        """After a commit of the worker."""
        self._wake(self._news(applied))

    def _cancelled(self, applied: Iterable[Applied], closed_runs: Container[int] = ()) -> set[Hint]:
        """After a commit with cancels: news, and the requests to running tasks."""
        hints = set()
        for task in applied:
            if task.state is not State.RUNNING:
                hints |= self._news([task])
            elif task.run_id in closed_runs:
                hints.add(Hint("cancel_run", str(task.run_id)))
            else:
                hints.add(Hint("cancel", str(task.id)))
        return hints

    def _news(self, applied: Iterable[Applied]) -> set[Hint]:
        """New states for feeds, queued tasks, free limits and events of runs."""
        hints = set()
        for task in applied:
            hints.add(Hint("feed", task.state))
            if task.state is State.QUEUED:
                hints.add(Hint("task", task.type))
            if task.limit is not None:
                hints.add(Hint("limit", task.limit))
            if task.workflow is not None:
                hints.add(Hint("run", task.workflow))
        return hints

    # ------------------------------------------------------------------ tasks

    async def get_task(self, id: int) -> TaskRow:
        """The latest state of a task; raises `TaskNotFound` when it is absent or purged."""
        async with self._short() as conn:
            row = await self.store.get_task(conn, id)
        if row is None:
            msg = f"no task {id}"
            raise TaskNotFound(msg)
        return row

    async def stream(self, id: int, *, after: str | None = None) -> AsyncIterator[StreamChunk]:
        """What the task writes with `ctx.stream`: first the text until now, then live, to its end.

        It ends when the task has ended. After a lost connection, `after` (the `position` of the
        last chunk) continues there. Many readers in one process cost the database one query.
        """
        self._check_open()
        assert self._streams is not None  # noqa: S101  # the client is open
        chunks = self._streams.read(id, after)
        while True:
            async with self._advised():
                chunk = await anext(chunks, None)
            if chunk is None:
                return
            yield chunk

    async def list_tasks(  # noqa: PLR0913  # one parameter for each filter
        self,
        *,
        type: str | None = None,
        state: State | str | None = None,
        key: str | None = None,
        run_id: int | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> list[TaskSummary]:
        """Newest first. `run_id`: a `RunRow.id`. `before`: the last id of the previous page."""
        known = None if state is None else State(state)
        flt = TaskFilter(type, known, key, before, limit, run_id)
        async with self._short() as conn:
            return await self.store.list_tasks(conn, flt)

    async def cancel(self, id: int) -> State:
        """Cancel a queued task at once, or ask a running one to stop. Returns its state."""
        async with self._short() as conn:
            applied, _ = await self.store.apply_cancels(conn, [id], [])
        if not applied:
            row = await self.get_task(id)
            msg = f"task {id} is {row.state.value}"
            raise NotCancellable(msg)
        self._wake(self._cancelled(applied))
        return applied[0].state

    async def requeue(self, id: int) -> None:
        """Start a failed or cancelled task once more, now. This attempt has no retries.

        Not for the task of a run: only its workflow decides, with `run.retry`.
        """
        async with self._short() as conn:
            task_type = await self.store.requeue(conn, id)
        self._wake(_queued(task_type))

    # ------------------------------------------------------------------ operation

    async def pause(self, *, task: str | None = None, tag: str | None = None) -> None:
        """Start no more tasks of this type, or of all types with this tag. Running tasks continue.

        From the return of this call on, no worker starts such a task, also of a type that is
        published later.
        """
        await self._set_paused(task, tag, paused=True)

    async def resume(self, *, task: str | None = None, tag: str | None = None) -> None:
        """End one pause. A type runs again when neither its name nor one of its tags is paused."""
        await self._set_paused(task, tag, paused=False)

    async def _set_paused(self, task: str | None, tag: str | None, *, paused: bool) -> None:
        name = tag if task is None else task
        if name is None or (task is not None and tag is not None):
            msg = "give exactly one of `task` and `tag`"
            raise TypeError(msg)
        check_name(name, "tag" if task is None else "task type name")
        kind: Literal["task", "tag"] = "tag" if task is None else "task"
        async with self._short() as conn:
            types = await self.store.set_paused(conn, kind, name, paused)
        if not types:
            log.warning("no worker has published a task type with the %s %r yet", kind, name)
        self._wake([Hint("task", type) for type, stopped in types.items() if not stopped])

    async def set_limit(  # noqa: PLR0913  # the public signature: one keyword for each number
        self,
        name: str,
        *,
        rate: float | None = None,
        per: timedelta = timedelta(seconds=1),
        burst: int | None = None,
        running: int | None = None,
        running_per_key: int | None = None,
    ) -> None:
        """Set the limit for all task types that name it. It replaces all values of the limit.

        `rate` tasks start in each `per`, and up to `burst` at the same moment (default: 100 ms of
        the rate, at least 1). `running` tasks run at once, and `running_per_key` for each
        `limit_key`. A limit without numbers does not restrict its tasks.

        Call it from a deployment script or with `fronta limit set`. At each start of the
        application it would overwrite a value that an operator has changed.
        """
        limit = NewLimit(name, rate, per, burst, running, running_per_key)
        async with self._short() as conn:
            await self.store.set_limit(conn, limit)
        self._wake([Hint("limit", name)])
        await self._return_parked()

    async def limits(self) -> list[LimitRow]:
        """All limits by name, with their use now.

        Also those that a task type names and nobody has set (`is_set` is false): its tasks wait.
        """
        async with self._short() as conn:
            return await self.store.limits(conn)

    async def set_schedule[I: BaseModel](  # noqa: PLR0913  # the options of `enqueue`
        self,
        name: str,
        cron: str,
        task: TaskDefinition[I, Any],
        input: I | Mapping[str, Any],
        *,
        timezone: str = "UTC",
        jitter: timedelta | float = 0,
        retries: int | None = None,
        priority: int = 0,
        limit_key: str | None = None,
        metadata: JSON = None,
    ) -> None:
        """Start the task at the times of a cron expression: `0 3 * * mon-fri` or `*/15 * * * *`.

        Call it at each deployment, like `set_limit`: the same values change nothing, and new ones
        replace the task that waits for its time. One that is due or runs goes on.

        `jitter` delays each start by a random time between 0 and this one (seconds), so that many
        schedules with the same expression do not start at the same moment.

        There is one task at a time: its end, after all retries, plans the next one. Times that pass
        until then are left out. If no worker runs at a time, the task starts once, later.
        """
        new = _new_task(
            self.settings,
            task,
            input,
            retries=retries,
            priority=priority,
            run_at=None,
            key=None,
            limit_key=limit_key,
            metadata=metadata,
        )
        jitter_s = jitter.total_seconds() if isinstance(jitter, timedelta) else float(jitter)
        await schedule.set_schedule(
            self, name, new, cron=cron, timezone=timezone, jitter_s=jitter_s
        )

    async def remove_schedule(self, name: str) -> None:
        """End a schedule, if there is one. Its task that is due or runs goes on."""
        await schedule.remove_schedule(self, name)

    async def _return_parked(self) -> int:
        """Return the parked tasks that no completion returns. Without rare events: none."""
        store, returned = self.store, 0
        while True:
            async with store.short() as conn:
                types = await store.unpark_unlimited(conn)
            if not types:
                break
            returned += sum(types.values())
            self._wake([Hint("task", type) for type in types])
        async with store.short() as conn:
            keys = await store.check_limits(conn)
        for start in range(0, len(keys), _UNPARK_KEYS):
            async with store.short() as conn:
                limits = await store.unpark(conn, keys[start : start + _UNPARK_KEYS])
            returned += sum(limits.values())
            self._wake([Hint("limit", name) for name in limits])
        return returned

    async def list_runs(
        self,
        *,
        workflow: str | None = None,
        id: str | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> list[RunRow]:
        """Newest first. It locks nothing and creates nothing.

        `workflow`: its stored name. `id`: the one of `run`, so there is at most one run for each
        workflow. `before`: the last `RunRow.id` of the page before.
        """
        if workflow is not None:
            check_name(workflow, "workflow name")
        if id is not None:
            check_run_id(id)
        async with self._short() as conn:
            return await self.store.list_runs(conn, workflow, id, before, limit)

    async def cancel_run(self, id: int) -> None:
        """Cancel all open tasks of a run and close it for good, like `Run.cancel`.

        The run of a schedule stays open: this removes the schedule, until it is set again.

        `id`: a `RunRow.id`, so this needs no object of the workflow. A run that is cancelled
        already stays as it is. It waits for `on_events` and for others who have opened the run;
        `TimeoutError`: for longer than `statement_timeout_s`.
        """
        async with self.transaction() as tx, self._in_use_by_others(str(id)):
            locked = await self.store.lock_run(tx.conn, id)
            if locked is None:
                msg = f"no run {id}"
                raise RunNotFound(msg)
            row = locked[0]
            if row.workflow == schedule.Schedules.name:
                async with Run(tx, row, schedule.Schedules())._block() as run:
                    await schedule.cancel(run)
            elif row.cancelled_at is None:
                await tx._close_run(row)

    async def _get_run(self, id: int) -> RunDetail:
        """For the server and the CLI: the run with this `RunRow.id`, without a lock."""
        async with self._short() as conn:
            run = await self.store.get_run(conn, id)
        if run is None:
            msg = f"no run {id}"
            raise RunNotFound(msg)
        return run

    async def stats(self) -> Stats:
        """The active tasks of each type, why they wait, and what else may need an operator."""
        async with self._short() as conn:
            return _STATS.validate_python(await self.store.stats(conn))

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

            async with client.subscribe("my-feed") as feed:
                async for batch in feed:
                    ...  # use batch.events
                    await batch.ack()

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
        async with self._short() as conn:
            await self.store.unregister(conn, name)


def _new_task[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
    settings: Settings,
    task: TaskDefinition[I, Any],
    input: I | Mapping[str, Any],
    *,
    retries: int | None,
    priority: int,
    run_at: datetime | None,
    key: str | None,
    limit_key: str | None,
    metadata: JSON,
) -> NewTask:
    check_definition(task)
    return NewTask(
        type=task.name,
        input_json=task.encode_input(input, settings.payload_cap),
        retries=task.retries if retries is None else retries,
        priority=priority,
        run_at=run_at,
        key=key,
        limit_key=limit_key,
        metadata_json=encode_metadata(metadata, settings.progress_cap),
    )


def _of_run(task: NewTask, run: Run) -> NewTask:
    return replace(task, run_id=run._row.id, workflow=run._row.workflow, gate=run._gate)


async def _new_tasks[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
    settings: Settings,
    task: TaskDefinition[I, Any],
    inputs: Sequence[I | Mapping[str, Any]],
    *,
    retries: int | None,
    priority: int,
    run_at: datetime | None,
    key: str | Sequence[str | None] | None,
    limit_key: str | Sequence[str | None] | None,
    metadata: JSON,
    waits: bool = True,
) -> list[NewTask]:
    check_definition(task)
    common = NewTask(
        type=task.name,
        input_json="",
        retries=task.retries if retries is None else retries,
        priority=priority,
        run_at=run_at,
        metadata_json=encode_metadata(metadata, settings.progress_cap),
    )
    keys = _for_each_input(key, "key", len(inputs))
    limit_keys = _for_each_input(limit_key, "limit_key", len(inputs))
    new = []
    size = 0
    pause_at = time.monotonic() + _ENCODE_SLICE_S
    for n, input in enumerate(inputs):
        try:
            text = task.encode_input(input, settings.payload_cap)
            size += codec.utf8_len(text)
            if size > _MAX_CALL_BYTES:
                msg = (
                    f"one call takes at most {_MAX_CALL_BYTES // MIB} MiB of inputs; use several"
                    " calls, in one `client.transaction()` if they belong together"
                )
                raise PayloadTooLarge(msg)
            new.append(replace(common, input_json=text, key=keys[n], limit_key=limit_keys[n]))
        except (FrontaError, ValueError, TypeError) as exc:
            error = PayloadTooLarge if isinstance(exc, PayloadTooLarge) else InvalidInput
            msg = f"inputs[{n}]: {exc}"
            raise error(msg) from exc
        if waits and time.monotonic() > pause_at:
            await asyncio.sleep(0)
            pause_at = time.monotonic() + _ENCODE_SLICE_S
    return new


def _for_each_input(
    value: str | Sequence[str | None] | None, what: str, count: int
) -> Sequence[str | None]:
    if value is None or isinstance(value, str):
        return [value] * count
    if len(value) != count:
        msg = f"{what} has {len(value)} values for {count} inputs; give one for each, or one text"
        raise InvalidInput(msg)
    return value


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
