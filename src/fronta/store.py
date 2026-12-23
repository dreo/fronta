"""The store boundary: everything that Fronta needs from a database.

A store owns its SQL, its connections and its commits. `tx` is its handle of one connection: a
statement commits at once on a handle of `short()` or `reserved()`, and with the surrounding
transaction on a handle of `long()` or `join()`. An operation with several statements is atomic in
both cases. Application code runs its own SQL on the same handle: `await tx.execute(sql, params)`.

Every write of a running attempt is fenced by its token: the first committed transition wins, and a
write that comes too late changes nothing and is missing in the answer.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol

from fronta.errors import KeyInUse, NotRequeueable, TaskNotFound
from fronta.model import State, StreamNews

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager
    from datetime import datetime
    from uuid import UUID

    from fronta.model import (
        Applied,
        Claim,
        Completion,
        Hint,
        LimitRow,
        NewLimit,
        NewTask,
        PauseRow,
        Published,
        RunDetail,
        RunEvent,
        RunRow,
        StreamPart,
        StreamPlace,
        TaskEvent,
        TaskFilter,
        TaskRow,
        TaskSummary,
        TaskTypeRow,
        TaskTypeSpec,
        WorkflowStats,
    )


class RunChanged(Exception):
    """Somebody else has changed the run since it was read. Nothing of the block has happened.

    Only from a block of `long(workflow=True)`, if the store does not keep others away from the run
    until its first write. Do the same again at once: the store sees to it that it goes on.
    """


def key_in_use(owner_id: int, task: NewTask) -> KeyInUse:
    return KeyInUse(
        f"task {owner_id} of type {task.type!r} has the key {task.key!r} and is not a task of this"
        " run, so the run would never hear of it"
    )


def key_cancelled(owner_id: int, task: NewTask) -> KeyInUse:
    return KeyInUse(
        f"task {owner_id} of type {task.type!r} has the key {task.key!r}, and this transaction"
        " cancels it: the key is free only after the commit. Use another key, or no key and the id"
        " in `run.state`, or enqueue the new task when the event of the old one comes"
    )


def not_of_run(run: RunRow, task_id: int) -> TaskNotFound:
    return TaskNotFound(f"run {run.key!r} has no task {task_id}, or it was purged")


STREAM_ROWS = 1000
"""`read_streams` returns at most this number of parts for each place."""


STREAM_TASKS = 100


def stream_news(places: int, rows: Iterable[tuple[Any, ...]]) -> list[StreamNews]:
    """The answer of `read_streams`: place (from 1), known, ended, last run, run, start, text."""
    news = [StreamNews(known=False, ended=False, run=0, parts=[]) for _ in range(places)]
    for number, known, ended, last, *part in rows:
        parts = news[number - 1].parts
        if part[0] is not None:
            parts.append((part[0], part[1], part[2]))
        complete = len(parts) < STREAM_ROWS
        news[number - 1] = StreamNews(known, bool(ended) and complete, last, parts)
    return news


def retried(run: RunRow, task_id: int, outcome: str, task_type: str | None) -> str | None:
    """The answer of `Store.retry`. `outcome`: `missing`, `duplicate` or the state of the task."""
    if outcome == "duplicate":
        msg = f"task {task_id} has an active duplicate"
        raise NotRequeueable(msg)
    if outcome == "missing":
        raise not_of_run(run, task_id)
    if outcome == State.SUCCEEDED:
        msg = f"task {task_id} has succeeded; only failed or cancelled tasks can run again"
        raise NotRequeueable(msg)
    return task_type if outcome == State.QUEUED else None


class Store[TxT](Protocol):
    ERRORS: ClassVar[tuple[type[Exception], ...]]
    """Every error of the database driver."""

    TEMPORARY_ERRORS: ClassVar[tuple[type[Exception], ...]]
    """The database did not answer: the same call can work later. The write may have committed."""

    NOT_FOUND_ERRORS: ClassVar[tuple[type[Exception], ...]]
    """What a statement of Fronta raises, perhaps among other things, if the schema is missing."""

    # ------------------------------------------------------------------ connections

    async def open(self) -> None:
        """Connect, or fail now. A closed store can open again, also on another event loop."""

    async def close(self, *, immediate: bool = False) -> None:
        """Send the waiting hints (`immediate` drops them) and close the connections."""

    async def init(self) -> None:
        """Create or complete the schema. Works on a store that is not open."""

    async def check_schema(self, tx: TxT) -> None:
        """Raise `ConfigurationError` unless the schema is exactly the one of this release."""

    def short(self, *, fresh: bool = False) -> AbstractAsyncContextManager[TxT]:
        """One operation, one commit. Without an answer in time, it raises a temporary error.

        `fresh`: on a new connection, because the open ones do not answer.
        """

    def reserved(self, limit_s: float) -> AbstractAsyncContextManager[TxT]:
        """For lease renewals: never waits for `short()` or `long()` work, ends at the limit."""

    def long(
        self, *, workflow: bool = False, limit: asyncio.Timeout | None = None
    ) -> AbstractAsyncContextManager[TxT]:
        """A transaction that stays open over application code; it never takes a `short()` slot.

        `workflow`: for `on_events` and `decide_start` in a worker. Open transactions of the
        application do not keep them waiting. It can raise `RunChanged`. `limit` is the time limit
        of this code: if its first write must wait for other writers, the store stops the clock.

        It commits or it raises, also if the application has caught an error of the database.
        """

    def join(self, conn: Any) -> TxT:  # noqa: ANN401  # the driver connection of the application
        """The handle of a connection of the application, which owns the commit."""

    def atomic(self, tx: TxT) -> AbstractAsyncContextManager[None]:
        """After an error, nothing of this block stays, but the transaction around it can go on.

        If the connection commits each statement by itself, the block is one transaction.
        """

    def waits(self, tx: TxT) -> bool:
        """False: a call with this handle must not give control back to the event loop."""

    def in_transaction(self, tx: TxT) -> bool:
        """Whether a transaction is open on a handle of `join()`. Asks only local values."""

    # ------------------------------------------------------------------ hints

    def wake(self, hints: Iterable[Hint]) -> None:
        """Tell the other processes after a commit. Never blocks and never fails."""

    async def listen(self, on_hint: Callable[[Hint], None]) -> None:
        """Pass on the hints of all processes, except `feed`, until cancelled; survive outages.

        A hint of the kind `missed` comes whenever it starts to hear them.
        """

    # ------------------------------------------------------------------ tasks

    async def enqueue(self, tx: TxT, task: NewTask) -> int:
        """Insert a queued task, or return the active task with the same type and key.

        For a task of a run, an active task that is not of this run raises `KeyInUse`.
        """

    async def enqueue_many(self, tx: TxT, tasks: list[NewTask]) -> list[int]:
        """`enqueue` for many tasks, all or none. Returns the ids in the order of `tasks`.

        A task whose type and key belong to a task before it in the list gets the id of that one.
        The owner of a taken key was active at some moment of the call; it may have ended since.
        Tasks of one type wait in the order of the list. Two calls with the same keys never wait for
        each other in a circle, whatever the order of their tasks. `KeyInUse` as in `enqueue`.
        """

    async def claim(  # noqa: PLR0913  # every argument is a distinct input of the claim
        self,
        tx: TxT,
        types: list[str],
        worker: str,
        lease_s: float,
        count: int,
        *,
        workflows: Sequence[str] = (),
        token: UUID | None = None,
    ) -> Claim:
        """Start up to `count` due tasks with a full lease, in queue order.

        Only tasks whose type is not paused and whose limit permits one more start. It waits for no
        other worker.

        A task with a gate comes only if this is one of the `workflows`. It is claimed, but it has
        not started: `started_at` is None, and `attempt` does not count this one before
        `mark_started`. However many tasks of other gates wait, the claim does not become slower.

        `token` fences all attempts of this claim and must be new for each one. The rows do not have
        it. A caller that makes it can also give the tasks back if the answer gets lost.
        """

    async def next_wake(
        self, tx: TxT, types: list[str], since_s: float, *, workflows: Sequence[str] = ()
    ) -> float | None:
        """Seconds until the next task of these types can start; None: no time is known.

        Counts scheduled tasks, retries and the next token of a rate, also a time up to `since_s`
        ago: a claim that began before it cannot have seen it. All else gives a hint.
        """

    async def complete(self, tx: TxT, completions: list[Completion]) -> list[Applied]:
        """Settle at most 256 different attempts together.

        If a task of a run is finished then, its run gets an event in the same transaction, unless
        the run is closed. This never waits for the lock of the run. The same is true for `reap`
        and `apply_cancels`.

        It waits for rows in the order of the ids, as `mark_started`, `release_claim` and
        `apply_cancels` do. Only these short statements of Fronta hold task rows.

        A value that the database refuses fails only its own task, without a retry.
        """

    async def mark_started(
        self, tx: TxT, leases: list[tuple[int, UUID]], lease_s: float
    ) -> set[int]:
        """Record the start of claimed tasks with a gate, each with a full lease and one attempt.

        Returns the ids that may start now. The others have lost their lease, have a cancel request,
        are paused or have started before: give them back with `release`.
        """

    async def renew(
        self, tx: TxT, leases: list[tuple[int, UUID]], lease_s: float
    ) -> dict[tuple[int, UUID], bool | None]:
        """Extend the leases that are still valid: lease -> whether a cancel request waits.

        None: not extended now, because another transaction holds the row. It waits for nobody, so
        such a row does not keep the other leases from their renewal.
        """

    async def reap(self, tx: TxT, limit: int = 100) -> list[Applied]:
        """End attempts whose lease has ended as `worker_lost`.

        A task that waited for its `mark_started` goes back to the queue without a charge.
        """

    async def release_claim(self, tx: TxT, token: UUID) -> list[Applied]:
        """Give back all tasks of a claim whose answer got lost: none of them started.

        Waits for a claim that the database still runs.
        """

    async def set_progress(self, tx: TxT, task_id: int, token: UUID, progress_json: str) -> bool:
        """False: the attempt is not valid any more."""

    async def apply_cancels(
        self, tx: TxT, ids: list[int] | None, asked: list[tuple[int, UUID]]
    ) -> tuple[list[Applied], set[int]]:
        """Cancel tasks in the last statement before the commit; returns the changed tasks.

        `ids` None: the tasks that this transaction has recorded (`record_cancel`, `close_run`).
        A queued task ends, with its event, and the next parked task of its limit key comes back
        if the key has a free slot. A running one gets a request; an ended one stays. The tasks of
        `asked`, the leases of `decide_start` questions, are locked too, so that the answers
        written after it find a cancel; the second value has the questions whose lease is not
        valid any more. It locks only open tasks, in the order of the ids, and so waits for short
        statements of Fronta only: an ended task stays, also if a transaction retries it now.
        """

    async def requeue(self, tx: TxT, task_id: int) -> str:
        """Queue a failed or cancelled task for exactly one more start; returns its type.

        A task of a run raises `NotRequeueable`: only `retry` can start it again.
        """

    async def get_task(self, tx: TxT, task_id: int) -> TaskRow | None: ...

    async def list_tasks(self, tx: TxT, flt: TaskFilter) -> list[TaskSummary]:
        """Newest first, keyset by id: pass the last id seen as `before` for the next page."""

    # ------------------------------------------------------------------ operation

    async def publish_types(self, tx: TxT, specs: list[TaskTypeSpec]) -> list[Published]:
        """Publish all definitions or none."""

    async def get_task_types(self, tx: TxT) -> list[TaskTypeRow]: ...

    async def get_task_type(self, tx: TxT, name: str) -> TaskTypeRow | None: ...

    async def set_paused(
        self, tx: TxT, kind: Literal["task", "tag"], name: str, paused: bool
    ) -> dict[str, bool]:
        """Returns the known types with this name or tag: type -> whether it is paused now.

        After the commit no claim starts a task of a paused type.
        """

    async def set_limit(self, tx: TxT, limit: NewLimit) -> None:
        """Create a limit or replace all its values. The used part of the rate stays used."""

    async def limits(self, tx: TxT) -> list[LimitRow]:
        """All limits by name, also those that a task type names and nobody has set."""

    async def pauses(self, tx: TxT) -> list[PauseRow]: ...

    async def unpark_unlimited(self, tx: TxT) -> dict[str, int]:
        """Return up to 1000 parked tasks of types without a limit per key: type -> number."""

    async def check_limits(self, tx: TxT) -> list[tuple[str, str]]:
        """Find what no completion repairs: the (type, limit_key) of parked tasks with a free slot.

        Also corrects the buckets after the clock of the database was set back.
        """

    async def unpark(self, tx: TxT, keys: list[tuple[str, str]]) -> dict[str, int]:
        """Return the next tasks of these (type, limit_key) to the queue: limit -> number.

        It takes the first ones that no other statement holds, up to the free slots of each key.
        """

    async def stats(self, tx: TxT) -> dict[str, Any]:
        """The fields of `Stats` as JSON, all from one snapshot."""

    async def purge_tasks(self, tx: TxT, retention_s: float, batch: int) -> int:
        """Delete up to `batch` old terminal tasks; returns their number.

        The tasks of a run stay while the run has undelivered events.
        """

    async def purge_streams(self, tx: TxT, retention_s: float) -> int:
        """Delete the live text of up to `STREAM_TASKS` tasks that ended before, or are gone.

        Returns the number of its parts; 0: there is no more.
        """

    async def write_stream(self, tx: TxT, parts: list[StreamPart]) -> None:
        """Store the text of the tasks whose token is still valid, and forget what it replaces."""

    async def read_streams(self, tx: TxT, places: list[StreamPlace]) -> list[StreamNews]:
        """What is new after each place, in this order."""

    async def purge_events(self, tx: TxT, retention_s: float, batch: int) -> dict[str, int]:
        """Delete up to `batch` old feed events: subscription -> number."""

    # ------------------------------------------------------------------ runs
    #
    # `open_run`, `lock_run` and `next_run` lock the run until the transaction ends, so only one
    # caller works on it. All other operations with a `run` need this lock.

    async def open_run(self, tx: TxT, workflow: str, key: str) -> RunRow:
        """Lock the run, or create it. Waits for its holder and returns what that one committed."""

    async def lock_run(self, tx: TxT, run_id: int) -> tuple[RunRow, datetime] | None:
        """The same for a run that must exist, known by its `RunRow.id`. None: there is none.

        With the time of the database after the wait.
        """

    async def next_run(self, tx: TxT, workflow: str, after: int) -> RunRow | None:
        """Lock the next run with undelivered events, in a cycle over the ids after `after`.

        It waits for nobody: it skips locked runs, and runs that wait after `fail_run`.
        """

    async def has_events(self, tx: TxT, workflow: str) -> bool:
        """Whether a run of this workflow has undelivered events. It locks nothing."""

    async def run_events(
        self, tx: TxT, run: RunRow, limit: int, max_bytes: int
    ) -> tuple[list[int], list[RunEvent]]:
        """The first undelivered events of a run, at least one if there is any.

        The numbers are for `save_run`. There can be more numbers than events: the event of a task
        that was started again or deleted since then is only a number. `max_bytes` limits the JSON
        text of the inputs, results and errors.
        """

    async def save_run(self, tx: TxT, run: RunRow, state_json: str | None, seqs: list[int]) -> None:
        """Store the state (None: it did not change) and delete the delivered events.

        With events, this also ends a series of failures.
        """

    async def fail_run(self, tx: TxT, run: RunRow, seqs: list[int], error_json: str) -> float:
        """Record that the delivery of these events failed. Returns the seconds until the next try.

        0.5, 1, 2 and so on, up to 60. The delivery was rolled back before, so the caller has no
        lock any more. If somebody else works on the run now, or has delivered the events since
        then, it records nothing and returns 0.
        """

    async def retry(
        self,
        tx: TxT,
        run: RunRow,
        task_id: int,
        *,
        finished_at: datetime | None,
        delay_s: float,
    ) -> str | None:
        """Queue a failed or cancelled task of this run for one more start; returns its type.

        Its undelivered event is dropped. If the run has no other, its error is solved too. None:
        the task is active, or it has finished again since `finished_at`; such a task gets no lock.
        `TaskNotFound`: the run has no such task.
        `NotRequeueable`: it has succeeded, or an active task has its key.
        """

    async def record_cancel(self, tx: TxT, run: RunRow, task_id: int) -> bool:
        """Record the cancel of a task of this run for `apply_cancels` at the commit; no lock.

        False: the task has ended. `TaskNotFound`: the run has no such task. A rollback, also of a
        savepoint, undoes it.
        """

    async def close_run(self, tx: TxT, run: RunRow) -> None:
        """Close the run for good, drop its events, and record the cancel of its open tasks."""

    async def pending_cancels(self, tx: TxT) -> set[int]:
        """The tasks whose cancel this transaction has recorded; `apply_cancels` empties it."""

    async def cancelling(self, tx: TxT, ids: list[int]) -> set[int]:
        """Those of these tasks whose cancel this transaction has recorded, or that have a request.

        For `decide_start`, in the transaction that has the lock of their run.
        """

    async def list_runs(
        self, tx: TxT, workflow: str | None, key: str | None, before: int | None, limit: int
    ) -> list[RunRow]:
        """Newest first, keyset by id."""

    async def get_run(self, tx: TxT, run_id: int) -> RunDetail | None:
        """One run, known by its `RunRow.id`, with its events and tasks. It locks nothing."""

    async def workflow_backlog(self, tx: TxT, types: list[str]) -> list[WorkflowStats]:
        """Undelivered events, failing runs and tasks with a gate that wait for a worker.

        For each workflow that has any. The tasks: due ones of these types, if neither a pause nor a
        limit holds up the type, and no task of this type and workflow runs.
        """

    async def purge_runs(
        self, tx: TxT, retention_s: float, run_retention_s: float, batch: int
    ) -> int:
        """Delete old runs without open tasks; returns their number.

        Cancelled ones after `retention_s`. Others after `run_retention_s` without an opening or an
        event, and only without undelivered events.
        """

    # ------------------------------------------------------------------ feeds

    def feed(self) -> AbstractAsyncContextManager[TxT]:
        """The connection of one consumer, which hears feed hints from the start."""

    async def register(
        self,
        tx: TxT,
        name: str,
        states: list[str],
        types: list[str] | None,
        backfill: bool | float,
    ) -> UUID | None:
        """Create or update a subscription and finish its pending backfill.

        Returns its generation, or None if the subscription was removed or replaced meanwhile.
        """

    async def next_events(
        self, tx: TxT, name: str, generation: UUID, limit: int
    ) -> list[TaskEvent] | None:
        """Begin a delivery: the events stay locked until `ack()` or `rollback()`.

        An empty list leaves no transaction open. None: the subscription was removed or replaced.
        """

    async def wait_for_events(self, tx: TxT, timeout_s: float) -> None:
        """Return at the next feed hint or after the timeout."""

    async def ack(self, tx: TxT, name: str, seqs: list[int]) -> None:
        """Delete the events and commit the delivery with everything written on `tx`."""

    async def rollback(self, tx: TxT) -> None:
        """End a delivery without ack, if there is one."""

    async def unregister(self, tx: TxT, name: str) -> None:
        """Remove a subscription with its events, after deliveries and transitions in flight."""
