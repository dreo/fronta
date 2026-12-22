"""Workflows: classes of the application that decide what happens after a task has finished.

A workflow has runs. `client.run(workflow, id)` opens one, and the worker opens it for the events of
its tasks. In both cases the run is locked, and its state, its new tasks and its retries commit in
one transaction.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, Self

from fronta import codec
from fronta.errors import CancelNeedsFronta, InvalidInput, RunClosed, StateTooLarge
from fronta.model import Hint, State, check_key, check_name, check_run_at

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence

    from pydantic import BaseModel

    from fronta.client import Transaction
    from fronta.definitions import TaskDefinition
    from fronta.model import JSON, RunEvent, RunRow, TaskRow


@dataclass(frozen=True, slots=True)
class RunAt:
    """Answer of `decide_start`: not before this time. Then it is asked again.

    A time that has passed permits the start.
    """

    time: datetime

    def __post_init__(self) -> None:
        check_run_at(self.time)


@dataclass(frozen=True, slots=True)
class Stop:
    """Answer of `decide_start`: cancel the task. Its `error` gets the reason as the message."""

    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.reason, str):
            msg = f"the reason of Stop must be a text, got {self.reason!r}"
            raise InvalidInput(msg)


class Workflow(Protocol):
    """What a workflow class needs. It does not have to inherit from this one.

    It can also have `async def decide_start(self, run: Run, task: TaskRow) -> RunAt | Stop | None`.
    Then a worker asks it before each start of a task of the run, also before a retry: None permits
    the start. It can change `run.state` and enqueue tasks like `on_events`, and the same rules are
    true for it: these changes commit before the task starts, and the same question can come again
    after an error, a crash or a pause. After an error, the task waits 10 s and does not start.

    The class name is the stored name of the workflow. `name = "report"` in the class replaces it;
    then the class can get another name while it has open runs.
    """

    async def on_events(self, run: Run, events: list[RunEvent]) -> None:
        """Tasks of this run have finished. Change `run.state`, enqueue tasks or retry some.

        All of it commits together with the events, so the database effects of one event happen
        once. After an error or a crash the same events come again: do not call other services
        here, enqueue a task that does it.
        """


async def _no_decision(run: Run, task: TaskRow) -> RunAt | Stop | None:
    """For a class without the method, also if it had one when the task was added."""


def decide_start(workflow: Workflow) -> Callable[[Run, TaskRow], Awaitable[object]]:
    decide: Callable[[Run, TaskRow], Awaitable[object]]
    decide = getattr(workflow, "decide_start", _no_decision)
    return decide


def workflow_name(workflow: Workflow) -> str:
    """The stored name of a workflow; raises `TypeError` for something that is none."""
    if isinstance(workflow, type) or not callable(getattr(workflow, "on_events", None)):
        msg = f"a workflow is an object with `async def on_events(run, events)`, got {workflow!r}"
        raise TypeError(msg)
    if not callable(getattr(workflow, "decide_start", _no_decision)):
        msg = f"`decide_start` of {type(workflow).__name__} must be a method"
        raise TypeError(msg)
    name = getattr(type(workflow), "name", type(workflow).__name__)
    if not isinstance(name, str):
        msg = f"`name` of the workflow class {type(workflow).__name__} must be a text, got {name!r}"
        raise TypeError(msg)
    check_name(name, "workflow name")
    return name


class Run:
    """One run of a workflow, locked for this transaction. Use it only until its block ends."""

    id: str
    """The id from `client.run(workflow, id)`."""
    state: dict[str, Any]
    """JSON values of your own. Changes are stored when the block or `on_events` ends."""
    cancelled: bool
    """`cancel()` was called, now or before. After the rollback of your own savepoint around it, the
    next call on the run finds out that the run is open again."""

    def __init__(self, tx: Transaction, row: RunRow, workflow: Workflow) -> None:
        self.id, self.state, self.cancelled = row.key, row.state, row.cancelled_at is not None
        self._tx, self._row = tx, row
        self._gate = row.workflow if hasattr(workflow, "decide_start") else None
        self._stored_state = codec.encode(row.state)
        self._ended = False

    @property
    def conn(self) -> Any:  # noqa: ANN401  # as `Transaction.conn`
        """The connection of this transaction, for your own SQL: it commits with the run, or not.

        Do not commit or roll back yourself. An error in your SQL undoes the whole call.
        """
        self._check_active()
        return self._tx.conn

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
        """Add a task to this run, with the options of `Client.enqueue`. Returns its id.

        When it has finished for good, `on_events` gets its event. If an active task of this run has
        the `key`, its id comes back; if the task of somebody else has it, `KeyInUse` is raised.
        """
        await self._check_open()
        return await self._tx._enqueue(
            task,
            input,
            self,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )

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
        """Add a task to this run for each input, like `Client.enqueue_many`. Returns the ids.

        Faster than `enqueue` for each, so the run is locked for a shorter time. If the task of
        somebody else has one of the keys, `KeyInUse` is raised and none is added.
        """
        return await self._tx._enqueue_many(
            task,
            inputs,
            self,
            retries=retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )

    async def retry(self, task: RunEvent | int, *, delay: timedelta | float = 0) -> bool:
        """Start a failed or cancelled task of this run once more, after `delay` (seconds).

        False: it already runs again, or did so since this event. Also possible much later with the
        id of the task, until the retention time of finished tasks deletes it (`TaskNotFound`).
        """
        await self._check_open()
        delay_s = delay.total_seconds() if isinstance(delay, timedelta) else float(delay)
        if not 0 <= delay_s <= _MAX_DELAY_S:
            msg = f"delay must be between 0 and 10 years, got {delay!r}"
            raise InvalidInput(msg)
        task_id, finished_at = (
            (task, None) if isinstance(task, int) else (task.id, task.finished_at)
        )
        task_type = await self._tx._client.store.retry(
            self._tx.conn, self._row, task_id, finished_at=finished_at, delay_s=delay_s
        )
        if task_type is None:
            return False
        self._tx._wake_at_the_end({Hint("task", task_type), Hint("feed", State.QUEUED)})
        return True

    async def cancel_task(self, task: RunEvent | int) -> bool:
        """Cancel one task of this run, like `client.cancel`, at the commit of this transaction.

        Until then the task can start or end, and its key stays taken. A queued task ends then; a
        running one gets a request and can still succeed. Both ends are events of the run.
        False: the task has already ended. `TaskNotFound`: it is not of this run, or was deleted.
        """
        await self._check_open()
        self._check_owned()
        task_id = task if isinstance(task, int) else task.id
        return await self._tx._client.store.record_cancel(self._tx.conn, self._row, task_id)

    async def cancel(self) -> None:
        """Close the run for good: no more events, no new tasks. Its open tasks are cancelled.

        The tasks at the commit of this transaction, like `cancel_task`. The run stays readable for
        the retention time of finished tasks.
        """
        self._check_active()
        self._check_owned()
        if not await self._is_closed():
            await self._tx._close_run(self._row)
            self.cancelled = True

    def _check_owned(self) -> None:
        if not self._tx._owned:
            msg = (
                "a cancel in `client.bind(conn).run()` would lock the task until your commit, and"
                " the workers would wait for your code. Instead: enqueue a task in this transaction"
                " that tells the workflow (atomic; the workflow decides what to undo); or use"
                " `client.transaction()` with your SQL on `tx.conn` (atomic); or call"
                " `client.cancel_run()` or `client.cancel()` after your commit (a crash between"
                " the two loses the cancel)"
            )
            raise CancelNeedsFronta(msg)

    def _check_active(self) -> None:
        if self._ended:
            msg = f"run {self.id!r} is not open any more: its block or `on_events` has ended"
            raise RuntimeError(msg)
        self._tx._check_user()

    async def _check_open(self) -> None:
        self._check_active()
        if await self._is_closed():
            msg = f"run {self.id!r} is cancelled"
            raise RunClosed(msg)

    async def _is_closed(self) -> bool:
        """`cancelled`, confirmed: the rollback of a savepoint undoes a `cancel()` of now."""
        if self.cancelled and self._row.cancelled_at is None:
            detail = await self._tx._client.store.get_run(self._tx.conn, self._row.id)
            self.cancelled = detail is None or detail.run.cancelled_at is not None
        return self.cancelled

    @contextlib.asynccontextmanager
    async def _block(self, seqs: Sequence[int] = ()) -> AsyncIterator[Self]:
        """Workflow code works on the run in this block. `seqs`: the events that it brings."""
        try:
            yield self
        finally:
            self._ended = True
        await self._save(seqs)

    async def _save(self, seqs: Sequence[int]) -> None:
        """Write the state and drop the delivered events. Cancels come at the commit."""
        state = self._encode_state()
        if state != self._stored_state or seqs:
            changed = state if state != self._stored_state else None
            await self._tx._client.store.save_run(self._tx.conn, self._row, changed, list(seqs))

    def _encode_state(self) -> str:
        what = f"the state of run {self.id!r}"
        if not isinstance(self.state, dict):
            msg = f"{what} must be a dict, got {type(self.state).__name__}"
            raise InvalidInput(msg)
        try:
            return codec.encode_capped(self.state, self._tx._client.settings.run_state_cap, what)
        except codec.OverCap as exc:
            raise StateTooLarge(str(exc)) from exc
        except (codec.Unstorable, TypeError) as exc:
            msg = f"{what} cannot be stored: {exc}"
            raise InvalidInput(msg) from exc


_MAX_DELAY_S = 10 * 365 * 86400


def check_run_id(id: str) -> None:
    if not isinstance(id, str):
        msg = f"the id of a run must be a text, got {id!r}"
        raise InvalidInput(msg)
    check_key(id, "run id")
