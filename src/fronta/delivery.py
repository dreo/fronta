"""The calls of workflow classes in a worker: `on_events` and `decide_start`."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from fronta import codec
from fronta.client import LOOK_S
from fronta.model import Completion, Hint, Reason, State
from fronta.store import RunChanged
from fronta.workflow import Run, RunAt, Stop, decide_start

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from uuid import UUID

    from fronta.client import Client, Transaction
    from fronta.model import RunRow, TaskRow
    from fronta.workflow import Workflow

log = logging.getLogger("fronta.worker")

_MAX_EVENTS = 256
_MAX_EVENT_BYTES = 1024 * 1024
"""For one call of `on_events`. A single event can be larger: an input and a result of 1 MiB."""
_SILENCE_S = 10.0  # psycopg gives up a cancelled query without an answer after 5 s + 5 s
_OUTAGE_PAUSE_S = 1.0


class WorkflowCode:
    """Runs methods of workflow classes: each call owns a locked run and a transaction."""

    def __init__(
        self, client: Client, on_stuck: Callable[[], None], *, until_idle: bool = False
    ) -> None:
        self.settings = client.settings
        self._on_stuck = on_stuck
        self._until_idle = until_idle
        self.failed_runs: dict[int, str] = {}
        """The error of the last `on_events` in this worker, for each run where it failed."""
        self.failed_tasks: dict[int, str] = {}
        """The same of `decide_start`, for each task."""

    def note(self, failed: dict[int, str], id: int, error: dict[str, Any]) -> None:
        if self._until_idle:  # in a worker without an end, they would pile up
            failed[id] = f"{error.get('type')}: {error.get('message')}"

    async def call[T](self, code: Awaitable[T]) -> T:
        """Wait for the code; its cancellation is ours.

        Code that ignores the cancellation would keep the run and the connection for ever: only the
        exit of the process frees them. But a database that has fallen silent can also hold it up,
        until its connection is given up, and that is no reason to exit.
        """
        task = asyncio.ensure_future(code)
        try:
            await asyncio.wait({task})
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait({task}, timeout=self.settings.kill_timeout_s + _SILENCE_S)
                if not task.done():
                    self._on_stuck()
        if task.cancelled():
            msg = "the workflow code cancelled itself"
            raise RuntimeError(msg)
        return task.result()


class Deliveries:
    """Brings events to `on_events`, for up to `workflow_concurrency` runs at once.

    One delivery is one transaction that holds the lock of the run: the events, the state and the
    new tasks commit together. So a run has one delivery at a time, and after a crash the same
    events come again, as if nothing had happened.
    """

    def __init__(self, client: Client, workflows: dict[str, Workflow], code: WorkflowCode) -> None:
        self.client, self.workflows, self.code = client, workflows, code
        self.settings = client.settings
        self._news = asyncio.Event()
        self._after = dict.fromkeys(workflows, 0)  # the run of the last delivery, for the cycle
        self._stopping = False

    def wake(self) -> None:
        """Somebody may have news: look for a run, if a place for a delivery is free."""
        self._news.set()

    def stop(self) -> None:
        """Begin no new delivery. `run()` returns when the present ones have ended."""
        self._stopping = True
        self._news.set()

    async def run(self) -> None:
        places = asyncio.Semaphore(self.settings.workflow_concurrency)

        async def work() -> None:
            try:
                while any([await self._deliver(name) for name in self.workflows]):
                    if self._stopping:
                        break
            finally:
                places.release()

        async with asyncio.TaskGroup() as group:
            while not self._stopping:
                await places.acquire()
                with contextlib.suppress(TimeoutError):  # hints can get lost
                    pause = LOOK_S * random.uniform(0.8, 1)  # noqa: S311
                    await asyncio.wait_for(self._news.wait(), pause)
                self._news.clear()
                group.create_task(work(), name="fronta-delivery")

    async def _deliver(self, name: str) -> bool:
        """Bring one batch of events to one run; False: no run has any."""
        client, store = self.client, self.client.store
        row: RunRow | None = None
        seqs: list[int] = []
        in_code = False
        limit = asyncio.timeout(self.settings.workflow_timeout_s)
        try:
            async with client._transaction(workflow=True, limit=limit) as tx, limit:
                row = await store.next_run(tx.conn, name, self._after[name])
                if row is None:
                    return False
                self._after[name] = row.id
                self.wake()  # there may be more runs
                seqs, events = await store.run_events(tx.conn, row, _MAX_EVENTS, _MAX_EVENT_BYTES)
                in_code = True
                async with Run(tx, row, self.workflows[name])._block(seqs) as run:
                    if events and not run.cancelled:
                        await self.code.call(self.workflows[name].on_events(run, events))
                    in_code = False
        except RunChanged:
            log.debug("a run of %s has changed during on_events: called again", name)
        except Exception as exc:  # the transaction is rolled back, and the events stay
            if row is None or (isinstance(exc, store.TEMPORARY_ERRORS) and not in_code):
                log.warning("delivery of run events failed (%s); trying again", exc)
                await asyncio.sleep(_OUTAGE_PAUSE_S)
                return False
            if limit.expired():
                timeout = self.settings.workflow_timeout_s
                exc = TimeoutError(f"on_events took longer than {timeout:g} s (workflow_timeout_s)")
            await self._failed(row, seqs, exc)
        else:
            self.code.failed_runs.pop(row.id, None)
        return True

    async def _failed(self, row: RunRow, seqs: list[int], exc: Exception) -> None:
        error = codec.error_metadata(exc, self.settings.error_cap)
        store = self.client.store
        try:
            async with store.short() as tx:
                delay = await store.fail_run(tx, row, seqs, codec.encode(error))
            self.code.note(self.code.failed_runs, row.id, error)
        except store.ERRORS as failure:
            log.warning("on_events of %s failed: %s; not recorded: %s", row.workflow, exc, failure)
            await asyncio.sleep(_OUTAGE_PAUSE_S)
            return
        log.error(
            "on_events of %s failed for run %r; the same events come again in %.1f s",
            row.workflow,
            row.key,
            delay,
            exc_info=exc,
        )
        asyncio.get_running_loop().call_later(delay, self.wake)


class _Stale(Exception):  # not an error of the workflow code
    """Questions whose lease is not valid any more: their answers must not commit."""

    def __init__(self, ids: set[int]) -> None:
        super().__init__(f"tasks {sorted(ids)} have left this worker")
        self.ids = ids


class Decision(NamedTuple):
    """What becomes of a claimed task: the worker starts it, gives it back, or asks again later.

    `gone`: `RunAt` or `Stop` is committed, and the task does not belong to this worker any more.
    """

    kind: Literal["start", "release", "postpone", "gone"]
    renewed_at: float = 0.0
    """The time (monotonic) before the start was recorded: the lease is never older."""
    error: str | None = None


class Question(NamedTuple):
    task: TaskRow
    lease: tuple[int, UUID]
    decision: asyncio.Future[Decision]

    def decide(self, decision: Decision) -> None:
        if not self.decision.done():  # nobody waits any more after a hard stop of the worker
            self.decision.set_result(decision)


class Decisions:
    """Asks `decide_start` about claimed tasks, for up to `workflow_concurrency` runs at once.

    One transaction holds the lock of the run, asks about each of its tasks and writes `RunAt` and
    `Stop` together with the changes of the run. The start of the permitted tasks follows directly.
    The leases of the tasks are renewed meanwhile.
    """

    def __init__(self, client: Client, workflows: dict[str, Workflow], code: WorkflowCode) -> None:
        self.client, self.workflows, self.code = client, workflows, code
        self.settings = client.settings
        self.tasks: set[asyncio.Task[None]] = set()
        self._waiting: dict[int, list[Question]] = {}
        self._places = asyncio.Semaphore(self.settings.workflow_concurrency)
        self._stopping = False

    def stop(self) -> None:
        """Ask no more: what waits for a place goes back at once."""
        self._stopping = True
        for _ in range(self.settings.concurrency):
            self._places.release()

    def cancel(self) -> None:
        """Roll back the open questions; their tasks go back when the code has ended."""
        for asking in self.tasks:
            if not asking.cancelling():  # a second one would cut the cleanup short
                asking.cancel()

    def ask(self, question: Question) -> None:
        """It joins the next transaction of its run: more of them would only wait for each other."""
        run_id = question.task.run_id
        assert run_id is not None  # noqa: S101  # a gate needs a run
        if run_id in self._waiting:
            self._waiting[run_id].append(question)
            return
        self._waiting[run_id] = [question]
        asking = asyncio.create_task(self._ask_for_run(run_id), name="fronta-decide")
        self.tasks.add(asking)
        asking.add_done_callback(self.tasks.discard)

    async def _ask_for_run(self, run_id: int) -> None:
        taken: list[Question] = []
        try:
            while self._waiting[run_id]:
                async with self._places:  # after each turn, the other runs come first
                    taken, self._waiting[run_id] = self._waiting[run_id], []
                    groups = [taken]
                    for group in groups:
                        if not self._stopping and not await self._ask(group):
                            # One of them may be the reason: each gets its own transaction, and
                            # none waits for the others after it.
                            groups += [[question] for question in group]
                for question in taken:
                    question.decide(Decision("release"))
        finally:
            for question in taken + self._waiting.pop(run_id):
                question.decide(Decision("release"))

    async def _ask(self, questions: list[Question]) -> bool:
        """All answers commit, or nothing. Then the permitted tasks start, if they are not paused.

        False: the class failed for one of several tasks.
        """
        store, first = self.client.store, questions[0].task
        name, run_id = first.workflow, first.run_id
        assert name is not None and run_id is not None  # noqa: S101, PT018  # a gate needs a run
        limit = asyncio.timeout(self.settings.workflow_timeout_s)
        in_code = False
        try:
            async with self.client._transaction(workflow=True, limit=limit) as tx, limit:
                locked = await store.lock_run(tx.conn, run_id)
                answers: dict[int, Completion] = {}
                if locked is None or locked[0].cancelled_at is not None:
                    answers = {q.task.id: self._stop(q, "the run is cancelled") for q in questions}
                else:
                    ahead = max(timedelta(0), datetime.now(UTC) - locked[1])
                    in_code = True
                    async with Run(tx, locked[0], self.workflows[name])._block() as run:
                        for question in questions:
                            answer = await self._answer(run, question, ahead)
                            if answer is not None:
                                answers[answer.id] = answer
                    in_code = False
                await self._write(tx, questions, answers)
            # A step of its own: a pause waits for starts, and it must not wait for workflow code.
            renewed_at = time.monotonic()
            leases = [q.lease for q in questions if q.task.id not in answers]
            started: set[int] = set()
            if leases:
                async with store.short() as conn:
                    started = await store.mark_started(conn, leases, self.settings.lease_s)
                self.client._wake([Hint("feed", State.RUNNING)])
        except RunChanged:
            log.debug("a run of %s has changed during decide_start: called again", name)
            return await self._ask(questions)
        except _Stale as exc:
            return await self._ask_others(questions, exc.ids)
        except Exception as exc:  # rolled back, or the answers are stored and nothing has started
            return await self._failed(questions, exc, in_code=in_code, late=limit.expired())
        for question in questions:
            self.code.failed_tasks.pop(question.task.id, None)
            if question.task.id in started:
                question.decide(Decision("start", renewed_at))
            elif question.task.id in answers:
                question.decide(Decision("gone"))
            else:
                question.decide(Decision("release"))
        return True

    async def _write(
        self, tx: Transaction, questions: list[Question], answers: dict[int, Completion]
    ) -> None:
        """Cancels first, then the answers, in the limit of the code.

        On SQLite this can be the first write, which waits for the lock.
        """
        if stale := await tx._apply([question.lease for question in questions]):
            raise _Stale(stale)
        if answers:
            applied = await self.client.store.complete(tx.conn, list(answers.values()))
            tx._hints |= self.client._news(applied)

    async def _ask_others(self, questions: list[Question], gone: set[int]) -> bool:
        """These tasks have left this worker, so nothing was stored. The others are asked again.

        The code did nothing wrong: this is no error.
        """
        log.info("tasks %s have left this worker during decide_start", sorted(gone))
        for question in questions:
            if question.task.id in gone:
                question.decide(Decision("gone"))
        rest = [question for question in questions if question.task.id not in gone]
        return await self._ask(rest) if rest else True

    async def _failed(
        self, questions: list[Question], exc: Exception, *, in_code: bool, late: bool
    ) -> bool:
        name, timeout = questions[0].task.workflow, self.settings.workflow_timeout_s
        if not in_code and isinstance(exc, self.client.store.TEMPORARY_ERRORS):
            # Perhaps it did commit. To give the tasks back is right in both cases.
            log.warning("asking for the start of tasks of %s failed (%s)", name, exc)
            await asyncio.sleep(_OUTAGE_PAUSE_S)
            return True
        if not in_code and late:
            log.warning("a run of %s is in use for over %g s; its tasks wait", name, timeout)
            for question in questions:
                question.decide(Decision("postpone"))
            return True
        if late:
            msg = f"decide_start took longer than {timeout:g} s (workflow_timeout_s)"
            exc = TimeoutError(msg)
        if len(questions) > 1:
            log.warning("decide_start of %s failed (%s); asking for each task alone", name, exc)
            return False
        task = questions[0].task
        log.error("decide_start of %s failed for task %s", name, task.id, exc_info=exc)
        error = codec.error_metadata(exc, self.settings.error_cap)
        self.code.note(self.code.failed_tasks, task.id, error)
        questions[0].decide(Decision("postpone", error=codec.encode(error)))
        return True

    async def _answer(self, run: Run, question: Question, ahead: timedelta) -> Completion | None:
        """None: the task starts. `ahead`: how far the clock here is ahead of the database."""
        tx, task_id = run._tx, question.task.id
        if tx._cancels and task_id in await tx._client.store.cancelling(tx.conn, [task_id]):
            return None  # not asked: an answer before has cancelled it, and the cancel comes first
        decide = decide_start(self.workflows[run._row.workflow])
        answer = await self.code.call(decide(run, question.task))
        if answer is None:
            return None
        if isinstance(answer, Stop):
            return self._stop(question, answer.reason)
        if isinstance(answer, RunAt):
            # The time must have passed on both clocks. `now + 1 s` of a clock that is behind has
            # passed for the database only.
            if answer.time <= datetime.now(UTC) - ahead:
                return None
            return Completion(*question.lease, "postpone", run_at=answer.time)
        msg = f"decide_start must return None, RunAt or Stop, got {answer!r}"
        raise TypeError(msg)

    def _stop(self, question: Question, reason: str) -> Completion:
        message = codec.truncate({"message": codec.sanitize(reason)}, self.settings.error_cap)
        return Completion(*question.lease, "stop", Reason.STOPPED, codec.encode(message))
