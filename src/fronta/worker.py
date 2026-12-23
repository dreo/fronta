"""The worker: claim loop, attempt controller, heartbeats, reaper, purger, listener, shutdown.

One `Attempt` controls one claimed task. The handler runs as its own asyncio task; the controller
races it against the attempt timeout and stop requests, so no handler behavior can trap the
controller. The stop cause is recorded before stopping and is the single source of the outcome.
Heartbeats run until the attempt's final transition has committed, and no program of the handler
runs any more when it is written.

Lease renewals have their own connection and an end-to-end budget, so the ordinary connections
(claims, progress, transitions, reaping, purging) can be saturated without a healthy attempt losing
its lease. Every attempt belongs to the worker until it is settled: a cancelled `run()` still stops
and settles (or explicitly abandons) each attempt before the worker gives up the client.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
import math
import os
import random
import signal
import sys
import threading
import time
from collections import deque
from contextlib import AbstractAsyncContextManager
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Generic, Literal, cast
from uuid import uuid4

from fronta import codec, processes
from fronta.cleanup import finish_cleanup, in_own_thread
from fronta.client import LOOK_S
from fronta.definitions import StateT, check_definition
from fronta.delivery import Decision, Decisions, Deliveries, Question, WorkflowCode
from fronta.errors import (
    ConfigurationError,
    InputValidationError,
    NonRetryableError,
    ProgramFailed,
    ProgressTooLarge,
    ResultSerializationError,
)
from fronta.handlers import run_handler
from fronta.model import Claim, Completion, Hint, Reason, State, Waiting
from fronta.program import Host, Program, check_sandbox
from fronta.schedule import Schedules
from fronta.stream import StreamWriter
from fronta.workflow import workflow_name

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
    from uuid import UUID

    from fronta.client import Client
    from fronta.config import Settings
    from fronta.definitions import TaskDefinition
    from fronta.model import (
        JSON,
        Applied,
        ProgramResult,
        Sandbox,
        TaskRow,
        TypeStats,
        WorkflowStats,
    )
    from fronta.program import OnOutput
    from fronta.workflow import Workflow

log = logging.getLogger("fronta.worker")

EXIT_FATAL = 70
"""Exit status when a handler ignored cancellation past the grace period."""

EXIT_LOOP_FAILED = 71
"""Exit status when an essential background loop (listener, reaper, purger, watchdog tick) died
of an unexpected error: the worker shut down in order and leaves the restart to its supervisor."""

EXIT_NOT_STORED = 72
"""Exit status when the database did not confirm every outcome before the end of the shutdown."""

_TIDY_ROUNDS = 5
"""The reaper looks for tasks of dead workers in each round, for other leftovers in every fifth."""

_WARN_INTERVAL_S = 60.0
"""Pause between two warnings about work that waits for a workflow class."""

_TRANSITION_RETRY_S = 1.0
_TRANSITION_RETRY_MAX_S = 1.0
_LAST_WRITES_S = 5.0
"""A shutdown repeats the writes that fail until this time after the grace period."""
_LAST_TRY_S = 2.0
"""An outcome that comes even later gets one try of this length."""
_WATCHDOG_TICK_S = 0.5
_BUSY_RETRY_S = 0.01
"""Another worker held a limit for the few milliseconds of its claim."""
_FIRST_LOOK_S, _LAST_SHORT_LOOK_S = 0.05, 0.4
"""After a wake-up, the worker looks again after 50, 100, 200 and 400 ms: the hint can come before
its commit. Then it looks every `LOOK_S`, because a hint can get lost."""
_MAX_GAP_S = 0.2
_CLOCK_MARGIN_S = 0.001
"""A look a moment too early would find nothing."""
_FINAL_ERRORS = {
    NonRetryableError: Reason.NON_RETRYABLE,
    InputValidationError: Reason.INVALID_INPUT,
    ResultSerializationError: Reason.INVALID_RESULT,
}


class TaskLogAdapter(logging.LoggerAdapter[logging.Logger]):
    """Prefixes every line with the correlation fields and keeps them in `record.extra`."""

    def process(self, msg: str, kwargs: Any) -> tuple[str, Any]:  # noqa: ANN401  # stdlib signature
        extra = self.extra or {}
        kwargs["extra"] = {**extra, **kwargs.get("extra", {})}
        prefix = (
            f"[task={extra.get('task_id')} attempt={extra.get('attempt')}"
            f" type={extra.get('task_type')}]"
        )
        return f"{prefix} {msg}", kwargs


class TaskContext[ContextStateT]:
    """`Context` implementation handed to handlers."""

    def __init__(self, attempt: Attempt, state: ContextStateT) -> None:
        self._attempt = attempt
        self.task_id = attempt.row.id
        self.attempt = attempt.row.attempt
        self.metadata = attempt.row.metadata
        self.client = attempt.worker.client
        self.state = state
        self.cancelled = asyncio.Event()
        self.log: logging.LoggerAdapter[logging.Logger] = TaskLogAdapter(
            log,
            {"task_id": self.task_id, "attempt": self.attempt, "task_type": attempt.row.type},
        )

    async def progress(self, value: JSON) -> None:
        worker = self._attempt.worker
        try:
            encoded = codec.encode_capped(value, worker.settings.progress_cap, "progress")
        except codec.OverCap as exc:
            raise ProgressTooLarge(str(exc)) from exc
        store = worker.client.store
        async with store.short() as tx:
            stored = await store.set_progress(tx, self.task_id, self._attempt.token, encoded)
        if not stored:
            self._attempt.stop(Reason.WORKER_LOST)

    async def stream(self, text: str) -> None:
        self._attempt.check_open()
        pause_s = self._attempt.worker._stream.add(self._attempt.lease, text)
        await asyncio.sleep(pause_s)  # also 0 lets the others work

    async def execute(  # noqa: PLR0913  # the interface of `Context`
        self,
        argv: Sequence[str | os.PathLike[str]],
        *,
        sandbox: Sandbox | None,
        stdin: str | bytes = b"",
        folder: str | os.PathLike[str] | None = None,
        env: Mapping[str, str] | None = None,
        on_stdout: OnOutput | None = None,
        on_stderr: OnOutput | None = None,
        timeout_s: float | None = None,
        max_output: int = 1 << 20,
        check: bool = True,
    ) -> ProgramResult:
        attempt = self._attempt
        program = Program(
            argv,
            sandbox,
            attempt.worker._host,
            stdin=stdin.encode() if isinstance(stdin, str) else stdin,
            folder=folder,
            env=env or {},
            own_env={"FRONTA_TASK_ID": str(self.task_id), "FRONTA_ATTEMPT": str(self.attempt)},
            on_stdout=on_stdout,
            on_stderr=on_stderr,
            timeout_s=timeout_s,
            max_output=max_output,
            must_end=lambda: min(attempt.stop_at, attempt.ends),
        )
        result = await attempt.execute(program)
        if check and (result.exit_code != 0 or result.stopped_by is not None):
            raise ProgramFailed(
                result.exit_code, result.stdout, result.stderr, result.stopped_by, result.problems
            )
        return result


class Attempt:
    """Controller of one claimed task from claim to its final transition."""

    def __init__(
        self, worker: Worker[Any], row: TaskRow, token: UUID, *, claimed_at: float | None = None
    ) -> None:
        self.worker = worker
        self.token = token
        self.decision: asyncio.Future[Decision] | None = None  # the answer of `decide_start`
        if row.started_at is None:
            row = replace(row, attempt=row.attempt + 1)  # what it will be when it starts
        self.row = row
        self.cause: Reason | None = None  # why this worker stops it
        self.ends = math.inf  # time (monotonic) when the handler must have ended after a stop
        self.started = False  # user code ran, so the attempt counts
        self.lost = False  # the row belongs to the reaper or to a new attempt
        self._stop_event = asyncio.Event()
        self._storing = False  # the final transition began: it reports a lost lease itself
        self._settled = False  # the final transition is done: heartbeats must end
        # Monotonic time before the claim or renewal was sent: the lease is never older.
        self._renewed_at = time.monotonic() if claimed_at is None else claimed_at
        self._renew_requested = False
        self.ctx = TaskContext(self, worker.state)
        definition = worker.definitions[row.type]
        self.timeout_s = definition.timeout_s or worker.settings.attempt_timeout_s
        self._closed = False  # the handler has ended
        self._program: Program | None = None
        self._program_task: asyncio.Task[ProgramResult] | None = None
        self._problems: tuple[str, ...] = ()  # of the last program
        self.fatal = False
        self.task: asyncio.Task[None] | None = None
        if row.cancel_requested_at is not None:  # since the claim: the handler must not begin
            self.stop(Reason.CANCELLED)

    @property
    def lease(self) -> tuple[int, UUID]:
        return self.row.id, self.token

    @property
    def undecided(self) -> bool:
        return self.decision is not None and not self.started

    @property
    def stop_at(self) -> float:
        """Without another confirmed renewal, the handler must stop now to end before its lease.

        The margin is short enough for a second try: a first renewal starts at most `heartbeat_s`
        after the last one and takes at most `renew_timeout_s`. An attempt that has not started has
        nothing to stop: only the database can say that its lease is gone.
        """
        if self.lost:
            return -math.inf
        if not self.started:
            return math.inf
        settings = self.worker.settings
        return self._renewed_at + settings.lease_s - settings.heartbeat_s / 4

    @property
    def fresh(self) -> bool:
        """A handler that starts now keeps its lease until one regular renewal had its time."""
        return time.monotonic() - self._renewed_at <= self.worker.settings.start_window_s

    def stop(self, cause: Reason) -> None:
        """Record the cause (first one wins) and ask the attempt to end."""
        self.lost = self.lost or cause is Reason.WORKER_LOST
        if self.cause is None:
            self.cause = cause
            if cause is Reason.CANCELLED:
                self.ctx.cancelled.set()
            self._stop_event.set()

    async def run(self) -> None:
        """Start the attempt, or give the task back without a charge.

        This is the only place that decides it. Nothing may come between the decision and the first
        line of user code: a wait there can outlive the lease. So the decision does not wait, and
        the runner starts in the same step of the event loop.
        """
        try:
            if self.decision is not None and not await self._permitted(self.decision):
                return
            self.started = self.cause is None and self.fresh and not self.worker._stopping.is_set()
            if self.started:
                await self._run_handler()
            else:
                self.ctx.log.info("not started (%s); giving the task back", self.cause or "late")
                await self._complete("release")
        finally:
            self._settled = True

    async def _permitted(self, decision: asyncio.Future[Decision]) -> bool:
        """Wait for `decide_start`. False: the task has left this worker."""
        kind, renewed_at, error = await decision
        if kind == "start":
            self._renewed_at = renewed_at
            return True
        if kind != "gone":
            await self._complete(kind, data=error)
        return False

    def check_open(self) -> None:
        if self._closed:
            msg = f"the handler of task {self.row.id} has ended: await what it starts"
            raise RuntimeError(msg)

    async def execute(self, program: Program) -> ProgramResult:
        """Run a program for the handler, and return only when it is dead.

        A cancel of the handler first asks the program to end; a second one kills it.
        """
        self.check_open()
        if self._program is not None:
            msg = f"task {self.row.id} has a program that runs: wait for its end"
            raise RuntimeError(msg)
        if time.monotonic() >= program.must_end():  # the cleanup of a handler can still ask for one
            msg = f"the time of task {self.row.id} is over: it cannot start a program"
            raise RuntimeError(msg)
        self._program, cancelled = program, False
        running = self._program_task = asyncio.create_task(
            program.run(), name=f"program-{self.row.id}"
        )
        while not running.done():
            try:
                await asyncio.wait({running})
            except asyncio.CancelledError:
                now = time.monotonic()
                grace_ends = min(self.ends, now + self.worker.settings.kill_timeout_s)
                if self.ends < math.inf:  # the whole attempt ends: the program gets all its time
                    grace_ends = self.ends
                program.stop(now if cancelled else grace_ends)
                cancelled = True
        self._program = None
        if not running.cancelled() and running.exception() is None:
            self._problems = running.result().problems
        if cancelled:
            raise asyncio.CancelledError
        return running.result()

    async def _run_handler(self) -> None:  # one settlement protocol
        worker, deadline = self.worker, time.monotonic() + self.timeout_s
        definition = worker.definitions[self.row.type]
        runner = asyncio.Task(
            run_handler(definition, self.row, self.ctx, worker.settings.result_cap),
            loop=asyncio.get_running_loop(),
            name=f"run-{self.row.id}",
            eager_start=True,
        )
        stop = asyncio.create_task(self._stop_event.wait(), name=f"stop-{self.row.id}")
        try:
            await self._watch(runner, stop, deadline)
            stopped = not runner.done()
            if stopped:
                self.ctx.log.info("stopping attempt: %s", self.cause)
                await self._stop_runner(runner)
            await self._close()
            if self.lost:
                worker._stream.forget(self.lease)
            else:
                await worker._stream.finish(self.lease)
            if stopped:
                await self._finish_stopped(runner)
            else:
                await self._finish_completed(runner)
        finally:
            if not runner.done() and not self.fatal:  # the controller was cancelled or failed
                if self._program is not None:
                    self._program.stop(time.monotonic())
                await self._stop_runner(runner)
            await finish_cleanup(self._close())
            worker._stream.forget(self.lease)
            stop.cancel()

    async def _watch(
        self, runner: asyncio.Task[str], stop: asyncio.Task[Any], deadline: float
    ) -> None:
        """Wait until the handler ends or must stop.

        The attempt watches its lease itself: the renewal loop can wait for a silent connection
        until long after the lease.
        """
        while not runner.done() and self.cause is None:
            now = time.monotonic()
            if now >= deadline:
                self.stop(Reason.TIMEOUT)
            elif now >= self.stop_at:
                self.ctx.log.warning("lease lost: no confirmed renewal before the deadline")
                self.stop(Reason.WORKER_LOST)
            else:  # each confirmed renewal moves `stop_at`
                await asyncio.wait(
                    {runner, stop},
                    timeout=min(deadline, self.stop_at) - now,
                    return_when=asyncio.FIRST_COMPLETED,
                )

    async def _stop_runner(self, runner: asyncio.Task[str]) -> None:
        """Cancel the handler and wait for its end: the grace period, and a little more.

        Only the exit of the whole worker can end a handler that ignores this. A program is
        different: it is killed at the end of the grace period, or of the lease if that is earlier.
        The kernel can need longer to end it (a write to a dead disk). Until then "running" stays
        the honest state, so the attempt and its slot wait too.
        """
        settings = self.worker.settings
        self.ends = min(self.ends, time.monotonic() + settings.grace_s)
        if not runner.cancelling():  # a second cancel would end the cleanup of the handler
            runner.cancel()
        patience = max(self.ends, time.monotonic()) + settings.kill_timeout_s
        while not runner.done():
            left = patience - time.monotonic()
            if left <= 0:
                if self._program is None or self._program.dead:
                    self.fatal = True
                    self.ctx.log.error("the handler ignored its cancellation; the worker will exit")
                    return
                left = settings.kill_timeout_s
            await asyncio.wait({runner}, timeout=left)

    async def _close(self) -> None:
        """No program of the handler may run any more, also not one that it did not wait for."""
        self._closed = True
        program, running = self._program, self._program_task
        if program is None or running is None or running.done():
            return
        if not self.fatal:
            self.ctx.log.warning("the handler did not wait for the end of its program; killing it")
        program.stop(time.monotonic())
        while not program.dead and not running.done():
            await asyncio.wait({running}, timeout=0.05)
        # A function that gets the output can still be at work: only the exit of the worker ends it.
        await asyncio.wait({running}, timeout=self.worker.settings.kill_timeout_s)
        self.fatal = self.fatal or not running.done()

    async def _finish_completed(self, runner: asyncio.Task[str]) -> None:
        """The handler ended on its own: its result or exception is the outcome."""
        if self.cause is Reason.WORKER_LOST:
            self.ctx.log.warning("token lost; outcome discarded")
            return
        exc = None if runner.cancelled() else runner.exception()
        if exc is None and not runner.cancelled():
            await self._complete("succeed", data=runner.result())
            return
        if exc is None:
            error = codec.encode({"type": "CancelledError", "message": "handler cancelled itself"})
        else:
            error = self._error_json(exc)
        final = (reason for kind, reason in _FINAL_ERRORS.items() if isinstance(exc, kind))
        await self._complete("fail", next(final, Reason.ERROR), error)

    def _error_json(self, exc: BaseException) -> str:
        try:
            metadata = codec.error_metadata(exc, self.worker.settings.error_cap)
        except Exception as failure:  # formatting the exception failed: keep its type
            self.ctx.log.warning("error metadata unavailable (%s); storing the type only", failure)
            metadata = {"type": type(exc).__qualname__}
        return self._metadata_json(metadata)

    def _metadata_json(self, metadata: dict[str, Any]) -> str:
        """Encode error metadata.

        A value that still cannot be stored degrades to its type only, so the controller always
        records the outcome instead of crashing.
        """
        try:
            return codec.encode(metadata)
        except (codec.Unstorable, TypeError, RecursionError) as exc:
            self.ctx.log.warning("error metadata not storable (%s); storing the type only", exc)
            return codec.encode({"type": str(metadata.get("type", "Exception"))[:64]})

    async def _finish_stopped(self, runner: asyncio.Task[str]) -> None:
        """A stop was issued: the recorded cause is the outcome; the runner is only logged."""
        ended = runner.exception() if runner.done() and not runner.cancelled() else None
        if ended is not None:
            self.ctx.log.info("runner ended after the stop: %r", ended)
        error = None
        if self.cause is Reason.WORKER_LOST:
            self.ctx.log.warning("token lost; outcome discarded")
            return
        if self.cause is Reason.TIMEOUT:
            message = "; ".join([f"attempt exceeded {self.timeout_s} s", *self._problems])
            cap = self.worker.settings.error_cap
            error = codec.encode(codec.truncate({"message": message}, cap))
        elif self.cause is Reason.SHUTDOWN:
            error = codec.encode({"message": "the worker shut down during the attempt"})
        await self._complete("fail", self.cause, error)

    async def _complete(
        self,
        kind: Literal["succeed", "fail", "release", "postpone"],
        reason: Reason | None = None,
        data: str | None = None,
    ) -> None:
        self._storing = True
        outcome = await self.worker._completions.complete(
            Completion(self.row.id, self.token, kind, reason, data)
        )
        if outcome is None:
            if not self.worker._not_stored:  # else the last line of the worker names the task
                self.ctx.log.warning("%s rejected: token no longer valid", reason or kind)
        else:
            self.ctx.log.info("%s -> %s", reason or kind, outcome)


class _Completions:
    def __init__(
        self,
        write: Callable[[list[Completion]], Awaitable[dict[int, State]]],
    ) -> None:
        self.write = write
        self.pending: deque[tuple[Completion, asyncio.Future[State | None]]] = deque()
        self._task: asyncio.Task[None] | None = None

    async def complete(self, completion: Completion) -> State | None:
        future: asyncio.Future[State | None] = asyncio.get_running_loop().create_future()
        self.pending.append((completion, future))
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="fronta-completions")
        return await future

    async def _run(self) -> None:
        batch: list[tuple[Completion, asyncio.Future[State | None]]] = []
        try:
            while self.pending:
                ids: set[int] = set()
                while self.pending and len(batch) < 256:  # noqa: PLR2004  # bounded outcomes
                    completion = self.pending[0][0]
                    if completion.id in ids:
                        break
                    ids.add(completion.id)
                    batch.append(self.pending.popleft())
                # A cancelled controller no longer owns delivery; the reaper resolves its row.
                active = [c for c, future in batch if not future.cancelled()]
                applied = await self.write(active) if active else {}
                for completion, future in batch:
                    if not future.done():
                        future.set_result(applied.get(completion.id))
                batch = []
        except BaseException as exc:
            for _, future in [*batch, *self.pending]:
                if not future.done():
                    if isinstance(exc, asyncio.CancelledError):
                        future.cancel()
                    else:
                        future.set_exception(exc)
            self.pending.clear()
            if isinstance(exc, asyncio.CancelledError):
                raise
            # Futures deliver an unexpected write failure to their attempt controllers.

    async def close(self) -> None:
        task, self._task = self._task, None  # the worker can run again, on another event loop
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class Worker(Generic[StateT]):  # noqa: UP046  # a default needs Python 3.13 there
    """Runs the listed task types and workflows until SIGTERM/SIGINT; `run()` returns the exit code.

    `workflows` are objects of your workflow classes: this worker brings the events of their runs to
    `on_events`. A worker can have only tasks, only workflows, or both.

    The worker tries each of the `sandboxes` before it takes a task, and does not start if one does
    not work on this host. `ctx.execute` also takes others.
    """

    def __init__(
        self,
        client: Client,
        tasks: Sequence[TaskDefinition[Any, Any]],
        *,
        workflows: Sequence[Workflow] = (),
        sandboxes: Sequence[Sandbox] = (),
        lifespan: Callable[[Worker[StateT]], AbstractAsyncContextManager[StateT]] | None = None,
    ) -> None:
        if not tasks and not workflows:
            msg = "a worker needs at least one task definition or workflow"
            raise ConfigurationError(msg)
        self.workflows: dict[str, Workflow] = {}
        for workflow in workflows:
            name = workflow_name(workflow)
            if name in self.workflows or name == Schedules.name:
                msg = f"duplicate workflow {name!r}"
                raise ConfigurationError(msg)
            self.workflows[name] = workflow
        self.definitions: dict[str, TaskDefinition[Any, Any]] = {}
        for definition in tasks:
            check_definition(definition)
            if definition.name in self.definitions:
                msg = f"duplicate task type {definition.name!r}"
                raise ConfigurationError(msg)
            self.definitions[definition.name] = definition
        self._limits = {d.limit for d in tasks if d.limit is not None}
        self.client = client
        self.sandboxes = tuple(sandboxes)
        self.lifespan = lifespan
        self.state: StateT = cast("StateT", None)
        self.worker_id = ""  # `run()` sets it: the process can fork after this
        self._host = Host("")  # the same, and the settings can change until then
        self._stream: StreamWriter
        # Keyed by lease, not by task id: after a lost lease this worker can claim the same task
        # again while the earlier attempt is still winding down.
        self.attempts: dict[tuple[int, UUID], Attempt] = {}
        self._completions = _Completions(self._write_completions)
        self._reset()

    def _reset(self) -> None:
        """Forget the last run: the next one can have another event loop.

        Not at its begin, because a `request_shutdown()` before `run()` counts.
        """
        self._until_idle = False
        self._deliveries: Deliveries | None = None
        self._decisions: Decisions | None = None
        self._wake = asyncio.Event()
        self._renew_now = asyncio.Event()
        self._repeat_now = asyncio.Event()  # `_repeat_writes()` sets it and puts a new one here
        self._stopping = asyncio.Event()
        self.started = asyncio.Event()
        self._immediate = asyncio.Event()
        self._ends = math.inf  # time (monotonic) when a shutdown gives up on the database
        self._tries: set[asyncio.Timeout] = set()
        self._silent = False  # the last try in the shutdown got no answer
        self._not_stored: list[str] = []
        self._exit_code = 0
        self._last_tick = time.monotonic()
        self._background_stop = threading.Event()
        self._signals = 0

    @property
    def settings(self) -> Settings:
        return self.client.settings

    # ------------------------------------------------------------------ lifecycle

    def request_shutdown(self) -> None:
        """Begin a graceful shutdown; a second call skips the grace wait."""
        self._signals += 1
        self._stop(immediate=self._signals > 1)
        log.info("shutdown requested (%s)", "immediate" if self._immediate.is_set() else "graceful")

    def _stop(self, *, immediate: bool) -> None:
        if immediate:
            self._immediate.set()
        self._stopping.set()
        self._wake.set()
        grace_s = 0 if immediate else self.settings.grace_s
        self._ends = min(self._ends, time.monotonic() + grace_s + _LAST_WRITES_S)
        for limit in self._tries:
            self._limit_try(limit)

    def _limit_try(self, limit: asyncio.Timeout) -> None:
        """In a shutdown, one try gets half of the time that is left.

        Its connection can be dead although the database is back; the next try takes a new one.
        """
        if self._stopping.is_set() and not limit.expired():
            half = (self._ends - time.monotonic()) / 2
            limit.reschedule(asyncio.get_running_loop().time() + max(_LAST_TRY_S, half))

    @contextlib.asynccontextmanager
    async def _one_try(self) -> AsyncIterator[Any]:
        """`store.short()` for a claim or an outcome, which a shutdown can cut short."""
        async with asyncio.timeout(None) as limit:
            self._tries.add(limit)
            self._limit_try(limit)
            try:
                async with self.client.store.short(fresh=self._silent) as tx:
                    yield tx
            finally:
                self._tries.discard(limit)
                self._silent = limit.expired()

    @property
    def _no_answer(self) -> tuple[type[Exception], ...]:
        return (TimeoutError, *self.client.store.TEMPORARY_ERRORS)

    async def run(self, *, until_idle: bool = False) -> int:
        """Work until SIGTERM, SIGINT or `request_shutdown()`, and return the exit code.

        `until_idle`: return as soon as no task of this worker is open, also none that is scheduled,
        and its workflows have all their events. For tests. It raises `ConfigurationError` if only
        work remains that cannot go on, for example because the workflow code fails.
        """
        self._until_idle = until_idle
        self._code = WorkflowCode(self.client, self._workflow_stuck, until_idle=until_idle)
        self.worker_id = processes.worker_id()
        settings = self.settings
        self._host = Host(self.worker_id, settings.runsc_path, settings.kill_timeout_s)
        self._stream = StreamWriter(self.client.store, settings)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.request_shutdown)
        try:
            return await self._run()
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)
            self._reset()

    async def _run(self) -> int:
        log.info(
            "worker %s starting: types=%s workflows=%s",
            self.worker_id,
            sorted(self.definitions),
            sorted(self.workflows),
        )
        await self.client.open()
        self.client._listeners.add(self._on_hint)
        try:
            await self._start_checks()
            async with self._lifespan_cm() as state:
                self.state = state
                await self._publish()  # a worker that never got ready changes nothing
                await self._serve()
        finally:
            await finish_cleanup(self._close())
        return self._exit_code

    async def _close(self) -> None:
        """Finish owned cleanup even if the caller cancels run() repeatedly."""
        await self._completions.close()
        self.client._listeners.discard(self._on_hint)
        if self._not_stored:
            self._exit_code = self._exit_code or EXIT_NOT_STORED
            log.error(
                "the database did not confirm before the end of the shutdown: %s. After the end of"
                " their leases, another worker repeats these tasks or ends them as worker_lost",
                "; ".join(self._not_stored),
            )
        await self.client.close(immediate=self._immediate.is_set())
        log.info("worker %s stopped (exit %s)", self.worker_id, self._exit_code)
        if self._exit_code == EXIT_FATAL:
            # An uncooperative coroutine also blocks event-loop teardown.
            logging.shutdown()
            os._exit(EXIT_FATAL)

    async def _write_completions(self, completions: list[Completion]) -> dict[int, State]:
        store = self.client.store
        ids = ", ".join(str(c.id) for c in completions)
        applied = await self._fenced_write(
            f"the outcome of task(s) {ids}", lambda tx: store.complete(tx, completions)
        )
        return {task.id: task.state for task in applied or ()}

    def _lifespan_cm(self) -> AbstractAsyncContextManager[Any]:
        if self.lifespan is None:
            return contextlib.nullcontext(None)
        return self.lifespan(self)

    async def _start_checks(self) -> None:
        store = self.client.store
        async with asyncio.timeout(self.settings.connect_timeout_s), store.short() as tx:
            await store.check_schema(tx)
        async with store.reserved(self.settings.connect_timeout_s):  # fail now, not at a renewal
            pass
        if self.workflows:
            async with store.long(workflow=True):  # the same for the first delivery
                pass
        await self._scavenge()
        for sandbox in dict.fromkeys(self.sandboxes):
            await check_sandbox(sandbox, self._host)

    async def _publish(self) -> None:
        store = self.client.store
        specs = [definition.spec for definition in self.definitions.values()]
        async with store.short() as tx:
            published = await store.publish_types(tx, specs)
        fingerprints = {spec.name: spec.fingerprint for spec in specs}
        for name, replaced, _, unset in published:
            if replaced not in (None, fingerprints[name]):
                log.warning(
                    "definition of %r changed (fingerprint %s -> %s): last writer wins",
                    name,
                    replaced[:12],
                    fingerprints[name][:12],
                )
            if unset:
                limit = self.definitions[name].limit
                log.warning(
                    "tasks of %r wait: nobody has set their limit %r (`fronta limit set %s ...`)",
                    name,
                    limit,
                    limit,
                )
        if any(p.moved for p in published):
            await self.client._return_parked()

    async def _scavenge(self) -> None:
        try:
            killed = await in_own_thread(processes.scavenge_orphans)
        except OSError as exc:
            log.warning("scavenger failed: %s", exc)
            return
        if killed:
            log.warning("killed %d processes of programs whose worker is dead", killed)

    async def _serve(self) -> None:
        store = self.client.store
        # A Worker may be constructed long before it starts. The watchdog measures event-loop
        # progress while serving, so its baseline must begin here rather than in __init__.
        self._last_tick = time.monotonic()
        watchdog = threading.Thread(
            target=self._watchdog,
            args=(self._background_stop,),
            name="fronta-watchdog",
            daemon=True,
        )
        watchdog.start()
        loops = [
            asyncio.create_task(self._tick(), name="tick"),
            asyncio.create_task(store.listen(self._on_hint), name="listener"),
            asyncio.create_task(self._renewals(), name="renewals"),
            asyncio.create_task(self._reaper(), name="reaper"),
            asyncio.create_task(self._scheduler(), name="scheduler"),
            asyncio.create_task(self._purger(), name="purger"),
            asyncio.create_task(self._stream.run(), name="stream"),
        ]
        deliveries = None
        if self.workflows:
            self._decisions = Decisions(self.client, self.workflows, self._code)
            self._deliveries = Deliveries(self.client, self.workflows, self._code)
            deliveries = asyncio.create_task(self._deliveries.run(), name="deliveries")
            loops.append(deliveries)
        for loop_task in loops:
            loop_task.add_done_callback(self._loop_ended)
        self.started.set()
        try:
            await self._claim_loop()
            await self._drain()
            if self._deliveries is not None and deliveries is not None:
                # The tasks that just ended are the last news, often at the end of the grace period.
                # The rest is for other workers.
                self._deliveries.stop()
                left_s = self._ends - time.monotonic()
                await self._wait_all({deliveries}, left_s, stop_on_immediate=True)
        except BaseException:
            # Cancelled (or a controller bug): the attempts still belong to this worker. Settle
            # them like an immediate shutdown before the resources they need go away.
            self._stop(immediate=True)
            await self._drain()
            raise
        finally:
            await finish_cleanup(self._stop_loops(loops))

    async def _stop_loops(self, loops: list[asyncio.Task[None]]) -> None:
        # Handler cleanup still owns lifespan resources and renewal connections here.
        await self._abandon_leftovers()
        self._background_stop.set()
        for loop_task in loops:
            loop_task.cancel()
        asking = [] if self._decisions is None else list(self._decisions.tasks)
        if self._decisions is not None:
            self._decisions.cancel()
        await asyncio.gather(*loops, *asking, return_exceptions=True)

    async def _drain(self) -> None:
        """Let running attempts finish within the grace period, then stop and settle the rest.

        Settling means each attempt's stop protocol (grace, kill) plus its fenced transition, which
        gives up at `_ends` if the database is gone. A second signal skips the handler grace, waits
        out both, then cancels whatever is still unsettled (a cancelled controller still kills its
        program on the way out) before the worker exits.
        """
        if self._decisions is not None:
            self._decisions.stop()
        pending = {a.task for a in self.attempts.values() if a.task is not None}
        if pending and not self._immediate.is_set():
            # From the signal on: without a database, the claim loop can end late.
            left_s = max(0.0, self._ends - _LAST_WRITES_S - time.monotonic())
            log.info("waiting up to %.0fs for %d running attempt(s)", left_s, len(pending))
            await self._wait_all(pending, left_s, stop_on_immediate=True)
        for attempt in list(self.attempts.values()):
            attempt.stop(Reason.SHUTDOWN)
        if self._decisions is not None:
            self._decisions.cancel()
        pending = {a.task for a in self.attempts.values() if a.task is not None}
        if not pending:
            return
        if not self._immediate.is_set():
            await self._wait_all(pending, None, stop_on_immediate=True)
        pending = {a.task for a in self.attempts.values() if a.task is not None}
        if pending:  # a second signal: wait out the stop protocol, then cut the rest loose
            await self._wait_all(pending, self._stop_budget_s(), stop_on_immediate=False)
        pending = {a.task for a in self.attempts.values() if a.task is not None}
        if pending:
            left = ", ".join(str(a.row.id) for a in self.attempts.values())
            self._not_stored.append(f"the outcome of task(s) {left}, which did not end")
            for task in pending:
                task.cancel()
            await self._wait_all(pending, self._stop_budget_s(), stop_on_immediate=False)

    async def _abandon_leftovers(self) -> None:
        """Last resort before the pools close: no attempt task may outlive the worker.

        Only reached when the settlement itself was cut short (a repeated cancellation of
        `run()`); the attempts' rows are left to the reaper.
        """
        pending = {
            a.task for a in self.attempts.values() if a.task is not None and not a.task.done()
        }
        if not pending:
            return
        left = sorted(a.row.id for a in self.attempts.values())
        log.error("exit with %d unsettled attempt(s): %s", len(pending), left)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    def _stop_budget_s(self) -> float:
        """Upper bound of one attempt's stop protocol.

        The grace period, the time until a handler counts as fatal, once more for a controller that
        is cancelled, and the last text of `ctx.stream`.
        """
        return self.settings.grace_s + 2 * self.settings.kill_timeout_s + 3.0

    async def _wait_all(
        self, tasks: set[asyncio.Task[None]], timeout: float | None, *, stop_on_immediate: bool
    ) -> None:
        """Wait for all `tasks`, the timeout (if any), or — optionally — a second signal."""
        deadline = None if timeout is None else time.monotonic() + timeout
        immediate = asyncio.create_task(self._immediate.wait())
        watched = {*tasks, immediate} if stop_on_immediate else set(tasks)
        try:
            while tasks and not (stop_on_immediate and immediate.done()):
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return
                done, _ = await asyncio.wait(
                    watched, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
                )
                tasks -= done
                watched -= done
        finally:
            immediate.cancel()

    # ------------------------------------------------------------------ loops

    async def _claim_loop(self) -> None:
        """Claim after each wake-up and exactly when the next task can start.

        All workers wake up for this task and one gets it. If many such times follow each other, the
        others would only load the database, so a worker that gets nothing doubles the least time
        between two of these looks. It counts from the last look: single times stay exact.
        """
        types = sorted(self.definitions)
        delay, gap = _FIRST_LOOK_S, _BUSY_RETRY_S
        while not self._stopping.is_set():
            self._wake.clear()
            looked = time.monotonic()
            free = self.settings.concurrency - len(self.attempts) if types else 0
            claim = await self._claim_and_dispatch(types, free) if free > 0 else Claim([])
            if claim.tasks:
                delay, gap = _FIRST_LOOK_S, _BUSY_RETRY_S
                continue
            if self._stopping.is_set() or (self._until_idle and await self._is_idle()):
                return
            pause = (_BUSY_RETRY_S if claim.again else delay) * random.uniform(0.8, 1)  # noqa: S311
            exact = False
            if free > 0 and not claim.again:
                due = await self._next_wake(types, looked)
                if due is not None and max(due, gap) < pause:
                    pause, exact = max(due, gap), True
            try:
                await asyncio.wait_for(self._wake.wait(), pause)
                delay = _FIRST_LOOK_S
            except TimeoutError:
                if exact:
                    gap = min(_MAX_GAP_S, gap * 2)
                elif not claim.again:
                    delay = delay * 2 if delay < _LAST_SHORT_LOOK_S else LOOK_S

    async def _next_wake(self, types: list[str], looked: float) -> float | None:
        store = self.client.store
        try:
            async with self._one_try() as tx:
                due = await store.next_wake(
                    tx, types, time.monotonic() - looked, workflows=sorted(self.workflows)
                )
        except TimeoutError:  # cut short by a shutdown
            return None
        except store.ERRORS as exc:
            log.warning("the time of the next task is unknown: %s", exc)
            return None
        return None if due is None else due + _CLOCK_MARGIN_S

    async def _is_idle(self) -> bool:
        """No task and no event for this worker is open. Raises if the rest cannot go on.

        `stats()` tells what is open. This worker cannot go on with tasks that are paused, have no
        limit set or need the `decide_start` of a class that it does not have, and where the last
        call of its own workflow code failed. An error from before its start does not count: the
        code can be repaired since then.
        """
        if self.attempts:
            return False
        store = self.client.store
        failed_tasks = list(self._code.failed_tasks.items())
        failed_runs = list(self._code.failed_runs.items())
        try:
            async with store.short() as tx:
                backlog = await store.workflow_backlog(tx, sorted(self.definitions))
                refused = [(await store.get_task(tx, id), why) for id, why in failed_tasks]
                failing = [(await store.get_run(tx, id), why) for id, why in failed_runs]
            stats = await self.client.stats()
        except store.TEMPORARY_ERRORS:
            return False
        stuck: list[str] = []
        tasks = self._other_tasks(stats.types, backlog, refused, stuck)
        known = {*self.workflows, Schedules.name}
        events = sum(w.events for w in stats.workflows if w.workflow in known)
        for one, why in failing:
            if one is not None and one.events:
                events -= one.events
                name = f"run {one.run.key!r} of {one.run.workflow!r}"
                stuck.append(f"{name}: on_events fails: {why}")
        if tasks or events:
            return False
        if stuck:
            more = f"; and {len(stuck) - 5} more" if len(stuck) > 5 else ""  # noqa: PLR2004
            msg = f"this work can never end: {'; '.join(stuck[:5])}{more}"
            raise ConfigurationError(msg)
        return True

    def _other_tasks(
        self,
        types: list[TypeStats],
        backlog: list[WorkflowStats],
        refused: list[tuple[TaskRow | None, str]],
        stuck: list[str],
    ) -> int:
        """The number of the open tasks, without those that it adds to `stuck` with the reason."""
        others, blocked = 0, set()
        for one in types:
            if one.type not in self.definitions:
                continue
            queued = one.queued_due + one.queued_scheduled
            others += one.running
            if one.waiting not in (Waiting.PAUSED, Waiting.LIMIT_NOT_SET):
                others += queued
                continue
            blocked.add(one.type)
            if queued:
                why = "is paused" if one.waiting is Waiting.PAUSED else f"has no {one.limit!r} set"
                stuck.append(f"{queued} of {one.type!r}: the type {why}")
        for row in backlog:
            if row.workflow not in self.workflows and row.queued_due:
                others -= row.queued_due
                why = f"this worker does not have the workflow class {row.workflow!r}"
                stuck.append(f"{row.queued_due} task(s) with `decide_start`: {why}")
        for task, error in refused:
            if task is not None and task.state is State.QUEUED and task.type not in blocked:
                others -= 1
                stuck.append(f"task {task.id} of {task.workflow!r}: decide_start fails: {error}")
        return others

    async def _claim_and_dispatch(self, types: list[str], count: int) -> Claim:
        token, claimed_at = uuid4(), time.monotonic()
        store, lease_s = self.client.store, self.settings.lease_s
        workflows = sorted(self.workflows)
        try:
            async with self._one_try() as tx:
                claim = await store.claim(
                    tx, types, self.worker_id, lease_s, count, workflows=workflows, token=token
                )
            attempts = [Attempt(self, row, token, claimed_at=claimed_at) for row in claim.tasks]
            if attempts and not attempts[0].fresh:
                log.warning("claim took %.1fs; renewing its leases", time.monotonic() - claimed_at)
                await self._renew_attempts(attempts)
        except self._no_answer:
            await self._release_claim(token)
            return Claim([])
        except asyncio.CancelledError:
            self._stop(immediate=True)
            await self._release_claim(token)
            raise
        except store.ERRORS as exc:
            log.warning("batch claim failed: %s", exc)
            await asyncio.sleep(_TRANSITION_RETRY_S)
            return Claim([])
        for attempt, row in zip(attempts, claim.tasks, strict=True):
            if row.started_at is None:  # it has a gate
                assert self._decisions is not None  # noqa: S101  # the claim named its workflows
                attempt.decision = asyncio.get_running_loop().create_future()
                self._decisions.ask(Question(row, attempt.lease, attempt.decision))
        for attempt in attempts:
            self._start_attempt(attempt)
        if attempts:
            self.client._wake([Hint("feed", State.RUNNING)])
        return claim

    async def _release_claim(self, token: UUID) -> None:
        """The answer of a claim got lost: its tasks run nowhere, but have a lease."""
        store = self.client.store
        await self._fenced_write(
            "the return of a claim whose answer got lost",
            lambda tx: store.release_claim(tx, token),
        )

    async def _fenced_write(
        self, what: str, op: Callable[[Any], Awaitable[list[Applied]]]
    ) -> list[Applied] | None:
        """Repeat a write until the database gives a definitive answer, then announce it.

        A task that is missing in the answer has another owner now: the reaper acted while the
        database was unreachable. Any other error is a bug and is logged, not retried. When the
        listener has its connection back, the next try comes at once. A shutdown repeats the write
        only until `_ends` and leaves the rest to the reaper.
        """
        store = self.client.store
        delay = _TRANSITION_RETRY_S
        while True:
            try:
                async with self._one_try() as tx:
                    applied = await op(tx)
            except self._no_answer as exc:
                if time.monotonic() >= self._ends:
                    self._not_stored.append(what)
                    return None
                log.warning(
                    "%s is not stored (%s); retrying in %.0fs", what, str(exc) or "no answer", delay
                )
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._repeat_now.wait(), delay)
                delay = min(delay * 2, _TRANSITION_RETRY_MAX_S)
            except store.ERRORS:
                log.exception("%s failed permanently; left to the reaper", what)
                return None
            else:
                self.client._announce(applied)
                return applied

    def _repeat_writes(self) -> None:
        self._repeat_now.set()
        self._repeat_now = asyncio.Event()

    def _start_attempt(self, attempt: Attempt) -> None:
        self.attempts[attempt.lease] = attempt
        attempt.ctx.log.info("claimed")
        attempt.task = asyncio.create_task(attempt.run(), name=f"attempt-{attempt.row.id}")
        attempt.task.add_done_callback(lambda _: self._attempt_done(attempt))

    def _attempt_done(self, attempt: Attempt) -> None:
        if len(self.attempts) >= self.settings.concurrency:
            self._wake.set()  # it did not look for tasks
        self.attempts.pop(attempt.lease, None)
        task = attempt.task
        if task is not None and not task.cancelled() and task.exception() is not None:
            attempt.ctx.log.error("attempt controller crashed", exc_info=task.exception())
        if attempt.lost and not attempt._storing and self._stopping.is_set():
            self._not_stored.append(f"the outcome of task(s) {attempt.row.id}, whose lease is lost")
        if attempt.fatal:
            log.critical("handler of task %s ignored cancellation; exiting", attempt.row.id)
            self._exit_code = EXIT_FATAL
            if not self._stopping.is_set():
                self.request_shutdown()

    def _loop_ended(self, task: asyncio.Task[None]) -> None:
        """A background loop must only end by cancellation; anything else is a worker bug.

        The worker then shuts down in order (running attempts get the usual stop protocol) and
        exits with `EXIT_LOOP_FAILED`, so its supervisor restarts it with all loops in place.
        """
        if task.cancelled() or task.exception() is None:
            return
        log.critical(
            "background loop %s died; shutting down", task.get_name(), exc_info=task.exception()
        )
        if self._exit_code == 0:
            self._exit_code = EXIT_LOOP_FAILED
        if not self._stopping.is_set():
            self.request_shutdown()

    def _on_hint(self, hint: Hint) -> None:
        if hint.kind == "missed":
            self._repeat_writes()
        if self._deliveries is not None and (
            hint.kind == "missed" or (hint.kind == "run" and hint.value in self.workflows)
        ):
            self._deliveries.wake()
        if (
            hint.kind == "missed"
            or (hint.kind == "task" and hint.value in self.definitions)
            or (hint.kind == "limit" and hint.value in self._limits)
        ):
            self._wake.set()
        elif hint.kind in ("cancel", "cancel_run"):
            for attempt in self.attempts.values():
                if (
                    str(attempt.row.id if hint.kind == "cancel" else attempt.row.run_id)
                    == hint.value
                ):
                    # Hints can arrive after requeue: only the current token's durable flag
                    # authorizes cancellation. Wake the reserved renewal connection to check.
                    attempt._renew_requested = True
                    self._renew_now.set()

    async def _renew_attempts(self, attempts: list[Attempt]) -> bool:
        """False: another transaction holds some of the rows now, so try these again soon."""
        settings = self.settings
        started = time.monotonic()
        live = []
        for attempt in attempts:
            if started >= attempt.stop_at:
                attempt.ctx.log.warning("lease lost: no confirmed renewal before the deadline")
                attempt.stop(Reason.WORKER_LOST)
            elif not attempt._settled and not attempt.lost:
                live.append(attempt)
        attempts = live
        if not attempts:
            return True
        remaining = min(a.stop_at for a in attempts) - started
        budget = min(settings.renew_timeout_s, max(0.001, remaining))
        store = self.client.store
        try:
            async with store.reserved(budget) as tx:
                renewed = await store.renew(tx, [a.lease for a in attempts], settings.lease_s)
        except store.TEMPORARY_ERRORS as exc:
            log.warning("lease renewal unconfirmed: %s", exc)
            return True
        for attempt in attempts:
            if attempt.lease not in renewed and attempt.undecided:
                continue  # perhaps a committed `RunAt` or `Stop`: the decision knows
            if attempt.lease not in renewed:
                if not attempt._storing:  # else this renewal can have come after the outcome
                    attempt.ctx.log.warning("heartbeat rejected: lease lost")
                    attempt.stop(Reason.WORKER_LOST)
            elif renewed[attempt.lease] is not None:
                attempt._renewed_at = started
                if renewed[attempt.lease]:
                    attempt.stop(Reason.CANCELLED)
        return None not in renewed.values()

    async def _renewals(self) -> None:
        interval = self.settings.heartbeat_s / 2
        # Also stop when a database driver returns after swallowing task cancellation.
        while not self._background_stop.is_set():
            self._renew_now.clear()
            started, pause = time.monotonic(), interval
            due = [
                a
                for a in self.attempts.values()
                if not a._settled
                and not a.lost
                and (a._renew_requested or started - a._renewed_at >= interval)
            ]
            due.sort(key=lambda a: a._renewed_at)  # a slow chunk must not delay the oldest leases
            for attempt in due:
                attempt._renew_requested = False
            for offset in range(0, len(due), 1000):
                if not await self._renew_attempts(due[offset : offset + 1000]):
                    pause = interval / 10
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._renew_now.wait(), max(0, pause - (time.monotonic() - started))
                )

    async def _reaper(self) -> None:
        settings, store = self.settings, self.client.store
        failures: tuple[type[Exception], ...] = (OSError, *store.ERRORS)
        warned_at = time.monotonic()
        for number in itertools.count():
            await asyncio.sleep(settings.reaper_interval_s * random.uniform(0.8, 1.2))  # noqa: S311
            try:
                async with store.short() as tx:
                    reaped = await store.reap(tx)
                self.client._announce(reaped)
                for task in reaped:
                    log.warning(
                        "reaped task %s (%s): lease expired -> %s", task.id, task.type, task.state
                    )
                if number % _TIDY_ROUNDS:
                    continue
                if returned := await self.client._return_parked():
                    log.info("returned %d parked task(s) that no completion returned", returned)
                if time.monotonic() - warned_at >= _WARN_INTERVAL_S:
                    warned_at = time.monotonic()
                    await self._warn_about_missing_workflows()
                await self._scavenge()
            except failures as exc:
                log.warning("reaper failed: %s", exc)

    async def _scheduler(self) -> None:
        """Plan the next tasks of schedules. Many at once must not hold up the reaper."""
        settings, store = self.settings, self.client.store
        failures: tuple[type[Exception], ...] = (OSError, *store.ERRORS)
        schedules = Deliveries(self.client, {Schedules.name: Schedules()}, self._code)
        while True:
            await asyncio.sleep(settings.reaper_interval_s * random.uniform(0.8, 1.2))  # noqa: S311
            try:
                async with store.short() as tx:
                    news = await store.has_events(tx, Schedules.name)
            except failures as exc:
                log.warning("cannot look for schedules: %s", exc)
                continue
            while news:
                news = await schedules.deliver(Schedules.name)

    async def _warn_about_missing_workflows(self) -> None:
        """Events and tasks wait without a time limit: somebody must hear of a missing class."""
        store = self.client.store
        async with store.short() as tx:
            backlog = await store.workflow_backlog(tx, sorted(self.definitions))
        for row in backlog:
            for what, number, age_s in (
                ("event(s)", row.events, row.oldest_event_age_s),
                ("task(s)", row.queued_due, row.oldest_due_age_s),
            ):
                known = row.workflow in (*self.workflows, Schedules.name)
                if not known and (age_s or 0) > _WARN_INTERVAL_S:
                    log.warning(
                        "%d %s of workflow %r wait for a worker that has its class, the oldest"
                        " for %.0f s",
                        number,
                        what,
                        row.workflow,
                        age_s,
                    )

    def _workflow_stuck(self) -> None:
        log.critical("workflow code ignored its cancellation; exiting")
        self._exit_code = EXIT_FATAL
        if not self._stopping.is_set():
            self.request_shutdown()

    async def _purger(self) -> None:
        settings, store = self.settings, self.client.store
        failures: tuple[type[Exception], ...] = (OSError, *store.ERRORS)
        while True:
            await asyncio.sleep(settings.purge_interval_s * random.uniform(0.8, 1.2))  # noqa: S311
            try:
                deleted = 0
                while True:
                    async with store.short() as tx:
                        batch = await store.purge_tasks(
                            tx, settings.retention_s, settings.purge_batch
                        )
                    deleted += batch
                    if batch < settings.purge_batch:
                        break
                runs = settings.purge_batch
                while runs == settings.purge_batch:
                    async with store.short() as tx:
                        runs = await store.purge_runs(
                            tx, settings.retention_s, settings.run_retention_s, settings.purge_batch
                        )
                while True:
                    async with store.short() as tx:
                        expired = await store.purge_events(
                            tx, settings.retention_s, settings.purge_batch
                        )
                    for name, count in expired.items():
                        log.warning(
                            "purged %d unacknowledged events for subscription %r", count, name
                        )
                    if sum(expired.values()) < settings.purge_batch:
                        break
                if deleted:
                    log.info("purged %d terminal task(s)", deleted)
                parts = -1
                while parts:
                    async with store.short() as tx:
                        parts = await store.purge_streams(tx, settings.stream_retention_s)
            except failures as exc:
                log.warning("purge failed: %s", exc)

    async def _tick(self) -> None:
        while True:
            self._last_tick = time.monotonic()
            await asyncio.sleep(_WATCHDOG_TICK_S)

    def _watchdog(self, stop: threading.Event) -> None:
        """Abort the process when the event loop stops running (a handler blocked it).

        The stall must be seen twice in a row: after a SIGSTOP/SIGCONT this thread may wake before
        the loop's tick task, and a resumed loop catches up within milliseconds.
        """
        stalls = 0
        while not stop.wait(_WATCHDOG_TICK_S):
            stalled = time.monotonic() - self._last_tick
            stalls = stalls + 1 if stalled > self.settings.lease_s else 0
            if stalls >= 2:  # noqa: PLR2004  # two consecutive observations
                sys.stderr.write(
                    f"fronta worker {self.worker_id}: event loop blocked for {stalled:.0f}s;"
                    f" aborting (exit {EXIT_FATAL})\n"
                )
                sys.stderr.flush()
                os._exit(EXIT_FATAL)
