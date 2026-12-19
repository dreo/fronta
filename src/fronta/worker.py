"""The worker: claim loop, attempt controller, heartbeats, reaper, purger, listener, shutdown.

One `Attempt` controls one claimed task. The handler (or sandbox) runs as its own task; the
controller races it against the attempt timeout and stop requests, so no handler behavior can
trap the controller. The stop cause is recorded before stopping and is the single source of the
outcome. Heartbeats run until the attempt's final transition has committed.

Lease renewals have their own connection and an end-to-end budget, so the ordinary pool (claims,
progress, transitions, reaping, purging) can be saturated without a healthy attempt losing its
lease. Every attempt belongs to the worker until it is settled: a cancelled `run()` still stops
and settles (or explicitly abandons) each attempt before the pools close.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import random
import signal
import sys
import threading
import time
from collections import deque
from contextlib import AbstractAsyncContextManager
from enum import StrEnum
from typing import TYPE_CHECKING, Any, cast

import psycopg
from pydantic import BaseModel

from fronta import codec, runtime, sandbox, store
from fronta.definitions import ProcessTaskDefinition, TaskDefinition
from fronta.errors import (
    ConfigurationError,
    InputValidationError,
    NonRetryableError,
    ProgressTooLarge,
    ResultSerializationError,
)
from fronta.executors import AsyncioExecution, Execution, ProcessExecution, ProcessFailed
from fronta.model import Completion, CompletionKind, State

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from datetime import datetime
    from uuid import UUID

    from psycopg_pool import AsyncConnectionPool

    from fronta.config import Settings
    from fronta.model import JSON, TaskRow

log = logging.getLogger("fronta.worker")

EXIT_FATAL = 70
"""Exit status when an asyncio handler ignored cancellation past the grace period."""

EXIT_LOOP_FAILED = 71
"""Exit status when an essential background loop (listener, reaper, purger, watchdog tick) died
of an unexpected error: the worker shut down in order and leaves the restart to its supervisor."""

_TRANSITION_RETRY_S = 1.0
_TRANSITION_RETRY_MAX_S = 10.0
_WATCHDOG_TICK_S = 0.5
_FINAL_ERRORS = (NonRetryableError, InputValidationError, ResultSerializationError)


class Cause(StrEnum):
    TIMEOUT = "timeout"
    CANCEL = "cancel"
    SHUTDOWN = "shutdown"
    LOST = "lost"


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


class TaskContext[StateT]:
    """`Context` implementation handed to handlers."""

    def __init__(self, attempt: Attempt, state: StateT) -> None:
        self._attempt = attempt
        self.task_id = attempt.row.id
        self.attempt = attempt.row.attempt
        self.metadata = attempt.row.metadata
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
        async with worker.pool.connection() as conn:
            stored = await store.set_progress(conn, self.task_id, self._attempt.token, encoded)
        if not stored:
            self._attempt.stop(Cause.LOST)

    async def enqueue[I: BaseModel](  # noqa: PLR0913  # the public enqueue signature
        self,
        task: TaskDefinition[I, Any],
        input: I,
        *,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        concurrency_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        worker = self._attempt.worker
        async with worker.pool.connection() as conn:
            # The worker's own caps and deadline, never the process-global SDK configuration.
            # enqueue_with owns the commit/notification boundary on this autocommit connection.
            task_id = await task.enqueue_with(
                worker.settings,
                input,
                conn=conn,
                priority=priority,
                run_at=run_at,
                key=key,
                concurrency_key=concurrency_key,
                metadata=metadata,
            )

        if task.name in worker.definitions:
            worker._wake.set()
        return task_id


class Attempt:
    """Controller of one claimed task from claim to its final transition."""

    def __init__(
        self, worker: Worker[Any], row: TaskRow, *, claimed_at: float | None = None
    ) -> None:
        self.worker = worker
        self.row = row
        assert row.token is not None  # noqa: S101  # a claimed row always carries a token
        self.token = row.token
        self.cause: Cause | None = None
        self._stop_event = asyncio.Event()
        self._settled = False  # the final transition is done: heartbeats must end
        # Monotonic time before the claim was issued: a conservative bound on the lease's age.
        self.claimed_at = time.monotonic() if claimed_at is None else claimed_at
        self._renewed_at = self.claimed_at
        self._renew_requested = False
        self.ctx = TaskContext(self, worker.state)
        self.execution = self._make_execution()
        self.fatal = False
        self.task: asyncio.Task[None] | None = None

    def _make_execution(self) -> Execution:
        definition = self.worker.definitions[self.row.type]
        settings = self.worker.settings
        if isinstance(definition, ProcessTaskDefinition):
            return ProcessExecution(
                definition,
                self.row,
                bwrap_path=settings.bwrap_path,
                worker=self.worker.worker_id,
                result_cap=settings.result_cap,
                error_cap=settings.error_cap,
                kill_timeout_s=settings.kill_timeout_s,
            )
        return AsyncioExecution(definition, self.row, self.ctx, settings.result_cap)

    def stop(self, cause: Cause) -> None:
        """Record the cause (first one wins) and ask the attempt to end."""
        if self.cause is None:
            self.cause = cause
            if cause is Cause.CANCEL:
                self.ctx.cancelled.set()
            self._stop_event.set()

    async def run(self) -> None:
        try:
            if await self._fresh_lease():
                await self._run_execution()
        finally:
            self._settled = True

    async def _fresh_lease(self) -> bool:
        """A claim dispatched late may hold a partly consumed lease: renew it before running.

        False means nothing may run: the lease is gone (the reaper owns the row now) or the
        database could not confirm it, in which case the row is released without a charge.
        """
        settings = self.worker.settings
        delayed = time.monotonic() - self.claimed_at
        if delayed <= settings.heartbeat_s:
            return True
        self.ctx.log.warning("dispatched %.1fs after the claim; renewing the lease first", delayed)
        confirmed = await self.worker._renew_attempts([self])
        if self.cause is Cause.LOST:
            self.ctx.log.warning("lease lost before the attempt started; nothing runs")
            return False
        if not confirmed:
            await self._complete("release")
            return False
        return True

    async def _run_execution(self) -> None:  # one settlement protocol
        settings = self.worker.settings
        runner = asyncio.create_task(self.execution.run(), name=f"run-{self.row.id}")
        stop = asyncio.create_task(self._stop_event.wait(), name=f"stop-{self.row.id}")
        try:
            await asyncio.wait(
                {runner, stop},
                timeout=self.row.attempt_timeout_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            stopped = not runner.done()
            if stopped:
                if self.cause is None:
                    self.cause = Cause.TIMEOUT
                self.ctx.log.info("stopping attempt: %s", self.cause)
                await self._stop_execution()
                await asyncio.wait({runner}, timeout=settings.grace_s)
            if not runner.done():
                verified = await self._kill_execution()
                await asyncio.wait({runner}, timeout=settings.kill_timeout_s)
                if not runner.done():
                    self.fatal = isinstance(self.execution, AsyncioExecution)
                    self.ctx.log.error(
                        "attempt did not end after the grace period and the kill"
                        " (verified_dead=%s); %s",
                        verified,
                        "the worker will exit" if self.fatal else "cancelling the runner",
                    )
                    if not self.fatal:
                        # A cancelled process runner kills whatever its spawn started.
                        runner.cancel()
                        await asyncio.wait({runner}, timeout=settings.kill_timeout_s)
            if not isinstance(self.execution, AsyncioExecution):
                # The sandbox is verified dead before any outcome is written: a transition may
                # wait for the database, and nothing may run meanwhile. An init stuck in
                # uninterruptible I/O with SIGKILL pending keeps the attempt (and its slot) open
                # until the kernel releases it: "running" stays the honest state.
                while not await self._kill_execution():
                    self.ctx.log.error("sandbox not verified dead yet; waiting for it")
                    await asyncio.sleep(min(1.0, settings.kill_timeout_s))
            if stopped:
                await self._finish_stopped(runner)
            else:
                await self._finish_completed(runner)
        finally:
            await self._end_runner(runner)
            stop.cancel()

    async def _end_runner(self, runner: asyncio.Task[str]) -> None:
        """A controller owns its runner through cleanup, even if cancelled or failed early."""
        settings = self.worker.settings
        if isinstance(self.execution, AsyncioExecution):
            if not runner.done() and not self.fatal:
                if not runner.cancelling():
                    runner.cancel()
                await asyncio.wait({runner}, timeout=settings.grace_s + settings.kill_timeout_s)
                self.fatal = not runner.done()
            return
        await self._kill_execution()
        runner.cancel()
        while not runner.done():  # its cleanup is bounded by the configured timeouts
            await asyncio.wait({runner}, timeout=self.worker.settings.kill_timeout_s)
            if not runner.done():
                self.ctx.log.error("process runner still cleaning up; waiting for it")

    async def _stop_execution(self) -> None:
        try:
            await self.execution.stop()
        except OSError as exc:  # /proc or pidfd trouble: the hard kill is the backstop
            self.ctx.log.error("graceful stop failed: %s", exc)

    async def _kill_execution(self) -> bool:
        try:
            return await self.execution.kill(self.worker.settings.kill_timeout_s)
        except OSError as exc:
            self.ctx.log.error("kill failed: %s", exc)
            await asyncio.sleep(min(1.0, self.worker.settings.kill_timeout_s))  # never spin
            return False

    async def _finish_completed(self, runner: asyncio.Task[str]) -> None:
        """The execution ended on its own: its result or exception is the outcome."""
        if self.cause is Cause.LOST:
            self.ctx.log.warning("token lost; outcome discarded")
            return
        exc = None if runner.cancelled() else runner.exception()
        if exc is None and not runner.cancelled():
            result = runner.result()
            await self._complete("succeed", result)
        elif isinstance(exc, _FINAL_ERRORS):
            error = self._error_json(exc)
            await self._complete("fail_final", error)
        else:
            if isinstance(exc, ProcessFailed):
                failure = self._metadata_json(exc.metadata)
            elif exc is None:
                failure = codec.encode(
                    {"type": "CancelledError", "message": "handler cancelled itself"}
                )
            else:
                failure = self._error_json(exc)
            await self._complete("fail", failure)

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
        if runner.done() and not runner.cancelled() and runner.exception() is not None:
            self.ctx.log.info("runner ended after the stop: %r", runner.exception())
        if self.cause is Cause.TIMEOUT:
            metadata = {
                "type": "AttemptTimeout",
                "message": f"attempt exceeded {self.row.attempt_timeout_s} s",
            }
            timeout_error = codec.encode(metadata)
            await self._complete("fail", timeout_error)
        elif self.cause is Cause.CANCEL:
            await self._complete("cancel")
        elif self.cause is Cause.SHUTDOWN:
            await self._complete("release")
        else:
            self.ctx.log.warning("token lost; outcome discarded")

    async def _complete(self, kind: CompletionKind, data: str | None = None) -> None:
        outcome = await self.worker._completions.complete(
            Completion(self.row.id, self.token, kind, data)
        )
        if outcome is None:
            self.ctx.log.warning("%s rejected: token no longer valid", kind)
        else:
            self.ctx.log.info("%s -> %s", kind, outcome)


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
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


class Worker[StateT]:
    """Runs the listed task types until SIGTERM/SIGINT; `run()` returns the exit code."""

    def __init__(
        self,
        tasks: Sequence[TaskDefinition[Any, Any]],
        *,
        lifespan: Callable[[Worker[StateT]], AbstractAsyncContextManager[StateT]] | None = None,
        settings: Settings | None = None,
    ) -> None:
        if not tasks:
            msg = "a worker needs at least one task definition"
            raise ConfigurationError(msg)
        self.definitions: dict[str, TaskDefinition[Any, Any]] = {}
        for definition in tasks:
            if definition.name in self.definitions:
                msg = f"duplicate task type {definition.name!r}"
                raise ConfigurationError(msg)
            self.definitions[definition.name] = definition
        self.lifespan = lifespan
        self._settings = settings
        self.state: StateT = cast("StateT", None)
        self.worker_id = sandbox.worker_id()
        # Keyed by execution token, not task id: after a lost lease this worker can claim the same
        # task again while the earlier attempt is still winding down.
        self.attempts: dict[UUID, Attempt] = {}
        self._completions = _Completions(self._write_completions)
        self._pool: AsyncConnectionPool[Any] | None = None
        self._renewal_pool: AsyncConnectionPool[Any] | None = None
        self._wake = asyncio.Event()
        self._renew_now = asyncio.Event()
        self._stopping = asyncio.Event()
        self.started = asyncio.Event()
        self._immediate = asyncio.Event()
        self._exit_code = 0
        self._last_tick = time.monotonic()
        self._background_stop = threading.Event()
        self._signals = 0

    @property
    def settings(self) -> Settings:
        """Resolved on first use: importing a module that builds a Worker needs no environment."""
        if self._settings is None:
            self._settings = runtime.get_settings()
        return self._settings

    @property
    def pool(self) -> AsyncConnectionPool[Any]:
        if self._pool is None:
            msg = "worker is not running"
            raise RuntimeError(msg)
        return self._pool

    @property
    def renewal_pool(self) -> AsyncConnectionPool[Any]:
        """The connection reserved for lease renewals (never shared with claims or writes)."""
        if self._renewal_pool is None:
            msg = "worker is not running"
            raise RuntimeError(msg)
        return self._renewal_pool

    # ------------------------------------------------------------------ lifecycle

    def request_shutdown(self) -> None:
        """Begin a graceful shutdown; a second call skips the grace wait."""
        self._signals += 1
        if self._signals > 1:
            self._immediate.set()
        log.info("shutdown requested (%s)", "immediate" if self._immediate.is_set() else "graceful")
        self._stopping.set()
        self._wake.set()

    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.request_shutdown)
        try:
            return await self._run()
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)

    async def _run(self) -> int:
        settings = self.settings
        runtime.configure(settings)
        log.info("worker %s starting: types=%s", self.worker_id, sorted(self.definitions))
        self._pool = runtime.make_pool(settings, application_name="fronta-worker")
        self._renewal_pool = runtime.make_pool(
            settings,
            max_size=1,
            application_name="fronta-renewal",
            statement_timeout_s=settings.renew_timeout_s,
        )
        try:
            await runtime.open_ready(self._pool, settings.connect_timeout_s)
            await runtime.open_ready(self._renewal_pool, settings.connect_timeout_s)
            await self._start_checks()
            async with self._lifespan_cm() as state:
                self.state = state
                await self._serve()
        finally:
            await _finish_cleanup(self._close())
        return self._exit_code

    async def _close(self) -> None:
        """Finish owned cleanup even if the caller cancels run() repeatedly."""
        await self._completions.close()
        await runtime.close_hints(immediate=self._immediate.is_set())
        await self.renewal_pool.close()
        await self.pool.close()
        self._pool = None
        self._renewal_pool = None
        log.info("worker %s stopped (exit %s)", self.worker_id, self._exit_code)
        if self._exit_code == EXIT_FATAL:
            # An uncooperative coroutine also blocks event-loop teardown.
            logging.shutdown()
            os._exit(EXIT_FATAL)

    async def _write_completions(self, completions: list[Completion]) -> dict[int, State]:
        applied: dict[int, State] = {}

        async def write(conn: store.Conn) -> dict[int, State]:
            await _complete(conn, completions, applied)
            return applied

        await fenced_write(self.pool, log, "completion batch", write)
        if applied:
            runtime.hints(self.settings).feed(applied.values())
            runtime.hints(self.settings).wake(
                self.attempts[c.token].row.type
                for c in completions
                if applied.get(c.id) is State.QUEUED and c.token in self.attempts
            )
        return applied

    def _lifespan_cm(self) -> AbstractAsyncContextManager[Any]:
        if self.lifespan is None:
            return contextlib.nullcontext(None)
        return self.lifespan(self)

    async def _start_checks(self) -> None:
        async with asyncio.timeout(self.settings.connect_timeout_s), self.pool.connection() as conn:
            await store.check_schema(conn)
        # One transaction: either every definition is published or none is.
        async with self.pool.connection() as conn, conn.transaction():
            for definition in self.definitions.values():
                spec = definition.spec
                previous = await store.publish_task_type(conn, spec)
                if previous is not None and previous != spec.fingerprint:
                    log.warning(
                        "definition of %r changed (fingerprint %s -> %s): last writer wins",
                        definition.name,
                        previous[:12],
                        spec.fingerprint[:12],
                    )
        probed: set[tuple[Any, ...]] = set()
        for definition in self.definitions.values():
            if isinstance(definition, ProcessTaskDefinition):
                identity = definition.sandbox.identity()
                if identity not in probed:
                    await sandbox.probe(
                        self.settings.bwrap_path,
                        definition.sandbox,
                        self.worker_id,
                        kill_timeout_s=self.settings.kill_timeout_s,
                    )
                    probed.add(identity)
        if probed:
            await self._scavenge()

    async def _scavenge(self) -> None:
        try:
            killed = await asyncio.to_thread(sandbox.scavenge_orphans)
        except OSError as exc:
            log.warning("scavenger failed: %s", exc)
            return
        if killed:
            log.warning("scavenged %d orphaned sandbox processes", killed)

    async def _serve(self) -> None:
        # A Worker may be constructed long before it starts. The watchdog measures event-loop
        # progress while serving, so its baseline must begin here rather than in __init__.
        self._last_tick = time.monotonic()
        watchdog = threading.Thread(target=self._watchdog, name="fronta-watchdog", daemon=True)
        watchdog.start()
        loops = [
            asyncio.create_task(self._tick(), name="tick"),
            asyncio.create_task(self._listen(), name="listener"),
            asyncio.create_task(self._renewals(), name="renewals"),
            asyncio.create_task(self._reaper(), name="reaper"),
            asyncio.create_task(self._purger(), name="purger"),
        ]
        for loop_task in loops:
            loop_task.add_done_callback(self._loop_ended)
        self.started.set()
        try:
            await self._claim_loop()
            await self._drain()
        except BaseException:
            # Cancelled (or a controller bug): the attempts still belong to this worker. Settle
            # them like an immediate shutdown before the resources they need go away.
            self._stopping.set()
            self._immediate.set()
            self._wake.set()
            await self._drain()
            raise
        finally:
            await _finish_cleanup(self._stop_loops(loops))

    async def _stop_loops(self, loops: list[asyncio.Task[None]]) -> None:
        # Handler cleanup still owns lifespan resources and renewal connections here.
        await self._abandon_leftovers()
        self._background_stop.set()
        for loop_task in loops:
            loop_task.cancel()
        await asyncio.gather(*loops, return_exceptions=True)

    async def _drain(self) -> None:
        """Let running attempts finish within the grace period, then stop and settle the rest.

        Settling means each attempt's stop protocol (grace, kill) plus its fenced transition. A
        graceful shutdown waits for the transition without a deadline: only the database can hold
        it, and a completed attempt is never left unrecorded. A second signal skips the handler
        grace, waits out the stop protocol, then cancels whatever is still unsettled (a
        cancelled controller still kills its sandbox on the way out) before the worker exits.
        """
        settings = self.settings
        pending = {a.task for a in self.attempts.values() if a.task is not None}
        if pending and not self._immediate.is_set():
            log.info(
                "waiting up to %.0fs for %d running attempt(s)", settings.grace_s, len(pending)
            )
            await self._wait_all(pending, settings.grace_s, stop_on_immediate=True)
        for attempt in list(self.attempts.values()):
            attempt.stop(Cause.SHUTDOWN)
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
            left = sorted(a.row.id for a in self.attempts.values())
            log.error("immediate shutdown abandoned unsettled attempt(s): %s", left)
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

        Grace, then kill + runner wait + runner cancellation (with its own kill), then the
        pre-transition verification, then the final kill and runner wait: six kill timeouts.
        """
        return self.settings.grace_s + 6 * self.settings.kill_timeout_s + 1.0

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
        types = sorted(self.definitions)
        ceiling = self.settings.poll_interval_s
        initial = min(0.05, ceiling)
        delay = initial
        while not self._stopping.is_set():
            self._wake.clear()
            free = self.settings.concurrency - len(self.attempts)
            if free > 0 and await self._claim_batch_and_dispatch(types, free):
                delay = initial
                continue
            if self._stopping.is_set():
                return
            timeout = min(ceiling, delay * random.uniform(0.8, 1.2))  # noqa: S311  # poll jitter
            try:
                await asyncio.wait_for(self._wake.wait(), timeout)
                delay = initial
            except TimeoutError:
                delay = min(ceiling, delay * 2)

    async def _claim_batch_and_dispatch(self, types: list[str], count: int) -> bool:
        claimed_at = time.monotonic()
        settings = self.settings
        try:
            async with self.pool.connection() as conn:
                rows = await store.claim(
                    conn,
                    types=types,
                    worker=self.worker_id,
                    lease_s=settings.lease_s,
                    deadline_s=settings.poll_interval_s,
                    count=count,
                )
        except (psycopg.OperationalError, psycopg.InterfaceError):
            await self._release_orphans()
            return False
        except psycopg.Error as exc:
            log.warning("batch claim failed: %s", exc)
            await asyncio.sleep(_TRANSITION_RETRY_S)
            return False
        if self._stopping.is_set():
            await self._release_unstarted(rows)
            return False
        if rows:
            runtime.hints(settings).feed(["running"])
        for row in rows:
            self._start_attempt(row, claimed_at)
        return bool(rows)

    async def _release_orphans(self) -> None:
        async def release(conn: store.Conn) -> object:
            while True:
                rows = await store.release_orphans(conn, self.worker_id, list(self.attempts))
                if rows:
                    runtime.hints(self.settings).feed(s for _, _, s in rows)
                    runtime.hints(self.settings).wake(t for _, t, s in rows if s is State.QUEUED)
                if len(rows) < 256:  # noqa: PLR2004  # same bound as claims
                    return True

        await fenced_write(
            self.pool, log, "release orphaned claims", release, abort=self._immediate
        )

    async def _release_unstarted(self, rows: list[TaskRow]) -> None:
        """Rows claimed while the shutdown signal landed go straight back to the queue."""
        completions = [Completion(r.id, r.token, "release") for r in rows if r.token is not None]
        applied = await fenced_write(
            self.pool,
            log,
            "release unstarted claims",
            lambda conn: store.complete(conn, completions),
            abort=self._immediate,
        )
        if applied:
            runtime.hints(self.settings).feed(applied.values())
            runtime.hints(self.settings).wake(
                r.type for r in rows if applied.get(r.id) is State.QUEUED
            )

    def _start_attempt(self, row: TaskRow, claimed_at: float | None = None) -> None:
        attempt = Attempt(self, row, claimed_at=claimed_at)
        self.attempts[attempt.token] = attempt
        attempt.ctx.log.info("claimed")
        attempt.task = asyncio.create_task(attempt.run(), name=f"attempt-{row.id}")
        attempt.task.add_done_callback(lambda _: self._attempt_done(attempt))

    def _attempt_done(self, attempt: Attempt) -> None:
        self.attempts.pop(attempt.token, None)
        task = attempt.task
        if task is not None and not task.cancelled() and task.exception() is not None:
            attempt.ctx.log.error("attempt controller crashed", exc_info=task.exception())
        if attempt.fatal:
            log.critical("handler of task %s ignored cancellation; exiting", attempt.row.id)
            self._exit_code = EXIT_FATAL
            if not self._stopping.is_set():
                self.request_shutdown()
        self._wake.set()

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

    async def _listen(self) -> None:
        settings = self.settings
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(
                    runtime.dsn_of(settings),
                    **runtime.connection_kwargs(settings, "fronta-listener"),
                ) as conn:
                    await conn.execute(
                        f"LISTEN {store.WAKE_CHANNEL}; LISTEN {store.CANCEL_CHANNEL}"
                    )
                    log.info("listening for notifications")
                    while True:
                        async for notice in conn.notifies(timeout=settings.poll_interval_s):
                            self._on_notify(notice.channel, notice.payload)
            except (psycopg.Error, OSError) as exc:
                log.warning("listener lost the connection (%s); reconnecting", exc)
                await asyncio.sleep(_TRANSITION_RETRY_S)

    def _on_notify(self, channel: str, payload: str) -> None:
        if channel == store.WAKE_CHANNEL:
            if not payload or payload in self.definitions:
                self._wake.set()
        elif channel == store.CANCEL_CHANNEL:
            with contextlib.suppress(ValueError):
                task_id = int(payload)
                for attempt in self.attempts.values():
                    if attempt.row.id == task_id:
                        # Hints can arrive after requeue: only the current token's durable flag
                        # authorizes cancellation. Wake the reserved renewal connection to check.
                        attempt._renew_requested = True
                        self._renew_now.set()

    async def _renew_attempts(self, attempts: list[Attempt]) -> bool:
        settings = self.settings
        started = time.monotonic()
        live = []
        for attempt in attempts:
            if started - attempt._renewed_at >= settings.lease_s:
                attempt.ctx.log.warning("lease lost: no confirmed renewal before the deadline")
                attempt.stop(Cause.LOST)
            elif not attempt._settled and attempt.cause is not Cause.LOST:
                live.append(attempt)
        attempts = live
        if not attempts:
            return False
        remaining = min(a._renewed_at + settings.lease_s - started for a in attempts)
        budget = min(settings.renew_timeout_s, max(0.001, remaining))
        try:
            async with asyncio.timeout(budget), self.renewal_pool.connection() as conn:
                beats = await store.heartbeat(
                    conn, [(a.row.id, a.token) for a in attempts], settings.lease_s
                )
        except (TimeoutError, psycopg.OperationalError, psycopg.InterfaceError) as exc:
            log.warning("lease renewal unconfirmed: %s", exc)
            return False
        for attempt in attempts:
            if attempt.token not in beats:
                attempt.ctx.log.warning("heartbeat rejected: lease lost")
                attempt.stop(Cause.LOST)
            else:
                attempt._renewed_at = started
                if beats[attempt.token] is not None:
                    attempt.stop(Cause.CANCEL)
        return True

    async def _renewals(self) -> None:
        interval = self.settings.heartbeat_s / 2
        # Also stop when a database driver returns after swallowing task cancellation.
        while not self._background_stop.is_set():
            self._renew_now.clear()
            started = time.monotonic()
            due = [
                a
                for a in self.attempts.values()
                if not a._settled
                and a.cause is not Cause.LOST
                and (a._renew_requested or started - a._renewed_at >= interval)
            ]
            for attempt in due:
                attempt._renew_requested = False
            for offset in range(0, len(due), 1000):
                await self._renew_attempts(due[offset : offset + 1000])
                for attempt in self.attempts.values():
                    if time.monotonic() - attempt._renewed_at >= self.settings.lease_s:
                        attempt.stop(Cause.LOST)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._renew_now.wait(), max(0, interval - (time.monotonic() - started))
                )

    async def _reaper(self) -> None:
        settings = self.settings
        has_processes = any(isinstance(d, ProcessTaskDefinition) for d in self.definitions.values())
        while True:
            await asyncio.sleep(settings.reaper_interval_s * random.uniform(0.8, 1.2))  # noqa: S311
            try:
                async with self.pool.connection() as conn:
                    reaped = await store.reap(conn)
                if reaped:
                    runtime.hints(settings).feed(s for _, _, s in reaped)
                    runtime.hints(settings).wake(t for _, t, s in reaped if s is State.QUEUED)
                for task_id, task_type, state in reaped:
                    log.warning(
                        "reaped task %s (%s): lease expired -> %s", task_id, task_type, state
                    )
                if has_processes:
                    await self._scavenge()
            except (psycopg.Error, OSError) as exc:
                log.warning("reaper failed: %s", exc)

    async def _purger(self) -> None:
        settings = self.settings
        while True:
            await asyncio.sleep(settings.purge_interval_s * random.uniform(0.8, 1.2))  # noqa: S311
            try:
                deleted = 0
                while True:
                    async with self.pool.connection() as conn:
                        batch = await store.purge_tasks(
                            conn, settings.retention_s, settings.purge_batch
                        )
                    deleted += batch
                    if batch < settings.purge_batch:
                        break
                while True:
                    async with self.pool.connection() as conn:
                        expired = await store.purge_events(
                            conn, settings.retention_s, settings.purge_batch
                        )
                    for name, count in expired:
                        log.warning(
                            "purged %d unacknowledged events for subscription %r", count, name
                        )
                    if sum(count for _, count in expired) < settings.purge_batch:
                        break
                if deleted:
                    log.info("purged %d terminal task(s)", deleted)
            except (psycopg.Error, OSError) as exc:
                log.warning("purge failed: %s", exc)

    async def _tick(self) -> None:
        while True:
            self._last_tick = time.monotonic()
            await asyncio.sleep(_WATCHDOG_TICK_S)

    def _watchdog(self) -> None:
        """Abort the process when the event loop stops running (a handler blocked it).

        The stall must be seen twice in a row: after a SIGSTOP/SIGCONT this thread may wake before
        the loop's tick task, and a resumed loop catches up within milliseconds.
        """
        stalls = 0
        while not self._background_stop.wait(_WATCHDOG_TICK_S):
            stalled = time.monotonic() - self._last_tick
            stalls = stalls + 1 if stalled > self.settings.lease_s else 0
            if stalls >= 2:  # noqa: PLR2004  # two consecutive observations
                sys.stderr.write(
                    f"fronta worker {self.worker_id}: event loop blocked for {stalled:.0f}s;"
                    f" aborting (exit {EXIT_FATAL})\n"
                )
                sys.stderr.flush()
                os._exit(EXIT_FATAL)


async def _finish_cleanup(operation: Awaitable[None]) -> None:
    """Defer repeated caller cancellations until owned cleanup is complete."""
    cleanup = asyncio.ensure_future(operation)
    cancelled = False
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            cancelled = True
    cleanup.result()
    if cancelled:
        raise asyncio.CancelledError


async def _complete(
    conn: store.Conn, completions: list[Completion], applied: dict[int, State]
) -> None:
    """Write a batch; a value PostgreSQL refuses costs only its own task, never its neighbours.

    The codec rejects what `jsonb` is known to refuse. This is the backstop for the rest: the rows
    are written one by one, and the refused value is replaced by an error that can be stored.
    `applied` collects the committed rows, so a retry after a lost connection skips them.
    """
    completions = [c for c in completions if c.id not in applied]
    try:
        applied |= await store.complete(conn, completions)
    except psycopg.DataError as exc:
        if len(completions) > 1:
            log.warning("completion batch refused (%s); writing its rows one by one", exc)
            for completion in completions:
                await _complete(conn, [completion], applied)
            return
        [refused] = completions
        log.error("task %s: the database refused its %s value: %s", refused.id, refused.kind, exc)
        error = codec.encode(
            {
                "type": ResultSerializationError.__name__,
                "message": f"the database refused the value (SQLSTATE {exc.sqlstate})",
            }
        )
        # The same result would be refused again; a failure keeps its retry policy.
        kind: CompletionKind = "fail_final" if refused.kind == "succeed" else refused.kind
        applied |= await store.complete(conn, [Completion(refused.id, refused.token, kind, error)])


async def fenced_write[T](
    pool: AsyncConnectionPool[Any],
    log_: logging.Logger | logging.LoggerAdapter[logging.Logger],
    what: str,
    op: Callable[[store.Conn], Awaitable[T]],
    *,
    abort: asyncio.Event | None = None,
) -> T | None:
    """Run a fenced write, retrying connection errors until the database gives a definitive answer.

    A definitive answer is 1 row (applied) or 0 rows (the token is gone: the reaper acted while
    the database was unreachable). Anything else is a bug and is logged, not retried. `abort`
    (an immediate shutdown) ends the retries at the next check and cuts a retry sleep short;
    cancellation ends them at once.
    """
    delay = _TRANSITION_RETRY_S
    while True:
        if abort is not None and abort.is_set():
            log_.error("%s abandoned by an immediate shutdown", what)
            return None
        try:
            async with pool.connection() as conn:
                outcome = await op(conn)
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            log_.warning("%s failed (%s); retrying in %.0fs", what, exc, delay)
            if abort is None:
                await asyncio.sleep(delay)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(abort.wait(), delay)
            delay = min(delay * 2, _TRANSITION_RETRY_MAX_S)
            continue
        except psycopg.Error:
            log_.exception("%s failed permanently; the reaper will requeue", what)
            return None
        if outcome is None or outcome is False:
            log_.warning("%s rejected: token no longer valid", what)
        else:
            log_.info("%s -> %s", what, outcome)
        return outcome
