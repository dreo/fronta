"""Delivery of run events to the workflow classes of a worker."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from typing import TYPE_CHECKING

from fronta import codec
from fronta.workflow import Run

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from typing import Any

    from fronta.client import Client
    from fronta.model import RunRow
    from fronta.workflow import Workflow

log = logging.getLogger("fronta.worker")

_MAX_EVENTS = 256
_MAX_EVENT_BYTES = 1024 * 1024
"""For one call of `on_events`. A single event can be larger: an input and a result of 1 MiB."""
_OUTAGE_PAUSE_S = 1.0


class WorkflowCode:
    """Runs methods of workflow classes: each call owns a locked run and a transaction."""

    def __init__(self, client: Client, on_stuck: Callable[[], None]) -> None:
        self.settings = client.settings
        self._on_stuck = on_stuck

    async def call[T](self, code: Coroutine[Any, Any, T]) -> T:
        """Wait for the code; its cancellation is ours.

        Code that ignores the cancellation would keep the run and the connection for ever: only the
        exit of the process frees them. But a database that has fallen silent can also hold it up,
        until its connection is given up, and that is no reason to exit.
        """
        settings = self.settings
        silence_s = settings.connect_timeout_s + settings.statement_timeout_s
        task = asyncio.ensure_future(code)
        try:
            await asyncio.wait({task})
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait({task}, timeout=settings.kill_timeout_s + silence_s)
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
                    pause = self.settings.poll_interval_s * random.uniform(0.8, 1.2)  # noqa: S311
                    await asyncio.wait_for(self._news.wait(), pause)
                self._news.clear()
                group.create_task(work(), name="fronta-delivery")

    async def _deliver(self, name: str) -> bool:
        """Bring one batch of events to one run; False: no run has any."""
        client, store = self.client, self.client.store
        row: RunRow | None = None
        in_code = False
        try:
            async with (
                client.transaction() as tx,
                asyncio.timeout(self.settings.workflow_timeout_s) as limit,
            ):
                row = await store.next_run(tx.conn, name, self._after[name])
                if row is None:
                    return False
                self._after[name] = row.id
                self.wake()  # there may be more runs
                seqs, events = await store.run_events(tx.conn, row, _MAX_EVENTS, _MAX_EVENT_BYTES)
                in_code = True
                async with Run(tx, row)._block(seqs) as run:
                    if events and not run.cancelled:
                        await self.code.call(self.workflows[name].on_events(run, events))
                    in_code = False
        except Exception as exc:  # the transaction is rolled back, and the events stay
            if row is None or (isinstance(exc, store.TEMPORARY_ERRORS) and not in_code):
                log.warning("delivery of run events failed (%s); trying again", exc)
                await asyncio.sleep(_OUTAGE_PAUSE_S)
                return False
            if limit.expired():
                timeout = self.settings.workflow_timeout_s
                exc = TimeoutError(f"on_events took longer than {timeout:g} s (workflow_timeout_s)")
            await self._failed(row, exc)
        return True

    async def _failed(self, row: RunRow, exc: Exception) -> None:
        error = codec.encode(codec.error_metadata(exc, self.settings.error_cap))
        store = self.client.store
        try:
            async with store.short() as tx:
                delay = await store.fail_run(tx, row, error)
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
