"""Work that must end also when its caller does not wait for it any more."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from asyncio.subprocess import Process
    from collections.abc import Awaitable, Callable


async def _finish[T](operation: Awaitable[T]) -> tuple[asyncio.Future[T], bool]:
    """Wait for the end of `operation`. The flag says that the caller was cancelled meanwhile."""
    task = asyncio.ensure_future(operation)
    cancelled = False
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            cancelled = True
    return task, cancelled


async def finish_cleanup(operation: Awaitable[None]) -> None:
    """Defer repeated caller cancellations until owned cleanup is complete."""
    cleanup, cancelled = await _finish(operation)
    cleanup.result()
    if cancelled:
        raise asyncio.CancelledError


async def started(creation: Awaitable[Process]) -> tuple[Process, bool]:
    """The process of `asyncio.create_subprocess_exec()`, also if the caller is cancelled meanwhile.

    Then the flag is true: the caller must kill the process and raise `CancelledError`. A cancel
    inside of the creation can wait for ever (CPython 3.13: for the end of a process whose pipes
    are not connected yet), and the caller would not know the process.
    """
    creating, cancelled = await _finish(creation)
    if cancelled and creating.exception() is not None:
        raise asyncio.CancelledError
    return creating.result(), cancelled


async def in_own_thread[*Ts, T](function: Callable[[*Ts], T], *args: *Ts) -> T:
    """Run a blocking call: a walk over `/proc`, or a question to a slow name server.

    Not `asyncio.to_thread`: the application can keep every thread of the default executor busy.
    The exit of the process does not wait for the thread.
    """
    outcome: concurrent.futures.Future[T] = concurrent.futures.Future()
    outcome.set_running_or_notify_cancel()  # only the caller can be cancelled, not the call

    def call() -> None:
        try:
            outcome.set_result(function(*args))
        except BaseException as exc:  # the caller gets it
            outcome.set_exception(exc)

    threading.Thread(target=call, name="fronta-call", daemon=True).start()
    return await asyncio.wrap_future(outcome)
