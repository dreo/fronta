"""Work that must end also when its caller does not wait for it any more."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


async def finish_cleanup(operation: Awaitable[None]) -> None:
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
