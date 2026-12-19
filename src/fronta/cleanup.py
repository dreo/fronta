"""Cleanup that a cancellation delays but does not interrupt."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable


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
