"""The end of transactions that the application commits itself.

Nobody tells the client about the commit. So a timer looks at the connection: a local value, without
a question to the database. Nothing here changes the connection or keeps it alive.
"""

from __future__ import annotations

import asyncio
import math
import weakref
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from fronta.model import Hint

_FIRST_LOOK_S = 0.001
_NEXT_LOOK = 0.1
"""A part of the time since the last enqueue, so a transaction of ten minutes costs 120 looks."""
_WAKE_ANYWAY_S = 0.25


@dataclass
class _Open:
    timer: asyncio.TimerHandle
    since: float
    wake_at: float = math.inf
    hints: set[Hint] = field(default_factory=set)


class OpenTransactions:
    """Gives hints to `wake` when the transaction that they belong to has ended.

    A pool can hand the connection to its next user before a look sees the end. So the hints also go
    out after `_WAKE_ANYWAY_S`, and once more when an end is visible.
    """

    def __init__(
        self, is_open: Callable[[Any], bool], wake: Callable[[Iterable[Hint]], None]
    ) -> None:
        self._is_open, self._wake = is_open, wake
        self._open: dict[weakref.ref[Any], _Open] = {}

    def add(self, conn: Any, hints: Iterable[Hint]) -> None:  # noqa: ANN401  # of the driver
        ref = weakref.ref(conn)
        loop = asyncio.get_running_loop()
        now = loop.time()
        entry = self._open.get(ref)
        if not self._is_open(conn):  # the enqueue has committed by itself
            if entry is not None:
                entry.timer.cancel()
                self._look(loop, ref)
            self._wake(hints)
            return
        if entry is None:
            entry = self._open[ref] = _Open(
                loop.call_later(_FIRST_LOOK_S, self._look, loop, ref), now
            )
        elif entry.timer.when() > now + _FIRST_LOOK_S:
            entry.timer.cancel()
            entry.timer = loop.call_later(_FIRST_LOOK_S, self._look, loop, ref)
        entry.since = now
        entry.wake_at = min(entry.wake_at, now + _WAKE_ANYWAY_S)
        entry.hints.update(hints)

    def _look(self, loop: asyncio.AbstractEventLoop, ref: weakref.ref[Any]) -> None:
        conn, entry, now = ref(), self._open[ref], loop.time()
        if conn is None or not self._is_open(conn):
            del self._open[ref]
            self._wake(entry.hints)
            return
        if now >= entry.wake_at:
            entry.wake_at = math.inf
            self._wake(entry.hints)
        pause = max(_FIRST_LOOK_S, (now - entry.since) * _NEXT_LOOK)
        entry.timer = loop.call_later(pause, self._look, loop, ref)

    def close(self) -> None:
        """Wake for all of them now: perhaps the commit comes soon."""
        entries, self._open = self._open, {}
        for entry in entries.values():
            entry.timer.cancel()
            self._wake(entry.hints)
