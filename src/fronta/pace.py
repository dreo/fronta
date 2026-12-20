"""One rule for everything that connects again by itself: the listener, the sender and each pool."""

from __future__ import annotations

import asyncio
import random
import time

_FIRST_S, _MAX_S = 0.1, 1.0
_CALM_S = 10.0


class Pace:
    """The pause before the next connection. It grows until a new connection answers a query.

    To connect is not enough: a server or a proxy can accept each connection and close it at once.
    If it answers one query and then closes, the pause also stays: it starts from the beginning only
    after some calm seconds. Without a pause, some processes use all local ports in a minute.
    """

    def __init__(self) -> None:
        self._failing = False
        self._pause = 0.0
        self._next = 0.0

    async def turn(self) -> None:
        """Wait until the next try is due. While it fails, only one of all that wait can try."""
        while self._failing and (left := self._next - time.monotonic()) > 0:
            await asyncio.sleep(left)
        if self._failing:
            self._grow()

    def answered(self) -> None:
        """A new connection has answered its first query."""
        self._failing = False

    def failed(self) -> None:
        """No connection, or a lost one. Many that end together count once."""
        if self._failing and time.monotonic() < self._next:
            return
        self._failing = True
        self._grow()

    def _grow(self) -> None:
        now = time.monotonic()
        before = self._pause if now < self._next + _CALM_S else 0.0
        self._pause = min(_MAX_S, before * 2 or _FIRST_S)
        self._next = now + self._pause * random.uniform(0.8, 1)  # noqa: S311
