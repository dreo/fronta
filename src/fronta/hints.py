"""Coalesced NOTIFY hints, sent on their own connection outside durable task commits."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import psycopg

from fronta.silence import AnswerLimit

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fronta.model import Hint

log = logging.getLogger(__name__)

_SEND_LIMIT_S = 5.0
CHANNELS = {
    "task": "fronta_wake",
    "limit": "fronta_limit",
    "run": "fronta_run",
    "cancel": "fronta_cancel",
    "feed": "fronta_feed",
}


class Hints:
    def __init__(self, dsn: str, kwargs: dict[str, Any]) -> None:
        self.dsn, self.kwargs = dsn, kwargs
        self._pending: set[Hint] = set()
        self._task: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()
        self._closing = self._closed = False

    def add(self, hints: Iterable[Hint]) -> None:
        if self._closed:
            return
        self._pending.update(hints)
        if self._pending:
            self._ready.set()
            if self._task is None or self._task.done():
                self._task = asyncio.create_task(self._run(), name="fronta-hints")

    async def _send(
        self, conn: psycopg.AsyncConnection[Any], notices: list[tuple[str, str]]
    ) -> None:
        with AnswerLimit(conn, _SEND_LIMIT_S):
            async with conn.transaction():
                await conn.execute("SET LOCAL synchronous_commit = off")
                await conn.execute(
                    "SELECT pg_notify(c, CASE WHEN c='fronta_feed' THEN '' ELSE p END) "
                    "FROM unnest(%s::text[], %s::text[]) AS n(c, p) "
                    "WHERE c<>'fronta_feed' OR EXISTS (SELECT FROM fronta.subscriptions "
                    "WHERE states && string_to_array(p, ','))",
                    ([c for c, _ in notices], [p for _, p in notices]),
                )

    async def _run(self) -> None:
        conn = None
        delay = 0.1
        try:
            while True:
                await self._ready.wait()
                self._ready.clear()
                if self._closing and not self._pending:
                    return
                batch, self._pending = self._pending, set()
                notices = [(CHANNELS[h.kind], h.value) for h in batch if h.kind != "feed"]
                if states := sorted(h.value for h in batch if h.kind == "feed"):
                    notices.append((CHANNELS["feed"], ",".join(states)))
                try:
                    if conn is None:
                        conn = await psycopg.AsyncConnection.connect(self.dsn, **self.kwargs)
                    await self._send(conn, notices)
                    delay = 0.1
                    if self._closing:
                        self._ready.set()
                except (psycopg.Error, OSError):
                    self._pending |= batch
                    self._ready.set()
                    log.warning("hint delivery failed; retrying", exc_info=True)
                    if conn is not None:
                        await conn.close()
                        conn = None
                    await asyncio.sleep(delay)
                    delay = min(1.0, delay * 2)
        finally:
            if conn is not None:
                await conn.close()

    async def close(self, *, immediate: bool = False) -> None:
        self._closing = True
        self._ready.set()
        if self._task is not None and not immediate:
            try:
                await asyncio.wait_for(asyncio.shield(self._task), _SEND_LIMIT_S)
            except TimeoutError:
                log.warning("hint flush timed out; polling will recover")
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._pending.clear()
