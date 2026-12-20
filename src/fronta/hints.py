"""The hints of a client: NOTIFY after a commit, from a connection of its own.

A NOTIFY in the transaction of a task would hold one lock of the whole server until the commit is on
disk: with many clients, nearly all commits would wait for this lock.
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg.pq import Escaping, ExecStatus

from fronta.model import Hint
from fronta.pace import Pace

if TYPE_CHECKING:
    from collections.abc import Iterable

log = logging.getLogger(__name__)

CHANNEL = "fronta_wake"
"""For workers. The payload is `<kind>:<value>` of the hint."""
FEED_CHANNEL = "fronta_feed"
"""For the consumers of subscriptions, without a payload."""

_GAP_S = 0.01
_ANSWER_LIMIT_S = 5.0
_MAX_WAITING = 10_000
_MAX_STATEMENT = 1_000

_NOTIFY = f"NOTIFY {CHANNEL}, ".encode()
_NOTIFY_FEED = (  # without a consumer for one of these states, it would only wake the workers
    f"SELECT pg_notify('{FEED_CHANNEL}', '') WHERE EXISTS ("  # noqa: S608  # only constants
    "SELECT FROM fronta.subscriptions WHERE states && '{%s}')"
)


def parse(payload: str) -> Hint:
    kind, _, value = payload.partition(":")
    return Hint(kind, value)  # type: ignore[arg-type]  # a worker ignores a kind that it does not know


class Hints:
    """At most one statement in 10 ms, and nobody waits for its answer.

    `send()` writes to the socket itself, so code that blocks the event loop directly after a commit
    does not delay the hint. Only what cannot leave at once needs the task `_work()`: without a
    connection, in the 10 ms after a statement, or while the server has not answered.
    """

    def __init__(self, dsn: str, kwargs: dict[str, Any]) -> None:
        self._dsn, self._kwargs = dsn, kwargs
        self._pace = Pace()
        self._loop = asyncio.get_running_loop()
        self._waiting: set[Hint] = set()
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._sent_at = -math.inf
        self._unsent = False  # the socket did not take the whole statement
        self._task: asyncio.Task[None] | None = None
        self._closed = False

    def send(self, hints: Iterable[Hint]) -> None:
        """Never blocks and never fails: a hint that gets lost costs at most a second."""
        if self._closed:
            return
        self._waiting.update(hints)
        if len(self._waiting) > _MAX_WAITING:  # the database does not answer
            log.warning("too many hints wait; dropping %d", len(self._waiting))
            self._waiting.clear()
        if self._waiting and self._task is None and not self._send_now():
            self._task = self._loop.create_task(self._work(), name="fronta-hints")

    def _send_now(self) -> bool:
        if self._conn is None or self._loop.time() < self._sent_at + _GAP_S:
            return False
        try:
            if self._ready(self._conn):
                self._send_statement(self._conn)
        except psycopg.Error as exc:
            self._disconnect(exc)
        return not (self._waiting or self._unsent)

    def _ready(self, conn: psycopg.AsyncConnection[Any]) -> bool:
        """Whether the last statement has left and has its answer."""
        pg = conn.pgconn
        if self._unsent:
            self._unsent = bool(pg.flush())
        for _ in range(2):  # the first read can return the last words of a closed connection
            pg.consume_input()
        while not self._unsent and not pg.is_busy():
            result = pg.get_result()
            if result is None:
                return True
            if result.status == ExecStatus.FATAL_ERROR:  # perhaps the last words of the server
                log.warning("the database refused hints: %s", result.get_error_message())
            else:
                self._pace.answered()
        return False

    def _send_statement(self, conn: psycopg.AsyncConnection[Any]) -> None:
        pg = conn.pgconn
        batch = [self._waiting.pop() for _ in range(min(len(self._waiting), _MAX_STATEMENT))]
        literal = Escaping(pg).escape_literal
        notices = [
            _NOTIFY + literal(f"{h.kind}:{h.value}".encode()) for h in batch if h.kind != "feed"
        ]
        if states := sorted(h.value for h in batch if h.kind == "feed"):
            notices.append((_NOTIFY_FEED % ",".join(states)).encode())
        self._sent_at = self._loop.time()
        pg.send_query(b";".join(notices))
        self._unsent = bool(pg.flush())

    async def _work(self) -> None:
        try:
            while self._waiting or self._unsent:
                try:
                    if self._conn is None:
                        await self._pace.turn()
                        self._conn = await psycopg.AsyncConnection.connect(
                            self._dsn, **self._kwargs
                        )
                    await self._answer(self._conn)
                    await asyncio.sleep(self._sent_at + _GAP_S - self._loop.time())
                    if self._waiting:
                        self._send_statement(self._conn)
                except (psycopg.Error, OSError) as exc:
                    self._disconnect(exc)
        finally:
            self._task = None

    async def _answer(self, conn: psycopg.AsyncConnection[Any]) -> None:
        while not self._ready(conn):
            event = asyncio.Event()
            fd = conn.fileno()
            self._loop.add_reader(fd, event.set)
            if self._unsent:
                self._loop.add_writer(fd, event.set)
            try:
                async with asyncio.timeout_at(self._sent_at + _ANSWER_LIMIT_S):
                    await event.wait()
            except TimeoutError:
                msg = f"no answer within {_ANSWER_LIMIT_S:g} s"
                raise TimeoutError(msg) from None
            finally:
                self._loop.remove_reader(fd)
                self._loop.remove_writer(fd)

    def _disconnect(self, exc: BaseException | None = None) -> None:
        if exc is not None:
            log.warning("hints lost their connection (%s)", exc)
            self._pace.failed()
        if self._conn is not None:
            self._conn.pgconn.finish()
            self._conn = None
        self._sent_at, self._unsent = -math.inf, False

    async def close(self, *, immediate: bool = False) -> None:
        """Send what waits, unless `immediate`, and send nothing after that."""
        if not immediate:
            try:
                async with asyncio.timeout(_ANSWER_LIMIT_S):
                    while self._task is not None:
                        await asyncio.wait({self._task})
                    if self._conn is not None:
                        await self._answer(self._conn)
            except (psycopg.Error, OSError) as exc:
                log.warning("the last hints are lost (%s); the workers look themselves", exc)
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._waiting.clear()
        self._disconnect()
