"""The live text of tasks, from `ctx.stream` in a worker to `client.stream` in any process.

It is for watching, so it must never harm the database or the task. A worker writes the new text of
all its tasks together, a few times in a second, with a limit for each task and for the whole write.
What is over the limit is left out, and the reader hears how much. A client asks once for all its
readers.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
import re
import time
from collections import deque
from typing import TYPE_CHECKING, Any

from fronta import codec
from fronta.errors import InvalidInput, TaskNotFound
from fronta.model import KIB, MIB, StreamChunk, StreamPart, StreamPlace

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from uuid import UUID

    from fronta.config import Settings
    from fronta.model import StreamNews
    from fronta.store import Store

log = logging.getLogger("fronta.stream")

WRITE_S = 0.2
"""The pause between two writes of a worker, and between two looks of a client."""
_TASK_BYTES = 64 * KIB
_WRITE_BYTES = MIB
_LEAST_BYTES = KIB
_LAST_WRITE_S = 2.0
"""The end of a task waits this long for its last text."""
_READERS = 32
"""In one query; each can get up to `stream_cap` bytes."""
_OUTAGE_S = 30.0
"""Readers wait this long for a database that does not answer."""
_PART_COST = 64
"""Bytes that the store needs for a part besides its text: they limit the number of short ones."""
_PAUSE_S = 0.001
"""After each 64 KiB of a task. Without it, a function that only writes would keep the interpreter
from the threads of the store, and the worker would lose its leases."""
_POSITION = re.compile(r"([0-9]{1,18})-([0-9]{1,18})")


class _Text:
    """The text of one attempt that is not written yet."""

    def __init__(self, lease: tuple[int, UUID]) -> None:
        self._lease = lease
        self._start = 0
        self._data = bytearray()
        self._written: deque[tuple[int, int]] = deque()  # start and size of what the store has
        self._size = 0
        self._unpaused = 0  # the cost of the text since the last pause
        self.unconfirmed = False

    @property
    def waits(self) -> bool:
        return bool(self._data) or self.unconfirmed

    @property
    def has_news(self) -> bool:
        return bool(self._data)

    def add(self, text: str) -> float:
        """Returns how long the task must pause now."""
        data = codec.sanitize(text).encode()
        self._data += data
        if len(self._data) > 2 * _TASK_BYTES:
            self._cut(_TASK_BYTES)
        self._unpaused += len(data) + _PART_COST
        if self._unpaused < _TASK_BYTES:
            return 0
        self._unpaused = 0
        return _PAUSE_S

    def _cut(self, limit: int) -> None:
        """Leave out the oldest text, up to the begin of a line if there is one near."""
        cut = len(self._data) - limit
        if cut <= 0:
            return
        line = self._data.find(b"\n", cut - 1, cut + limit // 2) + 1
        cut = line or cut
        while cut < len(self._data) and self._data[cut] & 0xC0 == 0x80:  # noqa: PLR2004  # in a character
            cut += 1
        del self._data[:cut]
        self._start += cut

    def take(self, limit: int, cap: int) -> StreamPart:
        self._cut(limit)
        cost = len(self._data) + _PART_COST
        self._written.append((self._start, cost))
        self._size += cost
        while self._size > cap and len(self._written) > 1:
            self._size -= self._written.popleft()[1]
        part = StreamPart(*self._lease, self._start, self._data.decode(), self._written[0][0])
        self._start += len(self._data)
        self._data.clear()
        self.unconfirmed = True
        return part


class StreamWriter:
    """Writes for all attempts of a worker."""

    def __init__(self, store: Store[Any], settings: Settings) -> None:
        self._store, self._cap = store, settings.stream_cap
        self._texts: dict[tuple[int, UUID], _Text] = {}
        self._parts: list[StreamPart] = []  # on their way, or to be repeated
        self._news = asyncio.Event()
        self._tried = asyncio.Event()  # `run` sets it after each write and puts a new one here
        self._failed = False

    def add(self, lease: tuple[int, UUID], text: str) -> float:
        """Returns how long the task must pause now."""
        if not text:
            return 0
        self._news.set()
        return self._texts.setdefault(lease, _Text(lease)).add(text)

    async def run(self) -> None:
        """All writes of the worker, so also many short tasks do not make more of them."""
        while True:
            await self._news.wait()
            self._news.clear()
            await self._write()
            self._tried.set()
            self._tried = asyncio.Event()
            await asyncio.sleep(WRITE_S)

    async def finish(self, lease: tuple[int, UUID]) -> None:
        """Wait until all text of an attempt is stored: its readers stop when the task has ended."""
        text = self._texts.get(lease)
        if text is None:
            return
        try:
            async with asyncio.timeout(_LAST_WRITE_S):
                while text.waits:
                    await self._tried.wait()
        except TimeoutError:
            log.warning("the last text of task %s is not stored in time", lease[0])
        finally:
            self.forget(lease)

    def forget(self, lease: tuple[int, UUID]) -> None:
        self._texts.pop(lease, None)

    async def _write(self) -> None:
        if not self._parts:
            news = [text for text in self._texts.values() if text.has_news]
            if not news:
                return
            limit = max(_LEAST_BYTES, min(_TASK_BYTES, _WRITE_BYTES // len(news)))
            self._parts = [text.take(limit, self._cap) for text in news]
        store = self._store
        no_answer: tuple[type[Exception], ...] = (TimeoutError, *store.TEMPORARY_ERRORS)
        try:
            async with store.short() as tx:
                await store.write_stream(tx, self._parts)
        except no_answer as exc:  # the same parts come again with the next write
            if not self._failed:
                log.warning("the text of the tasks is not stored now: %s", exc)
            self._failed = True
            self._news.set()
            return
        except Exception:  # nothing here may end a task or the worker: the text is lost
            log.exception("the text of %d task(s) cannot be stored", len(self._parts))
        else:
            self._failed = False
        for part in self._parts:
            if (written := self._texts.get((part.task_id, part.token))) is not None:
                written.unconfirmed = False
        self._parts = []


class StreamReaders:
    """All readers of one client."""

    def __init__(self, store: Store[Any]) -> None:
        self._store = store
        self._waiting: dict[asyncio.Future[StreamNews], StreamPlace] = {}
        self._task: asyncio.Task[None] | None = None

    async def read(self, task_id: int, after: str | None) -> AsyncIterator[StreamChunk]:
        run, end = _parse(after)
        while True:
            news = await self._next(StreamPlace(task_id, run, end))
            if not news.known:
                msg = f"no task {task_id}"
                raise TaskNotFound(msg)
            for number, parts in itertools.groupby(news.parts, key=lambda part: part[0]):
                restarted = run not in (0, number)
                if number != run:
                    run, end = number, 0
                texts: list[str] = []
                skipped = 0
                for _, start, text in parts:
                    if start > end and texts:
                        yield StreamChunk("".join(texts), f"{run}-{end}", restarted, skipped)
                        texts, skipped, restarted = [], 0, False
                    skipped += start - end
                    texts.append(text)
                    end = start + codec.utf8_len(text)
                yield StreamChunk("".join(texts), f"{run}-{end}", restarted, skipped)
            if _is_restart(run, news):  # it has not written yet
                run, end = news.run, 0
                yield StreamChunk("", f"{run}-0", restarted=True)
            if news.ended:
                return

    async def _next(self, place: StreamPlace) -> StreamNews:
        future: asyncio.Future[StreamNews] = asyncio.get_running_loop().create_future()
        self._waiting[future] = place
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._look(), name="fronta-streams")
        try:
            return await future
        finally:
            self._waiting.pop(future, None)

    async def _look(self) -> None:
        answered = time.monotonic()
        while self._waiting:
            for some in itertools.batched(list(self._waiting.items()), _READERS):
                try:
                    async with self._store.short() as tx:
                        found = await self._store.read_streams(tx, [place for _, place in some])
                except Exception as exc:
                    temporary = isinstance(exc, self._store.TEMPORARY_ERRORS)
                    if temporary and time.monotonic() - answered < _OUTAGE_S:
                        break
                    self._fail(exc)
                    return
                answered = time.monotonic()
                for (future, place), news in zip(some, found, strict=True):
                    is_new = news.parts or news.ended or _is_restart(place.run, news)
                    if not future.done() and (is_new or not news.known):
                        future.set_result(news)
            await asyncio.sleep(WRITE_S)

    def _fail(self, exc: Exception) -> None:
        for future in self._waiting:
            if not future.done():
                future.set_exception(exc)

    async def close(self) -> None:
        self._fail(RuntimeError("the client was closed"))
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None


def _is_restart(run: int, news: StreamNews) -> bool:
    """The reader has text of an earlier start."""
    return run != 0 and news.run not in (0, run)


def _parse(position: str | None) -> tuple[int, int]:
    if position is None:
        return 0, 0
    match = _POSITION.fullmatch(position)
    if match is None:
        msg = f"after must be the `position` of a chunk, got {position!r}"
        raise InvalidInput(msg)
    return int(match[1]), int(match[2])
