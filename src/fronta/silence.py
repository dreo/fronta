"""A limit for each answer of PostgreSQL: an open connection can fall silent without an end."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from typing import TYPE_CHECKING, Any

import psycopg

from fronta.pace import Pace

if TYPE_CHECKING:
    from typing import Self

    from psycopg.abc import PQGen


class Connection(psycopg.AsyncConnection[Any]):
    """A connection of Fronta itself. When an answer takes too long, it shuts its socket down.

    A cancellation is not enough: psycopg then sends a cancel request, a transaction block sends its
    ROLLBACK, and both wait for the same silent server.
    """

    answer_limit_s: float | None = None
    """For each round trip. None while the application runs its own statements."""
    _pace: Pace
    _answered = False

    @classmethod
    async def connect(cls, conninfo: str = "", **kwargs: Any) -> Self:  # noqa: ANN401
        """`pace` is one `Pace` for all connections that replace each other."""
        pace = kwargs.pop("pace", None) or Pace()
        await pace.turn()
        try:
            conn = await super().connect(conninfo, **kwargs)
        except (psycopg.Error, OSError):
            pace.failed()
            raise
        conn._pace = pace
        return conn

    async def wait[T](self, gen: PQGen[T], *args: Any, **kwargs: Any) -> T:  # noqa: ANN401
        try:
            result = await self._limited_wait(gen, *args, **kwargs)
        except psycopg.OperationalError:
            if self.closed:
                self._pace.failed()
            raise
        if self.closed:  # the last words of the server are a result too
            self._pace.failed()
        elif not self._answered and kwargs.get("timeout") is None:
            self._answered = True
            self._pace.answered()
        return result

    async def _limited_wait[T](self, gen: PQGen[T], *args: Any, **kwargs: Any) -> T:  # noqa: ANN401
        limit_s = self.answer_limit_s
        if limit_s is None or kwargs.get("timeout") is not None:  # `notifies()` ends by itself
            return await super().wait(gen, *args, **kwargs)
        silent = False

        def shut_down() -> None:
            nonlocal silent
            silent = True
            if self.closed:
                return
            connection = socket.socket(fileno=self.fileno())
            with contextlib.suppress(OSError):  # the server closed it before
                connection.shutdown(socket.SHUT_RDWR)
            connection.detach()  # the file descriptor belongs to the driver

        timer = asyncio.get_running_loop().call_later(limit_s, shut_down)
        try:
            return await super().wait(gen, *args, **kwargs)
        except psycopg.OperationalError as exc:
            if not silent:
                raise
            msg = f"no answer from PostgreSQL within {limit_s:.3g} s"
            raise psycopg.OperationalError(msg) from exc
        finally:
            timer.cancel()
            if silent:
                self.pgconn.finish()  # a pool replaces it
