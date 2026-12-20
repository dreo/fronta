"""A limit for each answer of PostgreSQL: an open connection can fall silent without an end."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from typing import TYPE_CHECKING, Any

import psycopg

if TYPE_CHECKING:
    from psycopg.abc import PQGen


class Connection(psycopg.AsyncConnection[Any]):
    """A connection of Fronta itself. When an answer takes too long, it shuts its socket down.

    A cancellation is not enough: psycopg then sends a cancel request, a transaction block sends its
    ROLLBACK, and both wait for the same silent server.
    """

    answer_limit_s: float | None = None
    """For each round trip. None while the application runs its own statements."""

    async def wait[T](self, gen: PQGen[T], *args: Any, **kwargs: Any) -> T:  # noqa: ANN401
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
