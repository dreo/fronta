"""A limit for the answers of PostgreSQL: an open connection can fall silent without an end."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from typing import Any, Self

import psycopg


class AnswerLimit:
    """Shuts the socket of the connection down when the time is over, so that no wait remains.

    A cancellation is not enough: psycopg then sends a cancel request, a transaction block sends its
    ROLLBACK, and both wait for the same silent server.
    """

    def __init__(self, conn: psycopg.AsyncConnection[Any], limit_s: float) -> None:
        self._conn, self._limit_s = conn, limit_s
        self._expired = False
        self.start()

    def start(self) -> None:
        self._timer = asyncio.get_running_loop().call_later(self._limit_s, self._expire)

    def stop(self) -> None:
        self._timer.cancel()

    def _expire(self) -> None:
        self._expired = True
        if self._conn.closed:
            return
        connection = socket.socket(fileno=self._conn.fileno())
        with contextlib.suppress(OSError):  # the server closed it before
            connection.shutdown(socket.SHUT_RDWR)
        connection.detach()  # the file descriptor belongs to the driver

    def __enter__(self) -> Self:
        return self

    def __exit__(self, _type: object, exc: BaseException | None, _traceback: object) -> None:
        self.stop()
        if not self._expired:
            return
        self._conn.pgconn.finish()  # a pool replaces it
        if isinstance(exc, psycopg.OperationalError):
            msg = f"no answer from PostgreSQL within {self._limit_s:.3g} s"
            raise psycopg.OperationalError(msg) from exc
