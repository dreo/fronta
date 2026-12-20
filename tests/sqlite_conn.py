"""The `conn` of a test on SQLite: it takes the SQL that the tests write for PostgreSQL."""

from __future__ import annotations

import contextlib
import json
import random
import re
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from fronta import Client

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

_DIALECT = {
    r"\bfronta\.": "fronta_",
    r" ?= ?ANY\((%s|%\(\w+\)s)\)": r" IN (SELECT value FROM json_each(\1))",
    r"interval '(\d+) s\w*'": r"\1",
    r"interval '(\d+) minutes'": r"\1 * 60",
    r"interval '(\d+) hour'": r"\1 * 3600",
    r"interval '(\d+) day'": r"\1 * 86400",
    r"extract\(epoch FROM": "(",
    r"make_interval\(secs => ": "(",
    r"\((random\(\) \* %\(\w+\)s)\)::int": r"CAST(\1 AS INTEGER)",
    r"::\w+": "",
    r"generate_series\(1, ([^)]+(?:\)s)?)\)": (
        "(WITH RECURSIVE n(g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM n WHERE g < \\1)"
        " SELECT g FROM n)"
    ),
    r"\bclock_timestamp\(": "now(",
    r"%\((\w+)\)s": r":\1",
    r"%s": "?",
    r"%%": "%",
}


def _value(value: Any) -> Any:
    if isinstance(value, list):
        return json.dumps([_value(v) for v in value])
    if isinstance(value, datetime):
        return value.timestamp()
    if isinstance(value, timedelta):
        return value.total_seconds()
    return str(value) if isinstance(value, UUID) else value


class SqliteConn:
    def __init__(self, client: Client, tx: Any) -> None:
        self._client, self._tx = client, tx

    async def write(self, run: Any) -> Any:
        return await self._tx.write(run)

    async def read(self, run: Any) -> Any:
        return await self._tx.read(run)

    async def rows(self, sql: str, params: Any) -> Any:
        return await self._tx.rows(sql, params)

    async def execute(self, sql: str, params: Any = ()) -> Any:
        for pattern, text in _DIALECT.items():
            sql = re.sub(pattern, text, sql)
        if isinstance(params, dict):
            return await self._tx.execute(sql, {k: _value(v) for k, v in params.items()})
        return await self._tx.execute(sql, [_value(v) for v in params])

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        """The statements of the block are one transaction."""
        outside = self._tx
        async with self._client.store.long() as inside:
            await _add_functions(inside)
            self._tx = inside
            try:
                yield
            finally:
                self._tx = outside


async def _add_functions(tx: Any) -> None:
    def add(db: Any) -> None:
        db.create_function("now", 0, time.time)
        db.create_function("random", 0, random.random)
        db.create_function("gen_random_uuid", 0, lambda: str(uuid4()))

    await tx.write(add)


@contextlib.asynccontextmanager
async def connect(dsn: str) -> AsyncIterator[SqliteConn]:
    async with Client(dsn) as client, client.store.short() as tx:
        await _add_functions(tx)
        yield SqliteConn(client, tx)
