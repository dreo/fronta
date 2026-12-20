"""Formats in the schema of a task type are checked, and the packages for it import fast."""

from __future__ import annotations

import datetime  # noqa: TC003  # evaluated by pydantic
import re  # noqa: TC003  # evaluated by pydantic
import subprocess
import sys
from ipaddress import IPv4Address, IPv6Address  # noqa: TC003  # evaluated by pydantic
from uuid import UUID  # noqa: TC003  # evaluated by pydantic

import pytest
from jsonschema import Draft202012Validator
from pydantic import AnyUrl, BaseModel

from fronta import InvalidInput, task
from fronta.server.service import Service


class Formats(BaseModel):
    """The types of Pydantic whose format `jsonschema` checks; `EmailStr` needs one more package."""

    date: datetime.date | None = None
    date_time: datetime.datetime | None = None
    time: datetime.time | None = None
    duration: datetime.timedelta | None = None
    ipv4: IPv4Address | None = None
    ipv6: IPv6Address | None = None
    regex: re.Pattern[str] | None = None
    uri: AnyUrl | None = None
    uuid: UUID | None = None


GOOD = {
    "date": "2030-01-02",
    "date_time": "2030-01-02T03:04:05Z",
    "time": "03:04:05Z",
    "duration": "PT5M",
    "ipv4": "127.0.0.1",
    "ipv6": "::1",
    "regex": "a+",
    "uri": "https://example.com/a?b=c",
    "uuid": "0193a0c0-0000-7000-8000-000000000000",
}


async def test_every_format_of_pydantic_is_checked(client, conn):
    @task("formats", input=Formats)
    async def formats(ctx, inp):
        del ctx, inp

    await client.store.publish_types(conn, [formats.spec])
    service = Service(client)
    assert set(GOOD) == set(Formats.model_fields)
    await service.enqueue("formats", GOOD)
    for name in GOOD:
        with pytest.raises(InvalidInput, match=name):
            await service.enqueue("formats", {name: "("})


def test_no_format_is_left_out_without_a_word():
    # `jsonschema` leaves a format out if its package is missing. Only `iri` and `iri-reference`
    # are missing here: their package needs 2 s for its import.
    assert set(Draft202012Validator.FORMAT_CHECKER.checkers) >= {
        "date", "date-time", "duration", "email", "hostname", "idn-email", "idn-hostname", "ipv4",
        "ipv6", "json-pointer", "regex", "relative-json-pointer", "time", "uri", "uri-reference",
        "uri-template", "uuid",
    }  # fmt: skip


def test_the_import_loads_nothing_that_is_slow_or_belongs_to_an_extra():
    slow = {"rfc3987_syntax", "fastapi", "mcp", "uvicorn"}
    program = f"import sys, fronta; print(sorted({slow!r} & set(sys.modules)))"
    done = subprocess.run(  # noqa: S603  # our own command
        [sys.executable, "-c", program], capture_output=True, text=True, timeout=60, check=True
    )
    assert done.stdout == "[]\n"
