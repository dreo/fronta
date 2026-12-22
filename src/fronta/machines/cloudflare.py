"""Machines at Cloudflare: small virtual machines behind your own Worker (folder `cloudflare`)."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
from typing import TYPE_CHECKING, Any, Self

import httpx

from fronta.errors import MachineError
from fronta.machines import Command, Machines

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from types import TracebackType

_SILENCE_S = 60
"""The Worker sends a sign of life each second."""
_DELAY_S = 1500
"""Before the command, a copy of the files to the bucket and one back can each need 700 s."""


class CloudflareMachines(Machines):
    """The machines of one Worker. `url` is its address and `token` its secret `TOKEN`."""

    def __init__(self, url: str, token: str) -> None:
        self._url = url.rstrip("/")
        self._headers = {"authorization": f"Bearer {token}"}
        self._http: httpx.AsyncClient | None = None

    async def __aenter__(self) -> Self:
        self._http = httpx.AsyncClient(
            headers=self._headers,
            timeout=httpx.Timeout(_SILENCE_S, connect=10),
            limits=httpx.Limits(max_connections=None),  # one for each command that runs
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def _delete(self, key: str) -> None:
        try:
            response = await self._client().delete(self._address(key))
        except httpx.HTTPError as exc:
            msg = f"machine {key!r}: {exc!r}"
            raise MachineError(msg) from exc
        if response.status_code != httpx.codes.OK:
            raise MachineError(_refusal(response.status_code, response.text))

    async def _run(
        self, key: str, command: Command, write: Callable[[bytes], Awaitable[None]]
    ) -> tuple[int, bool]:
        head = {
            "command": command.text,
            "timeout_s": command.timeout_s,
            "max_output": command.max_output,
        }
        content = json.dumps(head).encode() + b"\n" + command.stdin
        try:
            async with (
                asyncio.timeout(command.timeout_s + _DELAY_S) as limit,
                contextlib.aclosing(self._events(key, content)) as events,
            ):
                async for event in events:
                    if "output" in event:
                        await write(base64.b64decode(event["output"]))
                    elif "error" in event:
                        raise MachineError(event["error"])
                    elif "exit_code" in event:
                        return event["exit_code"], event["truncated"]
        except TimeoutError as exc:
            if not limit.expired():
                raise  # from `on_output`
            msg = f"machine {key!r} does not end, the command can have run"
            raise MachineError(msg) from exc
        msg = f"machine {key!r}: the connection ended before the command"
        raise MachineError(msg)

    async def _events(self, key: str, content: bytes) -> AsyncGenerator[dict[str, Any]]:
        try:
            async with self._client().stream("POST", self._address(key), content=content) as answer:
                if answer.status_code != httpx.codes.OK:
                    text = (await answer.aread()).decode(errors="replace")
                    raise MachineError(_refusal(answer.status_code, text))
                async for line in answer.aiter_lines():
                    yield json.loads(line)
        except (httpx.HTTPError, json.JSONDecodeError) as exc:
            msg = f"machine {key!r}, the command can have run: {exc!r}"
            raise MachineError(msg) from exc

    def _address(self, key: str) -> str:
        return f"{self._url}/v1/machines/{key}"

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            msg = "open the machines first: `async with CloudflareMachines(...) as machines:`"
            raise RuntimeError(msg)
        return self._http


def _refusal(status: int, text: str) -> str:
    return f"the Worker answered {status}: {text[:500]}"
