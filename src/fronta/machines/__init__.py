"""A small Linux computer for each key, for example for each chat of an agent. `/work` stays.

A process task runs one program from a clean start. A machine is for many commands that build on
each other. It starts with the first command, stops when nobody uses it, and its folder `/work` is
there again at the next command. The queue does not know the machines: a handler and any other code
can call them.
"""

from __future__ import annotations

import codecs
import re
import shlex
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, NamedTuple, Self

from fronta.errors import InvalidInput, MachineError

if TYPE_CHECKING:
    from types import TracebackType

MAX_FILE = 32 << 20
"""Bytes that `read` and `write` move in one call, and that `stdin` can have."""

_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}")

# With a temporary file of its own in the same directory, which goes at each end.
_WRITE = """
part=; trap 'rm -f -- "$part"' EXIT; trap 'exit 1' TERM
folder=$(dirname -- {file}) && mkdir -p -- "$folder" && part=$(mktemp -- "$folder/.part.XXXXXX") &&
cat > "$part" && [ "$(wc -c < "$part")" -eq {size} ] && chmod 644 -- "$part" &&
mv -T -- "$part" {file}
"""

type OnOutput = Callable[[str], Awaitable[None]]


class CommandResult(NamedTuple):
    exit_code: int
    """124: it was stopped after `timeout_s`. 137: it was killed, for example for its memory."""
    output: str
    """Of stdout and stderr, in their order."""
    truncated: bool
    """There was more output than `max_output`. The rest is thrown away."""


class Command(NamedTuple):
    """What a provider gets: the checked options of `run`."""

    text: str
    stdin: bytes = b""
    timeout_s: int = 120
    max_output: int = MAX_FILE


class Machines(ABC):
    """All machines of one provider. Open it with `async with`."""

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(  # noqa: B027  # not each provider has something to close
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close connections. The machines go on."""

    async def run(  # noqa: PLR0913  # one keyword per option of a command
        self,
        key: str,
        command: str,
        *,
        stdin: bytes = b"",
        timeout_s: int = 120,
        max_output: int = 1 << 20,
        on_output: OnOutput | None = None,
    ) -> CommandResult:
        """Run a shell command in `/work` of the machine `key`. It starts the machine if necessary.

        `on_output` gets the output while the command runs. If this call is cancelled, the command
        is stopped. Raises `MachineError` if there is no result; the command can have run.
        """
        if timeout_s < 1 or max_output < 1:
            msg = "timeout_s and max_output must be at least 1"
            raise InvalidInput(msg)
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        parts: list[str] = []

        async def write(data: bytes, *, final: bool = False) -> None:
            if text := decoder.decode(data, final):
                parts.append(text)
                if on_output is not None:
                    await on_output(text)

        options = Command(command, _bounded(stdin), timeout_s, max_output)
        exit_code, truncated = await self._run(_checked(key), options, write)
        await write(b"", final=True)
        return CommandResult(exit_code, "".join(parts), truncated)

    async def read(self, key: str, path: str) -> bytes:
        """The content of a file. A relative path starts at `/work`."""
        content = bytearray()

        async def write(data: bytes) -> None:
            content.extend(data)

        command = Command(f"cat -- {shlex.quote(path)}")
        code, truncated = await self._run(_checked(key), command, write)
        if truncated:
            msg = f"{path!r} has more than {MAX_FILE} bytes"
            raise MachineError(msg)
        if code != 0:
            raise MachineError(content.decode(errors="replace").strip() or f"exit code {code}")
        return bytes(content)

    async def write(self, key: str, path: str, data: bytes) -> None:
        """Create or replace a file and its directories: completely, or not at all."""
        command = _WRITE.format(file=shlex.quote(path), size=len(data))
        result = await self.run(key, command, stdin=data)
        if result.exit_code != 0:
            raise MachineError(f"{path!r} is not written: {result.output.strip()}")

    async def delete(self, key: str) -> None:
        """Stop the machine and delete its files. You can repeat it.

        Make sure that nobody uses the key any more: the next command creates an empty machine.
        """
        await self._delete(_checked(key))

    @abstractmethod
    async def _delete(self, key: str) -> None: ...

    @abstractmethod
    async def _run(
        self, key: str, command: Command, write: Callable[[bytes], Awaitable[None]]
    ) -> tuple[int, bool]:
        """Pass at most `max_output` bytes to `write`; return the exit code and `truncated`."""


def _checked(key: str) -> str:
    if not _KEY.fullmatch(key):
        msg = f"the key of a machine has 1 to 100 letters, digits, '-' and '_', got {key!r}"
        raise InvalidInput(msg)
    return key


def _bounded(stdin: bytes) -> bytes:
    if len(stdin) > MAX_FILE:
        msg = f"stdin has {len(stdin)} bytes, the most is {MAX_FILE}"
        raise InvalidInput(msg)
    return stdin
