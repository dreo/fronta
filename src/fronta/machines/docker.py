"""Machines in Docker: on your own computer, or on a server that has nothing else."""

from __future__ import annotations

import asyncio
import contextlib
import secrets
from typing import TYPE_CHECKING

from fronta.errors import MachineError
from fronta.machines import Command, Machines

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

# Each command has a file here with its process id. Its time is the latest end of the command.
# Without this directory no command can start, so none starts in a container that is about to end.
_WATCH = """
mkdir -p /tmp/.fronta && touch /tmp/.fronta/start
while sleep 2; do
    find /tmp/.fronta -type f ! -newermt "-$1 seconds" -delete
    rmdir /tmp/.fronta 2>/dev/null && exit 0
done
"""
_COMMAND = """
file=/tmp/.fronta/$1
echo $$ > "$file" && touch -d "+$2 seconds" "$file" || exit 1
echo "$1"  # this line says that the command has started
exec timeout -k 5 "$2" sh -c "$3" 2>&1
"""
_NO_DOCKER = "machines in Docker need the program `docker`"
_START_TRIES = 60
_DELAY_S = 60
"""Docker can take this much longer than the time limit of a command."""
_CALL_S = 300
"""For a call of `docker` that runs no command of yours. The first one can download the image."""


class DockerMachines(Machines):
    """One container and one volume for each key. Needs the program `docker`.

    `name` keeps the machines of several applications apart. A container ends `idle_s` after the
    time limit of its last command; the volume stays. `options` go to `docker run`, for example
    `--runtime=runsc`.
    """

    def __init__(  # noqa: PLR0913  # one keyword per setting of a container
        self,
        image: str,
        *,
        name: str = "fronta",
        network: bool = False,
        memory: str = "1g",
        cpus: float = 1,
        max_pids: int = 512,
        idle_s: int = 600,
        options: Sequence[str] = (),
    ) -> None:
        self.name = name
        self._start = (
            *("--init", "--read-only", "--tmpfs=/tmp:size=256m,mode=1777", "--workdir=/work"),
            *("--user=1000:1000", "--cap-drop=ALL", "--security-opt=no-new-privileges"),
            *(f"--memory={memory}", f"--memory-swap={memory}", f"--cpus={cpus}"),
            *(f"--pids-limit={max_pids}", f"--network={'bridge' if network else 'none'}"),
            *("--env=HOME=/work", *options),
            *(image, "sh", "-c", _WATCH, "sh", str(idle_s)),
        )

    async def _delete(self, key: str) -> None:
        name = f"{self.name}.{key}"  # a key has no dot
        await _docker("rm", "--force", name)
        code, error = await _docker("volume", "rm", "--force", name)
        if code != 0:
            raise MachineError(error)

    async def _run(
        self, key: str, command: Command, write: Callable[[bytes], Awaitable[None]]
    ) -> tuple[int, bool]:
        name = f"{self.name}.{key}"  # a key has no dot
        error = ""
        for _ in range(_START_TRIES):
            token = secrets.token_hex(8)
            process = await _spawn(name, token, command)
            try:
                async with asyncio.timeout(command.timeout_s + _DELAY_S) as limit:
                    if await process.stdout.readline() == f"{token}\n".encode():  # type: ignore[union-attr]
                        return await _communicate(process, command, write)
                    await process.wait()
            except BaseException as exc:  # also a cancel: re-raised after the end of the command
                await asyncio.shield(_stop(process, name, token))
                if limit.expired():
                    msg = f"machine {key!r}: Docker gives no answer, the command can have run"
                    raise MachineError(msg) from exc
                raise
            # It has not started: there is no container, or it is about to end.
            code, error = await _docker(
                *("run", "--detach", "--rm", f"--name={name}", f"--volume={name}:/work"),
                *self._start,
            )
            if code != 0:
                if "already in use" not in error:
                    raise MachineError(error)
                await _docker("start", name)  # it does not run if its `docker run` was interrupted
                await asyncio.sleep(0.25)
        msg = f"machine {key!r} starts no command, look at its image; Docker says: {error!r}"
        raise MachineError(msg)


async def _spawn(name: str, token: str, command: Command) -> asyncio.subprocess.Process:
    argv = ("docker", "exec", "--interactive", name, "sh", "-c", _COMMAND, "sh")
    pipe = asyncio.subprocess.PIPE
    try:
        return await asyncio.create_subprocess_exec(
            *(*argv, token, str(command.timeout_s), command.text),
            stdin=pipe,
            stdout=pipe,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except FileNotFoundError as exc:
        raise MachineError(_NO_DOCKER) from exc


async def _communicate(
    process: asyncio.subprocess.Process,
    command: Command,
    write: Callable[[bytes], Awaitable[None]],
) -> tuple[int, bool]:
    async def feed() -> None:
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):  # it does not read all
            process.stdin.write(command.stdin)  # type: ignore[union-attr]
            await process.stdin.drain()  # type: ignore[union-attr]
        process.stdin.close()  # type: ignore[union-attr]

    feeding, left = asyncio.create_task(feed()), command.max_output
    try:
        while data := await process.stdout.read(1 << 16):  # type: ignore[union-attr]
            if left > 0:
                await write(data[:left])
            left -= len(data)
        return await process.wait(), left < 0
    finally:
        feeding.cancel()


async def _stop(process: asyncio.subprocess.Process, name: str, token: str) -> None:
    """End the command itself: it does not hear of the end of `docker exec`."""
    with contextlib.suppress(ProcessLookupError):
        process.kill()
    with contextlib.suppress(MachineError):  # then its time limit ends it
        await _docker("exec", name, "sh", "-c", 'kill "$(cat /tmp/.fronta/$1)"', "sh", token)
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(5):
            await process.communicate()  # `wait` alone never ends if nobody reads the output


async def _docker(*argv: str) -> tuple[int, str]:
    """The exit code and what the program says on stderr."""
    try:
        process = await asyncio.create_subprocess_exec(
            "docker",
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise MachineError(_NO_DOCKER) from exc
    try:
        async with asyncio.timeout(_CALL_S):
            _, error = await process.communicate()
    except TimeoutError as exc:
        msg = f"`docker {argv[0]}` did not end within {_CALL_S} s"
        raise MachineError(msg) from exc
    finally:
        if process.returncode is None:
            process.kill()
    return process.returncode or 0, error.decode(errors="replace").strip()
