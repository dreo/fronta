"""One external program: its start, its output, its limits and its end.

It works in the same way with a sandbox and without one. `run()` does not return before every
process of the program is verified dead, however the program ends: by itself, after a limit, after a
stop, or because the function that gets its output failed.
"""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import logging
import math
import os
import signal
import socket
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

from fronta import gvisor
from fronta.cleanup import in_own_thread, started
from fronta.errors import SandboxError
from fronta.model import ProgramResult, Sandbox
from fronta.processes import PROGRAM_ENV, WORKER_ENV, Family, ProcessGroup
from fronta.proxy import MAX_CONNECTIONS, PORT, Proxy

if TYPE_CHECKING:
    from fronta.model import StoppedBy

log = logging.getLogger("fronta.program")

type OnOutput = Callable[[str], Awaitable[None]]

_TICK_S = 0.05
_CORES = os.cpu_count() or 1
_CHUNK = 64 * 1024
_PROBE_TIMEOUT_S = 30.0
_PROBE_OUTPUT = b"FRONTA_SANDBOX_OK\n"
_NO_PROCESS = ("failed to get clone", "OS thread", "resource temporarily unavailable")
_ASK_S = 1.0
"""For one try to send SIGTERM through gVisor. Then the limits count again."""
_METER_TIMEOUT_S = 10.0
"""A sandbox must be measurable after this time, else its limits would not hold."""

# The first process of a program. Not `preexec_fn`: that is not safe in a process with threads.
#
# "supervise" (no sandbox): it stays, and every process that loses its parent becomes its child. So
# it can end all of them, whatever they did: when the program ends, when the worker asks (SIGUSR1),
# and when the worker dies (the kernel sends the same signal).
# "bind" (gVisor ends its own processes): it becomes `runsc`, which the kernel ends with the worker.
# "plain" (not Linux): it becomes the program.
_LAUNCHER = """
import os, signal, sys
mode, worker, argv = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
if mode != "plain":
    import ctypes
    prctl = ctypes.CDLL(None).prctl

def bind(parent, with_signal):
    prctl(1, with_signal)  # PR_SET_PDEATHSIG
    if os.getppid() != parent:
        os._exit(1)

def become(parent):
    if parent is not None:
        bind(parent, signal.SIGKILL)
        try:  # if the kernel needs memory, it takes the program and not the worker
            with open("/proc/self/oom_score_adj", "w") as file:
                file.write("900")
        except OSError:
            pass
    for ignored in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(ignored, signal.SIG_DFL)
    signal.pthread_sigmask(signal.SIG_SETMASK, ())
    try:
        os.execvp(argv[0], argv)
    except OSError as exc:
        print(f"cannot start {argv[0]!r}: {exc.strerror}", file=sys.stderr, flush=True)
        os._exit(126 if isinstance(exc, PermissionError) else 127)

if mode != "supervise":
    become(worker if mode == "bind" else None)

def kill_children():
    for name in os.listdir("/proc"):
        if name.isdigit():
            try:
                with open(f"/proc/{name}/stat", "rb") as file:
                    parent = int(file.read().rsplit(b")", 1)[1].split()[1])
                if parent == own_id:
                    os.kill(int(name), signal.SIGKILL)
            except OSError:
                pass

signal.pthread_sigmask(signal.SIG_SETMASK, signal.valid_signals())
prctl(36, 1)  # PR_SET_CHILD_SUBREAPER
bind(worker, signal.SIGUSR1)
own_id = os.getpid()
program = os.fork()
if program == 0:
    become(own_id)
os.closerange(0, 3)
code, ending = None, False
while True:
    ending = ending or signal.sigwait((signal.SIGCHLD, signal.SIGUSR1)) == signal.SIGUSR1
    if ending:  # a death can bring new children, so look again
        kill_children()
    try:
        pid, status = os.waitpid(-1, 0 if ending else os.WNOHANG)
        while pid:
            if pid == program:
                code, ending = os.waitstatus_to_exitcode(status), True
            pid, status = os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        os._exit(code if code >= 0 else 128 - code)
"""


@dataclass(frozen=True, slots=True)
class Host:
    """What a program needs from its worker."""

    worker_id: str
    runsc_path: str = "runsc"
    kill_timeout_s: float = 5.0


@dataclass(slots=True)
class Program:
    argv: Sequence[str | os.PathLike[str]]
    sandbox: Sandbox | None
    host: Host
    stdin: bytes = b""
    folder: str | os.PathLike[str] | None = None
    env: Mapping[str, str] = field(default_factory=dict)
    own_env: Mapping[str, str] = field(default_factory=dict)
    on_stdout: OnOutput | None = None
    on_stderr: OnOutput | None = None
    timeout_s: float | None = None
    max_output: int = 1 << 20
    must_end: Callable[[], float] = lambda: math.inf
    """The time (monotonic) when the program must not run any more, asked again and again."""
    id: str = field(default_factory=lambda: uuid4().hex)
    measured: bool = False
    dead: bool = False
    """All its processes have ended. A function that gets the output can still be at work."""
    _stopped_by: StoppedBy | None = None
    _kill_at: float = math.inf
    _asked: bool = False
    _meter: gvisor.Meter | None = None
    _cpu_look_at: float = 0.0
    _heard_at: float = 0.0
    """The last output."""
    _busy: int = 0
    """Functions of the application that have output now."""
    _cut: bool = False
    """The rest of the output was not read."""

    def __post_init__(self) -> None:
        if isinstance(self.argv, str | bytes) or not self.argv:
            msg = f"a program is a list of its name and arguments, got {self.argv!r}"
            raise ValueError(msg)
        self.argv = argv = [os.fspath(word) for word in self.argv]
        if self.sandbox is not None and not isinstance(self.sandbox, Sandbox):
            msg = f"sandbox must be a `fronta.Sandbox` or None, got {self.sandbox!r}"
            raise TypeError(msg)
        for name, value in self.env.items():
            if not name or "=" in name or name.startswith("FRONTA_"):
                msg = f"the environment of a program cannot have the name {name!r}"
                raise ValueError(msg)
            if "\0" in name + value:
                msg = f"the variable {name!r} has a NUL character"
                raise ValueError(msg)
        if any("\0" in word for word in argv):
            msg = "an argument of the program has a NUL character"
            raise ValueError(msg)
        if self.timeout_s is not None and not 0 < self.timeout_s < math.inf:
            msg = f"timeout_s must be a positive number of seconds, got {self.timeout_s!r}"
            raise ValueError(msg)
        if self.max_output < 1:
            msg = f"max_output must be at least 1 byte, got {self.max_output!r}"
            raise ValueError(msg)
        if self.folder is not None:
            self.folder = Path(self.folder).resolve()
            if not self.folder.is_dir():
                msg = f"the folder {str(self.folder)!r} does not exist"
                raise NotADirectoryError(msg)

    def stop(self, kill_at: float) -> None:
        """Ask all processes to end (SIGTERM), and kill them at this time (monotonic)."""
        self._kill_at = min(self._kill_at, kill_at)

    async def run(self) -> ProgramResult:
        if self.sandbox is None:
            return await self._run(
                None, None, {**os.environ, **self.env, **self.own_env, **self._marks}
            )
        runsc = gvisor.find(self.host.runsc_path)
        with tempfile.TemporaryDirectory(prefix="fronta-", ignore_cleanup_errors=True) as directory:
            bundle = gvisor.Bundle(Path(directory).resolve(), self.id, runsc, self.sandbox)
            try:
                bundle.write(self.argv, self._sandbox_env(self.sandbox), self.folder)
                proxy = _listen(bundle, self.sandbox)
            except OSError as exc:
                msg = f"cannot prepare the sandbox: {exc}"
                raise SandboxError(msg) from exc
            try:
                env = {**self.own_env, **self._marks, "PATH": gvisor.PATH}
                return await self._run(bundle, proxy, env)
            finally:
                if proxy is not None:
                    proxy.close()

    @property
    def _marks(self) -> dict[str, str]:
        return {PROGRAM_ENV: self.id, WORKER_ENV: self.host.worker_id}

    def _sandbox_env(self, sandbox: Sandbox) -> dict[str, str]:
        base = {"PATH": gvisor.PATH, "HOME": gvisor.WORK, "LANG": "C.UTF-8"}
        return {**base, **_proxy_env(sandbox), **self.env, **self.own_env}

    async def _run(
        self, bundle: gvisor.Bundle | None, proxy: Proxy | None, env: dict[str, str]
    ) -> ProgramResult:
        linux = sys.platform == "linux"
        mode = "bind" if bundle is not None else "supervise" if linux else "plain"
        command = list(self.argv) if bundle is None else bundle.run_command
        launcher = [sys.executable, "-I", "-S", "-c", _LAUNCHER, mode, str(os.getpid())]
        process, cancelled = await started(
            asyncio.create_subprocess_exec(
                *launcher,
                *command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                cwd=self.folder if bundle is None else None,
                start_new_session=True,
            )
        )
        family: Family | ProcessGroup = ProcessGroup(process.pid)
        if linux:
            family = Family(process.pid, self.id, supervised=mode == "supervise")
        assert process.stdin is not None  # noqa: S101  # these three are for mypy
        assert process.stdout is not None  # noqa: S101
        assert process.stderr is not None  # noqa: S101
        out, err = _Kept(self.max_output), _Kept(self.max_output)
        copies = [
            asyncio.create_task(self._feed(process.stdin)),
            asyncio.create_task(self._read(process.stdout, out, self.on_stdout)),
            asyncio.create_task(self._read(process.stderr, err, self.on_stderr)),
        ]
        output = asyncio.gather(*copies)
        try:
            if cancelled:
                raise asyncio.CancelledError
            await self._watch(process, family, output, bundle)
            await self._end(family)
            await self._rest(output)
        finally:
            if not self.dead:
                await self._end(family)
            for copy in copies:
                copy.cancel()
            await asyncio.gather(output, *copies, return_exceptions=True)
            process._transport.close()  # type: ignore[attr-defined]  # another process can have a pipe
        code = process.returncode if process.returncode is not None else -signal.SIGKILL
        return self._result(128 - code if code < 0 else code, out, err, bundle, proxy)

    async def _end(self, family: Family | ProcessGroup) -> None:
        while not await family.end(self.host.kill_timeout_s):
            log.error("program %s is not verified dead yet; waiting for it", self.id)
        self.dead = True

    async def _watch(
        self,
        process: asyncio.subprocess.Process,
        family: Family | ProcessGroup,
        output: asyncio.Future[list[None]],
        bundle: gvisor.Bundle | None,
    ) -> None:
        """Return when the first process has ended, or when it must be killed."""
        began = time.monotonic()
        ends = math.inf if self.timeout_s is None else began + self.timeout_s
        while process.returncode is None:
            if await family.first_exit(min(_TICK_S, max(0.0, self.must_end() - time.monotonic()))):
                await asyncio.sleep(0.001)  # asyncio also hears of it in a moment
                continue
            if output.done():  # a function of the application failed
                output.result()
            now = time.monotonic()
            if now >= ends:
                self._stopped_by, ends = "time", math.inf
                self.stop(now + self.host.kill_timeout_s)
            if bundle is not None and isinstance(family, Family):
                over = await self._over_limit(bundle, family, now - began)
                if over is not None:
                    self._stopped_by = self._stopped_by or over
                    return
            if now >= min(self._kill_at, self.must_end()):
                return
            if self._kill_at < math.inf and not self._asked:
                self._asked = await self._terminate(family, bundle)

    async def _over_limit(
        self, bundle: gvisor.Bundle, family: Family, age_s: float
    ) -> Literal["memory", "cpu"] | None:
        box = bundle.sandbox
        try:
            if self._meter is None and (sentry := bundle.sentry()) is not None:
                family.adopt(sentry)  # its environment does not have our mark
                if box.max_processes is not None:
                    gvisor.limit_processes(sentry, box.max_processes)
                self._meter = gvisor.Meter(sentry)
            if self._meter is not None:
                used = self._meter.used_bytes()
                self.measured = self.measured or self._meter.works
                if box.memory is not None and used > box.memory:
                    return "memory"
        except (OSError, ValueError):  # it is ending
            pass
        if not self.measured and age_s > _METER_TIMEOUT_S:
            msg = "the worker cannot measure the sandbox, so its limits do not hold"
            raise SandboxError(msg)
        limit = math.inf if box.cpu_seconds is None else box.cpu_seconds
        if age_s >= max(limit / _CORES, self._cpu_look_at):
            left = limit - await in_own_thread(family.cpu_seconds)
            if left <= 0:
                return "cpu"
            self._cpu_look_at = age_s + left / _CORES  # the limit cannot come earlier
        return None

    async def _terminate(self, family: Family | ProcessGroup, bundle: gvisor.Bundle | None) -> bool:
        """False: gVisor has not started the program yet, or it does not answer."""
        if bundle is None:
            await in_own_thread(family.signal, signal.SIGTERM)
            return True
        asking, cancelled = await started(
            asyncio.create_subprocess_exec(
                *bundle.terminate_command,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env={**self._marks, "PATH": gvisor.PATH},
            )
        )
        try:
            if cancelled:
                raise asyncio.CancelledError
            ends = min(self._kill_at, self.must_end(), time.monotonic() + _ASK_S)
            async with asyncio.timeout(ends - time.monotonic()):
                return await asking.wait() == 0
        except TimeoutError:
            return False
        finally:
            if asking.returncode is None:
                asking.kill()

    async def _feed(self, pipe: asyncio.StreamWriter) -> None:
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):  # it does not read it
            pipe.write(self.stdin)
            await pipe.drain()
        pipe.close()

    async def _read(
        self, pipe: asyncio.StreamReader, kept: _Kept, on_output: OnOutput | None
    ) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        while True:
            data = await pipe.read(_CHUNK)
            kept.add(data)
            if on_output is not None and (text := decoder.decode(data, final=not data)):
                self._busy += 1
                try:
                    await on_output(text)
                finally:
                    self._busy -= 1
            self._heard_at = time.monotonic()
            if not data:
                return
            if len(data) == _CHUNK:  # a flood must not keep the event loop busy
                await asyncio.sleep(0.001)

    async def _rest(self, output: asyncio.Future[list[None]]) -> None:
        """What the program wrote before its end.

        A process that is not one of the program can have its pipe, and would keep this waiting.
        """
        self._heard_at = max(self._heard_at, time.monotonic())
        while not output.done():
            now = time.monotonic()
            self._cut = now >= self._kill_at
            silent = not self._busy and now >= self._heard_at + self.host.kill_timeout_s
            if self._cut or silent:
                return
            await asyncio.wait({output}, timeout=_TICK_S)
        output.result()

    def _result(  # one argument for each source
        self,
        exit_code: int,
        out: _Kept,
        err: _Kept,
        bundle: gvisor.Bundle | None,
        proxy: Proxy | None,
    ) -> ProgramResult:
        if bundle is not None and self._stopped_by is None and self._kill_at == math.inf:
            message, not_started = bundle.error()
            if not_started:
                exit_code = 126 if "permission denied" in message else 127
            elif any(words in message for words in _NO_PROCESS):
                self._stopped_by = "processes"
            elif message:
                msg = f"gVisor failed: {message}"
                raise SandboxError(msg)
        return ProgramResult(
            exit_code=exit_code,
            stdout=out.data,
            stderr=err.data,
            truncated=out.truncated or err.truncated or self._cut,
            stopped_by=self._stopped_by,
            problems=() if proxy is None else tuple(proxy.problems),
        )


class _Kept:
    """The end of an output: errors and results come last."""

    def __init__(self, limit: int) -> None:
        self._limit, self._data, self.truncated = limit, bytearray(), False

    def add(self, data: bytes) -> None:
        self._data += data
        self.truncated = self.truncated or len(self._data) > self._limit
        if len(self._data) > 2 * self._limit:
            del self._data[: -self._limit]

    @property
    def data(self) -> bytes:
        return bytes(self._data[-self._limit :])


def _listen(bundle: gvisor.Bundle, sandbox: Sandbox) -> Proxy | None:
    if not isinstance(sandbox.network, tuple):
        return None
    listener = socket.socket(socket.AF_UNIX)
    try:
        # A path can be longer than an address: this name of the directory is always short.
        directory = os.open(bundle.sockets, os.O_PATH)
        try:
            listener.bind(f"/proc/self/fd/{directory}/proxy")
        finally:
            os.close(directory)
        listener.listen(MAX_CONNECTIONS)
        listener.setblocking(False)
    except BaseException:
        listener.close()
        raise
    return Proxy(listener, sandbox.network)


def _proxy_env(sandbox: Sandbox) -> dict[str, str]:
    """Programs disagree about upper and lower case. The loopback of the sandbox is its own."""
    if not isinstance(sandbox.network, tuple):
        return {}
    listed = " ".join(sandbox.network)
    own = [host for host in ("localhost", "127.0.0.1", "::1") if host not in listed]
    url = f"http://127.0.0.1:{PORT}"
    env = {"HTTP_PROXY": url, "HTTPS_PROXY": url, "NO_PROXY": ",".join(own)}
    return {**env, **{name.lower(): value for name, value in env.items()}}


async def check_sandbox(sandbox: Sandbox, host: Host) -> None:
    """Fail closed: the sandbox must start, and the worker must be able to measure it."""
    argv = ("/bin/sh", "-c", "echo FRONTA_SANDBOX_OK; sleep 0.2")
    program = Program(argv, sandbox, host, timeout_s=_PROBE_TIMEOUT_S, max_output=4096)
    result = await program.run()
    if result.exit_code != 0 or result.stdout != _PROBE_OUTPUT or not program.measured:
        msg = f"the sandbox does not work here: {result}, measured={program.measured}"
        raise SandboxError(msg)
