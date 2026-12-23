"""The processes of programs on this host: how to know them, to signal them and to end them.

Identity is never a bare pid: every signal goes through a pidfd, so a recycled pid can never receive
one of Fronta. Each process of a program carries `FRONTA_PROGRAM_ID` and `FRONTA_WORKER_ID` in its
initial environment. This is how the next worker finds what a dead one has left.
"""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import errno
import functools
import os
import select
import signal
import socket
import time
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

from fronta.cleanup import in_own_thread

PROGRAM_ENV = "FRONTA_PROGRAM_ID"
WORKER_ENV = "FRONTA_WORKER_ID"
_SYS_PIDFD_OPEN = 434
_SYS_PIDFD_SEND_SIGNAL = 424
_WORKER_ID_PARTS = 3  # host:pid:starttime
_EXITED = {"Z", "X"}


@functools.cache
def _libc() -> ctypes.CDLL:
    """Only when needed: portable SDK imports must not load Linux-only APIs.

    Some Linux CPython builds, including those of uv, omit the wrappers for pidfds despite a capable
    running kernel.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    return libc


def _syscall(number: int, *args: object) -> int:
    return int(_libc().syscall(number, *args))


def worker_id() -> str:
    """`host:pid:starttime-or-nonce` — unique even on hosts without Linux `/proc`."""
    pid = os.getpid()
    identity = f"{_starttime(pid) or 'nonce'}-{uuid4().hex}"
    return f"{socket.gethostname()}:{pid}:{identity}"


def _starttime(pid: int) -> str | None:
    try:
        return _status(pid)[19]
    except OSError:
        return None


def is_worker_alive(worker: str) -> bool | None:
    """True/False for a worker id of this host; None when it cannot be judged here."""
    parts = worker.rsplit(":", 2)
    if len(parts) != _WORKER_ID_PARTS or parts[0] != socket.gethostname():
        return None
    try:
        pid = int(parts[1])
    except ValueError:
        return None
    if pid <= 0 or parts[2].startswith("nonce-"):
        return None
    starttime = _starttime(pid)
    if starttime is not None:
        return starttime == parts[2].split("-", 1)[0]
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        pass
    return None


class Pidfd:
    """A process handle that a recycled pid can never alias."""

    def __init__(self, fd: int) -> None:
        self.fd = fd

    @classmethod
    def open(cls, pid: int) -> Pidfd | None:
        """None when the process is already gone (ESRCH)."""
        if hasattr(os, "pidfd_open"):
            try:
                return cls(os.pidfd_open(pid))
            except ProcessLookupError:
                return None
        fd = _syscall(_SYS_PIDFD_OPEN, ctypes.c_int(pid), ctypes.c_uint(0))
        if fd < 0:
            err = ctypes.get_errno()
            if err == errno.ESRCH:
                return None
            raise OSError(err, os.strerror(err))
        return cls(fd)

    def send_signal(self, sig: signal.Signals) -> bool:
        """False when the process already exited (or the pidfd is closed)."""
        if self.fd < 0:
            return False
        if hasattr(signal, "pidfd_send_signal"):
            try:
                signal.pidfd_send_signal(self.fd, sig)
            except ProcessLookupError:
                return False
            return True
        rc = _syscall(_SYS_PIDFD_SEND_SIGNAL, ctypes.c_int(self.fd), ctypes.c_int(sig), None, 0)
        if rc == 0:
            return True
        err = ctypes.get_errno()
        if err == errno.ESRCH:
            return False
        raise OSError(err, os.strerror(err))

    def has_exited(self) -> bool:
        if self.fd < 0:
            return True
        poll = select.poll()  # not `select()`: that one cannot take a descriptor above 1023
        poll.register(self.fd, select.POLLIN)
        return bool(poll.poll(0))

    async def wait_exit(self, timeout_s: float) -> bool:
        """True once the process has exited (pidfd readable); False on timeout."""
        if self.fd < 0:
            return True
        loop = asyncio.get_running_loop()
        exited = loop.create_future()

        def on_exit() -> None:
            if not exited.done():
                exited.set_result(True)

        # An own descriptor for each wait: the event loop has one reader for a descriptor, but two
        # can wait for the same death, and `close()` can come meanwhile.
        fd = os.dup(self.fd)
        loop.add_reader(fd, on_exit)
        try:
            await asyncio.wait_for(exited, timeout_s)
        except TimeoutError:
            return False
        finally:
            loop.remove_reader(fd)
            os.close(fd)
        return True

    def close(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1


class _Process(NamedTuple):
    parent: int
    environ: bytes
    """Empty if this worker may not read it."""


def _status(pid: int) -> list[str]:
    """The fields of `/proc/<pid>/stat` after the name: state, parent and so on."""
    text = Path(f"/proc/{pid}/stat").read_text(encoding="ascii", errors="replace")
    return text.rsplit(")", 1)[1].split()


def _processes() -> dict[int, _Process]:
    """All processes of this host that have not ended."""
    found = {}
    with contextlib.suppress(OSError):  # there is no /proc
        for name in os.listdir("/proc"):  # noqa: PTH208  # twice as fast, and it can be thousands
            if not name.isdigit():
                continue
            try:
                state, parent, *_ = _status(int(name))
            except OSError:
                continue
            environ = b""
            with contextlib.suppress(OSError):
                environ = Path(f"/proc/{name}/environ").read_bytes()
            if state not in _EXITED:
                found[int(name)] = _Process(int(parent), environ)
    return found


def _environ_has(pid: int, mark: bytes) -> bool:
    try:
        return mark in Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return False


class Family:
    """The processes of one program: the first one, their children, and all with its mark.

    A child whose parent has ended gets another one, so this remembers all that it has seen.
    `supervised`: the first one becomes the parent of such a child, and can end all of them.
    """

    def __init__(self, first: int, program_id: str, *, supervised: bool = False) -> None:
        self._mark = f"{PROGRAM_ENV}={program_id}".encode() + b"\0"
        self._first = first
        self._supervised = supervised
        self._members: dict[int, Pidfd] = {}
        self.adopt(first)

    def adopt(self, pid: int) -> None:
        if pid not in self._members and (handle := Pidfd.open(pid)) is not None:
            self._members[pid] = handle

    async def first_exit(self, timeout_s: float) -> bool:
        """Wait until the first process has ended, at most for this time."""
        handle = self._members.get(self._first)
        return handle is None or await handle.wait_exit(timeout_s)

    def look(self) -> None:
        """Forget the processes that have ended, and find new ones."""
        self._forget()
        processes = _processes()
        news = True
        while news:
            news = False
            for pid, (parent, environ) in processes.items():
                if pid in self._members or not (parent in self._members or self._mark in environ):
                    continue
                handle = Pidfd.open(pid)  # first pin the process, then look again who it is
                if handle is None:
                    continue
                with contextlib.suppress(OSError):
                    if _status(pid)[1] == str(parent) or _environ_has(pid, self._mark):
                        self._members[pid] = handle
                        news = True
                        continue
                handle.close()

    def _forget(self) -> None:
        for pid, handle in list(self._members.items()):
            if handle.has_exited():
                handle.close()
                del self._members[pid]

    def signal(self, sig: signal.Signals) -> None:
        """Send it to all processes that this finds now."""
        self.look()
        for handle in self._members.values():
            with contextlib.suppress(OSError):  # the kill that follows is the backstop
                handle.send_signal(sig)

    def cpu_seconds(self) -> float:
        """What the processes and their ended children have used."""
        self.look()
        ticks = 0
        for pid in self._members:
            with contextlib.suppress(OSError):
                ticks += sum(map(int, _status(pid)[11:15]))
        return ticks / os.sysconf("SC_CLK_TCK")

    async def end(self, timeout_s: float) -> bool:
        """Kill until no process is left. False: one is still there after this time.

        This happens only to a process that waits for a device: it runs no code any more and ends
        when the kernel lets it go. Ask again.
        """
        if self._supervised and (first := self._members.get(self._first)) is not None:
            await in_own_thread(self.look)
            first.send_signal(signal.SIGUSR1)  # it finds also what has no mark and lost its parent
            await first.wait_exit(timeout_s)
        ends = time.monotonic() + timeout_s
        while True:
            await in_own_thread(self.signal, signal.SIGKILL)
            if not self._members:
                return True
            for handle in list(self._members.values()):
                await handle.wait_exit(max(0.0, ends - time.monotonic()))
            if time.monotonic() >= ends:
                self._forget()
                return not self._members


class ProcessGroup:
    """What there is instead of a `Family` on a system without `/proc`, for development."""

    def __init__(self, first: int) -> None:
        self._first = first

    async def first_exit(self, timeout_s: float) -> bool:
        await asyncio.sleep(timeout_s)
        return False  # the caller looks at the exit code

    def signal(self, sig: signal.Signals) -> None:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self._first, sig)

    async def end(self, timeout_s: float) -> bool:
        ends = time.monotonic() + timeout_s
        while time.monotonic() < ends:
            try:
                os.killpg(self._first, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):  # macOS: only zombies are left
                return True
            await asyncio.sleep(0.01)
        return False


def scavenge_orphans() -> int:
    """Kill the processes of programs whose worker (same host) is dead. Returns the count."""
    dead: set[str] = set()
    alive: set[str] = {worker_id()}
    killed = 0
    for pid, (_, environ) in _processes().items():
        owner = _owner_of(environ)
        if owner is None or owner in alive:
            continue
        if owner not in dead:
            if is_worker_alive(owner) is not False:
                alive.add(owner)
                continue
            dead.add(owner)
        killed += _kill_marked(pid, f"{WORKER_ENV}={owner}".encode() + b"\0")
    return killed


def _owner_of(environ: bytes) -> str | None:
    """The `FRONTA_WORKER_ID` value in an initial environment, if any."""
    prefix = WORKER_ENV.encode() + b"="
    for entry in environ.split(b"\0"):
        if entry.startswith(prefix):
            return entry[len(prefix) :].decode(errors="replace")
    return None


def _kill_marked(pid: int, mark: bytes) -> bool:
    """Pin the process, look if it has the mark, and only then kill it."""
    try:
        handle = Pidfd.open(pid)
    except OSError:
        return False
    if handle is None:
        return False
    try:
        return _environ_has(pid, mark) and handle.send_signal(signal.SIGKILL)
    except OSError:
        return False
    finally:
        handle.close()
