"""bubblewrap sandbox: command builder, spawn, pidfd signalling, kill protocol, probe, scavenger.

The program starts only in `SandboxProcess.run()`: until then bwrap waits with a finished sandbox in
which nothing runs, so that all limits and the proxy are there before the first instruction.

Process identity is never a bare pid: every signal goes through a pidfd opened before the target's
marker is re-verified, so a recycled pid can never receive a Fronta signal. Every sandbox process
(outer bwrap, inner init, the command and its descendants) carries `FRONTA_SANDBOX_ID` and
`FRONTA_WORKER_ID` in its initial environment, which is how a sandbox is found in `/proc`.
"""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import errno
import functools
import json
import math
import os
import platform
import resource
import shutil
import signal
import socket
import struct
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Self
from uuid import uuid4

from fronta.cgroup import Cgroup
from fronta.cleanup import in_own_thread, started
from fronta.errors import SandboxError
from fronta.model import DEFAULT_RO_BINDS
from fronta.proxy import PORT, Proxy, listen_inside

if TYPE_CHECKING:
    from fronta.model import Sandbox

SANDBOX_ENV = "FRONTA_SANDBOX_ID"
WORKER_ENV = "FRONTA_WORKER_ID"
_PATH = "/usr/local/bin:/usr/bin:/bin"
PROBE_OUTPUT = b"FRONTA_SANDBOX_OK\n"
_MERGED_USR_DIRS = ("/bin", "/sbin", "/lib", "/lib64", "/lib32", "/libx32")
_CA_FILES = (
    "/etc/ssl/certs",
    "/etc/pki/tls/certs",
    "/etc/pki/ca-trust/extracted",
    "/etc/ca-certificates/extracted",
)
"""The public certificates of the host: without them no program can check a TLS server."""
_RESOLVER_FILES = ("/etc/resolv.conf", "/etc/hosts")
_SYS_PIDFD_OPEN = 434
_SYS_PIDFD_SEND_SIGNAL = 424
_MFD_CLOEXEC = 1
_STATUS_LINE_TIMEOUT_S = 30.0
_STDERR_CAP = 64 * 1024
_WORKER_ID_PARTS = 3  # host:pid:starttime


@functools.cache
def _libc() -> ctypes.CDLL:
    """Only when needed: portable SDK imports must not load Linux-only APIs.

    Some Linux CPython builds, including those of uv, omit the wrappers for pidfds and
    `memfd_create` despite a capable running kernel.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    return libc


def _syscall(number: int, *args: object) -> int:
    return int(_libc().syscall(number, *args))


def require_linux() -> None:
    """Process tasks need Linux (user namespaces, pidfds, /proc); everything else is portable."""
    if sys.platform != "linux":
        msg = f"process tasks need Linux (bubblewrap sandboxes); this is {sys.platform}"
        raise SandboxError(msg)


def worker_id() -> str:
    """`host:pid:starttime-or-nonce` — unique even on hosts without Linux `/proc`."""
    pid = os.getpid()
    identity = f"{_starttime(pid) or 'nonce'}-{uuid4().hex}"
    return f"{socket.gethostname()}:{pid}:{identity}"


def _starttime(pid: int) -> str | None:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="ascii", errors="replace")
    except OSError:
        return None
    # field 22, counted after the ")" that closes the command name
    return stat.rsplit(")", 1)[1].split()[19]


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


def _marker(sandbox_id: str) -> bytes:
    return f"{SANDBOX_ENV}={sandbox_id}".encode() + b"\0"


def _environ_has(pid: int, marker: bytes) -> bool:
    try:
        return marker in Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return False


def find_marked(name: str, value: str) -> list[int]:
    """Pids whose initial environment carries `name=value`."""
    marker = f"{name}={value}".encode() + b"\0"
    return [pid for pid, environ in _proc_environs() if marker in environ]


def _proc_environs() -> list[tuple[int, bytes]]:
    """(pid, initial environment) of every process whose environment is readable."""
    try:
        entries = list(Path("/proc").iterdir())
    except OSError:
        return []
    found = []
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            found.append((int(entry.name), (entry / "environ").read_bytes()))
        except OSError:
            continue
    return found


def _open_marked(pid: int, marker: bytes) -> Pidfd | None:
    """Pin a process identity, then verify it still belongs to this sandbox."""
    try:
        pidfd = Pidfd.open(pid)
    except OSError:
        return None
    if pidfd is None:
        return None
    if not _environ_has(pid, marker):
        pidfd.close()
        return None
    return pidfd


def _kill_marked(pid: int, marker: bytes, sig: signal.Signals) -> bool:
    """Signal only a process whose identity and sandbox marker were checked together."""
    pidfd = _open_marked(pid, marker)
    if pidfd is None:
        return False
    try:
        return pidfd.send_signal(sig)
    except OSError:
        return False
    finally:
        pidfd.close()


def signal_marked(
    name: str, value: str, sig: signal.Signals, *, exclude: frozenset[int] = frozenset()
) -> int:
    """Signal every process carrying the marker, each through a pidfd. Returns the count.

    Best effort by construction: a process that cannot be opened or signalled (gone, EPERM,
    descriptor exhaustion) is skipped; the hard kill and the scavenger are the backstops.
    """
    marker = f"{name}={value}".encode() + b"\0"
    return sum(
        _kill_marked(pid, marker, sig) for pid in find_marked(name, value) if pid not in exclude
    )


def _owner_of(environ: bytes) -> str | None:
    """The `FRONTA_WORKER_ID` value in an initial environment, if any."""
    prefix = WORKER_ENV.encode() + b"="
    for entry in environ.split(b"\0"):
        if entry.startswith(prefix):
            return entry[len(prefix) :].decode(errors="replace")
    return None


def scavenge_orphans() -> int:
    """SIGKILL sandbox processes whose worker (same host) is dead. Returns the count."""
    dead: set[str] = set()
    alive: set[str] = {worker_id()}
    killed = 0
    for pid, environ in _proc_environs():
        owner = _owner_of(environ)
        if owner is None or owner in alive:
            continue
        if owner not in dead:
            if is_worker_alive(owner) is not False:
                alive.add(owner)
                continue
            dead.add(owner)
        killed += _kill_marked(pid, f"{WORKER_ENV}={owner}".encode() + b"\0", signal.SIGKILL)
    return killed


def _seccomp_filter() -> bytes:
    """Close what a network namespace leaves open: the rest of the boundary is bubblewrap's.

    A program without any network can otherwise open an `AF_VSOCK` socket to the hypervisor and to
    services of this host, and it can read the keys in the keyring of the worker's session. So only
    the socket families that a network namespace isolates are allowed; `io_uring`, which opens
    sockets past this filter, the keyring calls, and programs for another architecture are not.
    """
    machines = {  # audit architecture, socket, add_key (request_key and keyctl follow)
        "x86_64": (0xC000003E, 41, 248),
        "aarch64": (0xC00000B7, 198, 217),
    }
    if platform.machine() not in machines:
        return b""
    arch, socket_call, add_key = machines[platform.machine()]
    load, equal, at_least, answer = 0x20, 0x15, 0x35, 0x06  # BPF: LD, JEQ, JGE, RET
    number, architecture, first_argument = 0, 4, 16  # offsets in struct seccomp_data
    allow, kill, error = 0x7FFF0000, 0x80000000, 0x00050000
    io_uring_setup, x32_calls = 425, 0x40000000
    code = [  # (operation, value, jump if true, jump if false): relative to the next line
        (load, architecture, 0, 0),
        (equal, arch, 1, 0),
        (answer, kill, 0, 0),
        (load, number, 0, 0),
        (at_least, x32_calls, 11, 0),
        (equal, io_uring_setup, 10, 0),
        (at_least, add_key + 3, 1, 0),
        (at_least, add_key, 8, 0),
        (equal, socket_call, 0, 6),
        (load, first_argument, 0, 0),
        (equal, socket.AF_UNIX, 4, 0),
        (equal, socket.AF_INET, 3, 0),
        (equal, socket.AF_INET6, 2, 0),
        (equal, socket.AF_NETLINK, 1, 0),
        (answer, error | errno.EAFNOSUPPORT, 0, 0),
        (answer, allow, 0, 0),
        (answer, error | errno.ENOSYS, 0, 0),
    ]
    return b"".join(struct.pack("=HBBI", op, yes, no, value) for op, value, yes, no in code)


def bwrap_options(sandbox: Sandbox, env: dict[str, str]) -> list[str]:
    """The boundary of one sandbox as bwrap options."""
    cmd = [
        "--unshare-user",
        "--unshare-all",
        "--disable-userns",
        "--die-with-parent",
        "--new-session",
    ]
    files, optional = list(sandbox.files), set(DEFAULT_RO_BINDS)
    if sandbox.network is not None:
        files += _CA_FILES
        optional.update(_CA_FILES)
    if sandbox.network == "full":
        cmd.append("--share-net")
        files += _RESOLVER_FILES
        optional.update(_RESOLVER_FILES)
    for path in files:
        cmd += ["--ro-bind-try" if path in optional else "--ro-bind", path, path]
    for path in _MERGED_USR_DIRS:
        if Path(path).is_symlink():
            cmd += ["--symlink", os.fspath(Path(path).readlink()), path]
    cmd += ["--proc", "/proc", "--dev", "/dev"]
    for path in ("/dev/shm", "/tmp", "/work"):  # noqa: S108  # inside the sandbox
        cmd += ["--size", str(sandbox.disk), "--tmpfs", path]
    # Both are also a tmpfs, but bwrap cannot give them a size: half of the memory of the host.
    cmd += ["--remount-ro", "/dev", "--remount-ro", "/"]
    cmd += ["--chdir", "/work", "--clearenv"]
    for key, value in env.items():
        cmd += ["--setenv", key, value]
    return cmd


def _memory_file(data: bytes) -> int:
    """A descriptor from which bwrap reads `data`: not on a disk, not visible to other users.

    Not a pipe: the kernel limits the pages in all pipes of a user together, so the program in one
    sandbox could prevent the start of the next one.
    """
    fd = int(_libc().memfd_create(b"fronta", _MFD_CLOEXEC))
    if fd < 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    try:
        with open(fd, "wb", closefd=False) as file:
            file.write(data)
        os.lseek(fd, 0, os.SEEK_SET)
    except BaseException:
        os.close(fd)
        raise
    return fd


def command_env(
    sandbox: Sandbox, *, worker: str, sandbox_id: str, task_env: dict[str, str] | None = None
) -> dict[str, str]:
    """The command's environment: PATH, HOME, LANG, the proxy, `Sandbox.env` and `FRONTA_*`."""
    return {
        "PATH": _PATH,
        "HOME": "/work",
        "LANG": "C.UTF-8",
        **_proxy_env(sandbox),
        **sandbox.env,
        WORKER_ENV: worker,
        SANDBOX_ENV: sandbox_id,
        **(task_env or {}),
    }


def _proxy_env(sandbox: Sandbox) -> dict[str, str]:
    """Programs disagree about upper and lower case. The loopback of the sandbox is its own."""
    if not isinstance(sandbox.network, tuple):
        return {}
    listed = " ".join(sandbox.network)
    own = [host for host in ("localhost", "127.0.0.1", "::1") if host not in listed]
    url = f"http://127.0.0.1:{PORT}"
    env = {"HTTP_PROXY": url, "HTTPS_PROXY": url, "NO_PROXY": ",".join(own)}
    return {**env, **{name.lower(): value for name, value in env.items()}}


def _limit(pid: int, sandbox: Sandbox, *, in_cgroup: bool) -> None:
    """Set the rlimits of the process that will start the program, which inherits them."""
    limits = {
        resource.RLIMIT_CORE: (0, 0),  # the host would store the core file
        # Each thread reserves this size, and `memory` can count it: 200 threads did not start on a
        # host with 16 MiB. A program can raise it.
        resource.RLIMIT_STACK: (8 << 20, sys.maxsize),
    }
    if sandbox.cpu_seconds is not None:
        seconds = math.ceil(sandbox.cpu_seconds)
        limits[resource.RLIMIT_CPU] = (seconds, seconds + 1)  # SIGXCPU, then SIGKILL
    if not in_cgroup and sandbox.memory is not None:
        # Not RLIMIT_AS: programs reserve much more address space than they use (Python 72 MB for
        # each thread), so a limit of 2 GiB stopped ordinary ones.
        limits[resource.RLIMIT_DATA] = (int(sandbox.memory), int(sandbox.memory))
    if not in_cgroup and sandbox.max_pids is not None:
        limits[resource.RLIMIT_NPROC] = (sandbox.max_pids + 1, sandbox.max_pids + 1)
    for kind, values in limits.items():
        _, most = resource.prlimit(pid, kind)
        if most != resource.RLIM_INFINITY:  # the limit of the worker is lower already
            values = (min(values[0], most), min(values[1], most))  # noqa: PLW2901
        resource.prlimit(pid, kind, values)


def _text(data: bytes) -> str:
    """Decode a stream for storage: invalid UTF-8 and NUL (unstorable in jsonb) become U+FFFD."""
    return data.decode("utf-8", errors="replace").replace("\x00", "\ufffd")


@dataclass(frozen=True, slots=True)
class ProcessResult:
    exit_code: int
    stdout: str
    stderr: str
    truncated: bool
    problems: tuple[str, ...] = ()
    """What the sandbox refused or stopped, in words."""

    def to_json(self) -> dict[str, object]:
        return {
            "exit_code": self.exit_code,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "truncated": self.truncated,
        }


@dataclass(slots=True)
class SandboxProcess:
    """One sandbox: `spawn()`, then `run()`; stop with `terminate()` and `kill()`."""

    proc: asyncio.subprocess.Process
    sandbox: Sandbox
    sandbox_id: str
    start_fd: int
    """bwrap starts the program as soon as it reads a byte, or the end, of this pipe."""
    outer_pidfd: Pidfd | None
    kill_timeout_s: float
    status: asyncio.StreamReader = field(default_factory=asyncio.StreamReader)
    init_pid: int = 0
    init_pidfd: Pidfd | None = None
    cgroup: Cgroup | None = None
    proxy: Proxy | None = None
    out_of_cpu: bool = False
    dead: bool = False
    """True once the sandbox init is verified gone (nothing inside can run anymore)."""

    @classmethod
    async def spawn(  # noqa: PLR0913  # one keyword per field
        cls,
        *,
        bwrap_path: str,
        sandbox: Sandbox,
        argv: tuple[str, ...],
        env: dict[str, str],
        kill_timeout_s: float = 5.0,
        cgroups: Path | None = None,
    ) -> Self:
        """Make the sandbox with its limits and its network. The program does not run yet.

        `env` is the command's whole environment; it must carry `FRONTA_SANDBOX_ID` and
        `FRONTA_WORKER_ID`, which are copied onto the outer bwrap process as well. `cgroups` is the
        parent for the cgroup of this sandbox (`cgroup.find_parent()`).
        """
        require_linux()
        owner = {name: env[name] for name in (WORKER_ENV, SANDBOX_ENV)}
        status_fd, their_status = os.pipe()
        their_start, start_fd = os.pipe()
        theirs = [their_status, their_start]
        try:
            options = bwrap_options(sandbox, env)
            options += ["--json-status-fd", str(their_status), "--block-fd", str(their_start)]
            if seccomp := _seccomp_filter():
                theirs.append(_memory_file(seccomp))
                options += ["--seccomp", str(theirs[-1])]
            theirs.append(_memory_file(b"".join(os.fsencode(text) + b"\0" for text in options)))
            proc, cancelled = await started(
                asyncio.create_subprocess_exec(
                    shutil.which(bwrap_path) or bwrap_path,
                    *("--args", str(theirs[-1]), "--", *argv),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    pass_fds=theirs,
                    env={"PATH": _PATH, **owner},  # the program can read it
                    start_new_session=True,
                )
            )
        except BaseException as exc:
            os.close(status_fd)
            os.close(start_fd)
            if not isinstance(exc, OSError):
                raise
            msg = f"cannot start {bwrap_path}: {exc}"
            raise SandboxError(msg) from exc
        finally:
            for fd in theirs:
                os.close(fd)
        outer_pidfd = _open_marked(proc.pid, _marker(owner[SANDBOX_ENV]))
        self = cls(proc, sandbox, owner[SANDBOX_ENV], start_fd, outer_pidfd, kill_timeout_s)
        try:
            if cancelled:
                os.close(status_fd)
                raise asyncio.CancelledError
            await self._prepare(status_fd, owner, cgroups)
        except BaseException as exc:
            # Cancelled or failed while the sandbox was starting: nothing may outlive this call.
            stderr = await _abort(proc, outer_pidfd, kill_timeout_s, self.sandbox_id)
            self.dead = True
            self._release()
            if not isinstance(exc, (OSError, SandboxError)):
                raise
            msg = f"sandbox setup failed (bwrap exit {proc.returncode}): {exc}; {stderr[:2000]}"
            raise SandboxError(msg) from exc
        return self

    async def _prepare(self, status_fd: int, owner: dict[str, str], cgroups: Path | None) -> None:
        await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(self.status), os.fdopen(status_fd, "rb", 0)
        )
        line = b""
        with contextlib.suppress(TimeoutError):
            line = await asyncio.wait_for(self.status.readline(), _STATUS_LINE_TIMEOUT_S)
        if line:
            self.init_pid = int(json.loads(line)["child-pid"])
            self.init_pidfd = _open_marked(self.init_pid, _marker(self.sandbox_id))
        if self.init_pidfd is None:
            msg = "bwrap made no sandbox that this worker can control"
            raise SandboxError(msg)
        if cgroups is not None:
            self.cgroup = Cgroup(cgroups, self.sandbox_id, self.sandbox)
            self.cgroup.add(self.init_pid)
        _limit(self.init_pid, self.sandbox, in_cgroup=self.cgroup is not None)
        if isinstance(self.sandbox.network, tuple):
            namespace = os.open(f"/proc/{self.init_pid}/ns/net", os.O_RDONLY)
            try:
                listener = await listen_inside(namespace, owner)
            finally:
                os.close(namespace)
            self.proxy = Proxy(listener, self.sandbox.network)

    async def run(self, stdin: bytes, max_output: int) -> ProcessResult:
        """Start the program, feed stdin, drain both outputs (capped), wait for exit."""
        writer, stdout, stderr = self.proc.stdin, self.proc.stdout, self.proc.stderr
        if writer is None or stdout is None or stderr is None:  # pragma: no cover
            msg = "sandbox process was not spawned with pipes"
            raise RuntimeError(msg)
        truncated = False

        async def feed() -> None:
            try:
                writer.write(stdin)
                await writer.drain()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                writer.close()

        async def drain(stream: asyncio.StreamReader) -> bytes:
            nonlocal truncated
            kept = bytearray()
            while chunk := await stream.read(65536):
                room = max_output - len(kept)
                if room > 0:
                    kept += chunk[:room]
                if len(chunk) > room:
                    truncated = True
                    await asyncio.sleep(0.001)  # a flood must not keep the event loop busy
            return bytes(kept)

        watch, began = asyncio.create_task(self._watch_cpu()), time.monotonic()
        try:
            with contextlib.suppress(BrokenPipeError):  # bwrap is gone and has told stderr why
                os.write(self.start_fd, b"1")
            _, out, err = await asyncio.gather(feed(), drain(stdout), drain(stderr))
            await self.proc.wait()
            self.dead = True  # the outer bwrap only exits after its init did
            exit_code = self.proc.returncode if self.proc.returncode is not None else -1
            for line in (await self.status.read()).splitlines():
                with contextlib.suppress(ValueError, AttributeError):
                    exit_code = int(json.loads(line).get("exit-code", exit_code))
            problems = self._problems(exit_code, time.monotonic() - began)
        except BaseException:
            # Cancelled or broken while the process ran: it does not outlive this call.
            await self.kill(self.kill_timeout_s)
            raise
        finally:
            watch.cancel()
            self._release()
        return ProcessResult(exit_code, _text(out), _text(err), truncated, problems)

    async def _watch_cpu(self) -> None:
        """A cgroup counts the CPU time of a sandbox but cannot limit it.

        This looks again when the limit can be reached at the earliest. Each single process has also
        an rlimit.
        """
        cgroup, limit = self.cgroup, self.sandbox.cpu_seconds
        if cgroup is None or limit is None:
            return
        with contextlib.suppress(OSError):  # `kill()` has removed the cgroup
            while (left := limit - cgroup.cpu_seconds) > 0:
                await asyncio.sleep(max(0.05, left / (os.cpu_count() or 1)))
            self.out_of_cpu = True
            if self.init_pidfd is not None:
                self.init_pidfd.send_signal(signal.SIGKILL)

    def _problems(self, exit_code: int, elapsed: float) -> tuple[str, ...]:
        box, found = self.sandbox, list(self.proxy.problems) if self.proxy else []
        limit, group = box.cpu_seconds, self.cgroup
        if self.out_of_cpu:
            found.append(f"it used more CPU time than cpu_seconds={limit}")
        elif (
            exit_code == 128 + signal.SIGXCPU  # or the program chose this exit code itself
            and limit is not None
            and limit < 1.1 * (group.cpu_seconds if group else elapsed * (os.cpu_count() or 1))
        ):
            found.append(f"it probably used more CPU time than cpu_seconds={limit}")
        if group is not None and group.out_of_memory:
            found.append(f"it needed more memory than memory={box.memory} bytes")
        if group is not None and group.out_of_pids:
            found.append(f"it needed more processes and threads than max_pids={box.max_pids}")
        return tuple(found)

    def terminate(self) -> int:
        """SIGTERM the command and its descendants (the graceful signal). Returns the count.

        The outer bwrap and the inner init are excluded: a SIGTERM to either tears the whole
        namespace down at once, which is the hard kill, not the graceful one.
        """
        if self.proc.returncode is not None:
            return 0
        return signal_marked(
            SANDBOX_ENV,
            self.sandbox_id,
            signal.SIGTERM,
            exclude=frozenset({self.proc.pid, self.init_pid}),
        )

    async def kill(self, timeout_s: float) -> bool:
        """SIGKILL the outer bwrap and the inner init; True once the init is verified dead.

        False means the init did not exit within `timeout_s` although SIGKILL is pending, which
        only happens to a process stuck in uninterruptible I/O: it cannot run user code again and
        dies when the kernel releases it. Callers keep asking until it is verified.
        """
        if self.dead:
            return True
        if self.outer_pidfd is not None:
            with contextlib.suppress(OSError):
                self.outer_pidfd.send_signal(signal.SIGKILL)
        if self.init_pidfd is None:
            self.dead = True  # `run()` has released it
            return True
        with contextlib.suppress(OSError):
            self.init_pidfd.send_signal(signal.SIGKILL)
        if self.proxy is not None:
            self.proxy.close()
        self.dead = await self.init_pidfd.wait_exit(timeout_s)
        if self.dead:
            self._release()
        return self.dead

    def _release(self) -> None:
        """Give back what the sandbox used; its init and its cgroup only after its death."""
        if self.start_fd >= 0:
            os.close(self.start_fd)
            self.start_fd = -1
        if self.proxy is not None:
            self.proxy.close()
        if self.outer_pidfd is not None:
            self.outer_pidfd.close()
            self.outer_pidfd = None
        if self.dead and self.init_pidfd is not None:
            self.init_pidfd.close()
            self.init_pidfd = None
        if self.dead and self.cgroup is not None:
            self.cgroup.remove()
            self.cgroup = None


async def _abort(
    proc: asyncio.subprocess.Process,
    outer_pidfd: Pidfd | None,
    timeout_s: float,
    sandbox_id: str,
) -> str:
    """SIGKILL a starting sandbox (outer bwrap; the init dies with it) and reap it; stderr text.

    Bounded by `timeout_s` for the reap and again for the stderr read.
    """
    if outer_pidfd is not None:
        with contextlib.suppress(OSError):
            outer_pidfd.send_signal(signal.SIGKILL)
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
    # A configured bwrap wrapper or bwrap's init can outlive the outer process. This is especially
    # important before --die-with-parent is armed: kill every descendant under its UUID-scoped
    # marker, using the same pidfd/recheck protocol as established sandboxes.
    await in_own_thread(signal_marked, SANDBOX_ENV, sandbox_id, signal.SIGKILL)
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(proc.wait(), timeout_s)
    if proc.stderr is None:
        return ""
    with contextlib.suppress(OSError, ValueError, TimeoutError):
        data = await asyncio.wait_for(proc.stderr.read(_STDERR_CAP), timeout_s)
        return data.decode(errors="replace").strip()
    return ""


async def probe(
    bwrap_path: str,
    sandbox: Sandbox,
    worker: str,
    *,
    kill_timeout_s: float = 5.0,
    cgroups: Path | None = None,
) -> None:
    """Fail closed: the sandbox must run `/bin/sh` with all its limits and its network."""
    try:
        sp = await SandboxProcess.spawn(
            bwrap_path=bwrap_path,
            sandbox=sandbox,
            argv=("/bin/sh", "-c", "echo FRONTA_SANDBOX_OK"),
            env=command_env(sandbox, worker=worker, sandbox_id="probe-" + uuid4().hex),
            kill_timeout_s=kill_timeout_s,
            cgroups=cgroups,
        )
        result = await asyncio.wait_for(sp.run(b"", 4096), _STATUS_LINE_TIMEOUT_S)
    except (SandboxError, TimeoutError) as exc:
        msg = f"sandbox probe failed: {exc}"
        raise SandboxError(msg) from exc
    if result.exit_code != 0 or result.stdout.encode() != PROBE_OUTPUT:
        msg = (
            f"sandbox probe failed: exit {result.exit_code},"
            f" stdout {result.stdout!r}, stderr {result.stderr.strip()[:500]!r}"
        )
        raise SandboxError(msg)
