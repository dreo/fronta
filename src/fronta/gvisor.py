"""The sandbox of a program: gVisor (`runsc`), with one kernel of its own for each program.

The program never talks to the kernel of the host. It sees only what the configuration here gives
it: the listed files, `/work`, and no network. `runsc` runs without root (`--rootless`) and needs no
service. The limits are not a part of gVisor in this mode, so `Meter` looks at it from outside,
where the program cannot change the numbers.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fronta.errors import SandboxError
from fronta.model import DEFAULT_FILES
from fronta.proxy import MAX_CONNECTIONS, PORT

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fronta.model import Sandbox

PATH = "/usr/local/bin:/usr/bin:/bin"
WORK = "/work"
_TMP = "/tmp"  # noqa: S108  # inside of the sandbox
_SOCKETS = "/run/fronta"
_MERGED_USR_DIRS = ("bin", "sbin", "lib", "lib64", "lib32", "libx32")
_CA_FILES = (
    "/etc/ssl/certs",
    "/etc/pki/tls/certs",
    "/etc/pki/ca-trust/extracted",
    "/etc/ca-certificates/extracted",
)
"""The public certificates of the host: without them no program can check a TLS server."""
_RESOLVER_FILES = ("/etc/resolv.conf", "/etc/hosts")
_ETC = {
    "passwd": f"root:x:0:0:root:{WORK}:/bin/sh\nnobody:x:65534:65534:nobody:/:/bin/false\n",
    "group": "root:x:0:\nnogroup:x:65534:\n",
    "hosts": "127.0.0.1 localhost\n::1 localhost\n",
}
_NOT_STARTED = ("error finding executable", "failed to load")
_FIXED_TASKS, _TASKS_EACH = 100, 3
"""Threads of gVisor on the host: some for itself and about two for each process inside."""

# The first process inside opens the proxy of the worker, then it becomes the program. The program
# can end the relay, but there is no other way out. The relay never has more connections than the
# proxy takes: gVisor cannot end a process while its `connect` waits for a socket of the host.
_RELAY = f"""
import os, socket, sys, threading
listener = socket.create_server(("127.0.0.1", {PORT}), backlog={MAX_CONNECTIONS})
if os.fork():
    try:
        os.execvp(sys.argv[1], sys.argv[1:])
    except OSError as exc:
        print(f"cannot start {{sys.argv[1]!r}}: {{exc.strerror}}", file=sys.stderr, flush=True)
        os._exit(126 if isinstance(exc, PermissionError) else 127)
os.setsid()
for fd in range(3):
    os.close(fd)
def copy(source, sink):
    try:
        while data := source.recv(65536):
            sink.sendall(data)
        sink.shutdown(socket.SHUT_WR)
    except OSError:
        for one in (source, sink):
            try:
                one.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
slots = threading.Semaphore({MAX_CONNECTIONS})
def serve(client):
    with slots, client, socket.socket(socket.AF_UNIX) as proxy:
        proxy.connect("{_SOCKETS}/proxy")
        other = threading.Thread(target=copy, args=(proxy, client), daemon=True)
        other.start()
        copy(client, proxy)
        other.join()
while True:
    client, _ = listener.accept()
    threading.Thread(target=serve, args=(client,), daemon=True).start()
"""


def find(runsc_path: str) -> str:
    if sys.platform != "linux":
        msg = f"a sandbox needs Linux; this is {sys.platform}. Without one: `sandbox=None`"
        raise SandboxError(msg)
    found = shutil.which(runsc_path)
    if found is None:
        msg = (
            f"a sandbox needs gVisor, and there is no program {runsc_path!r}: install it"
            " (https://gvisor.dev/docs/user_guide/install/) or set FRONTA_RUNSC_PATH"
        )
        raise SandboxError(msg)
    return found


class Bundle:
    """What `runsc` needs for one program, in a directory that only this user can read."""

    def __init__(self, directory: Path, name: str, runsc: str, sandbox: Sandbox) -> None:
        self.name = name
        self.sockets = directory / "sockets"
        """The proxy listens here, on the socket `proxy`."""
        self._directory, self._runsc, self.sandbox = directory, runsc, sandbox

    @property
    def _base(self) -> list[str]:
        return [self._runsc, "--rootless", f"--root={self._directory / 'state'}"]

    @property
    def run_command(self) -> list[str]:
        network = self.sandbox.network
        return [
            *self._base,
            "--ignore-cgroups",
            f"--network={'host' if network == 'full' else 'none'}",
            f"--host-uds={'open' if isinstance(network, tuple) else 'none'}",
            f"--log={self._directory / 'log'}",
            f"--panic-log={self._directory / 'panic'}",
            "run",
            f"--bundle={self._directory}",
            self.name,
        ]

    @property
    def terminate_command(self) -> list[str]:
        """A signal to `runsc` itself would end the sandbox at once."""
        return [*self._base, "kill", "--all", self.name, "TERM"]

    def write(
        self,
        argv: Sequence[str | os.PathLike[str]],
        env: Mapping[str, str],
        folder: str | os.PathLike[str] | None,
    ) -> None:
        root = self._directory / "rootfs"
        (root / "etc").mkdir(parents=True)
        for name in _MERGED_USR_DIRS:
            if Path("/", name).is_symlink():
                (root / name).symlink_to(Path("/", name).readlink())
        for name, text in _ETC.items():
            (root / "etc" / name).write_text(text)
        network, words = self.sandbox.network, [os.fspath(word) for word in argv]
        namespaces = ["pid", "ipc", "uts", "mount"]
        if network != "full":
            namespaces.append("network")
        mounts = self._mounts(folder)
        if isinstance(network, tuple):
            self.sockets.mkdir()
            python = os.path.realpath(sys._base_executable)  # type: ignore[attr-defined]  # not of a venv
            for path in (_SOCKETS, os.path.realpath(sys.base_prefix)):
                if not path.startswith("/usr"):
                    source = self.sockets if path == _SOCKETS else path
                    mounts.append(_bind(source, path))
            words = [python, "-I", "-S", "-c", _RELAY, *words]
        config = {
            "ociVersion": "1.0.0",
            "process": {
                "user": {"uid": 0, "gid": 0},  # inside: outside it is the user of the worker
                "args": words,
                "env": [f"{name}={value}" for name, value in env.items()],
                "cwd": WORK,
                "capabilities": {},
                "noNewPrivileges": True,
            },
            "root": {"path": "rootfs", "readonly": True},
            "hostname": "sandbox",
            "mounts": mounts,
            "linux": {"namespaces": [{"type": kind} for kind in namespaces]},
        }
        (self._directory / "config.json").write_text(json.dumps(config))

    def _mounts(self, folder: str | os.PathLike[str] | None) -> list[dict[str, Any]]:
        box = self.sandbox
        mounts: list[dict[str, Any]] = [{"destination": "/proc", "type": "proc", "source": "proc"}]
        for path in ("/dev/shm", _TMP, *([] if folder else [WORK])):  # noqa: S108
            options = [f"size={box.disk}", f"mode={'0755' if path == WORK else '1777'}"]
            mounts.append(
                {"destination": path, "type": "tmpfs", "source": "tmpfs", "options": options}
            )
        if folder is not None:
            mounts.append(_bind(folder, WORK, "rw"))
        files, optional = list(box.files), set(DEFAULT_FILES)
        if box.network is not None:
            files += _CA_FILES
            optional.update(_CA_FILES)
        if box.network == "full":
            files += _RESOLVER_FILES
            optional.update(_RESOLVER_FILES)
        for path in dict.fromkeys(files):
            if Path(path).exists():
                mounts.append(_bind(path, path))
            elif path not in optional:
                msg = f"the sandbox needs {path!r}, but this host does not have it"
                raise SandboxError(msg)
        return mounts

    def error(self) -> tuple[str, bool]:
        """Why gVisor did not start the program or stopped it, in words; empty: it did neither.

        The flag says that the program itself is the reason: there is none with this name.
        """
        text = _start_of(self._directory / "panic")
        if text:
            return text.partition("\n")[0], False
        for line in _start_of(self._directory / "log").splitlines():
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if entry.get("level") == "error":
                message = str(entry.get("msg", ""))
                relayed = isinstance(self.sandbox.network, tuple)  # then it is not the program
                return message, not relayed and any(words in message for words in _NOT_STARTED)
        return "", False

    def sentry(self) -> int | None:
        """The process that has the kernel and the memory of the sandbox."""
        try:
            state = self._directory / "state" / f"{self.name}_sandbox:{self.name}.state"
            return int(json.loads(state.read_bytes())["sandbox"]["pid"]) or None
        except (OSError, ValueError, KeyError, TypeError):  # not there yet, or only a part of it
            return None


def _bind(source: str | os.PathLike[str], target: str, mode: str = "ro") -> dict[str, Any]:
    options = [mode, "nosuid", "nodev", "rbind"]
    return {"destination": target, "type": "bind", "source": os.fspath(source), "options": options}


def _start_of(path: Path) -> str:
    try:
        with path.open("rb") as file:
            return file.read(64 * 1024).decode(errors="replace").strip()
    except OSError:
        return ""


class Meter:
    """The memory of a sandbox: what the program uses, and what gVisor needs for that."""

    def __init__(self, sentry: int) -> None:
        self._process = Path("/proc", str(sentry))
        self._file: Path | None = None

    def used_bytes(self) -> int:
        """Raises `OSError` when the sandbox has ended."""
        if self._file is None or not self._file.exists():
            for one in (self._process / "fd").iterdir():
                if one.is_symlink() and str(one.readlink()).startswith("/memfd:runsc-memory"):
                    self._file = one
        blocks = 0 if self._file is None else self._file.stat().st_blocks
        for line in (self._process / "status").read_text().splitlines():
            if line.startswith("RssAnon:"):
                return blocks * 512 + int(line.split()[1]) * 1024
        return blocks * 512

    @property
    def works(self) -> bool:
        return self._file is not None


def limit_processes(sentry: int, processes: int) -> None:
    """The kernel refuses more, and gVisor then ends the sandbox.

    Only now: earlier, the limit would count all other processes of this user too.
    """
    most = _FIXED_TASKS + _TASKS_EACH * processes
    _, hard = resource.prlimit(sentry, resource.RLIMIT_NPROC)
    if hard != resource.RLIM_INFINITY:
        most = min(most, hard)
    resource.prlimit(sentry, resource.RLIMIT_NPROC, (most, most))
