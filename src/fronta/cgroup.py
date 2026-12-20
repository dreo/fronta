"""Limits for a whole sandbox, with a cgroup for each one.

This needs a cgroup v2 that belongs to the worker: a systemd unit with `Delegate=yes`, or a
container with a writable cgroup. Processes may only stand in the leaves of the tree, so the worker
first moves itself into the child `fronta-worker`.
"""

from __future__ import annotations

import contextlib
import errno
import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING

from fronta.errors import SandboxError

if TYPE_CHECKING:
    from fronta.model import Sandbox

log = logging.getLogger("fronta.cgroup")

ROOT = Path("/sys/fs/cgroup")
_WORKER = "fronta-worker"
_PREFIX = "fronta-sandbox-"
_CONTROLLERS = {"memory", "pids"}


def find_parent() -> Path | None:
    """The cgroup that can hold one for each sandbox, or None. The log says what it means."""
    try:
        parent = _delegated()
    except (OSError, SandboxError) as exc:
        log.warning(
            "sandbox limits for memory and CPU count for each process, not for the whole sandbox%s:"
            " %s",
            ", and max_pids has no effect because this worker runs as root" if _is_root() else "",
            exc,
        )
        return None
    log.info("sandbox limits count for the whole sandbox, in the cgroup %s", parent)
    return parent


def _is_root() -> bool:
    """The kernel does not count the processes of the real root; a rootless container has none."""
    try:
        return os.geteuid() == 0 and Path("/proc/self/uid_map").read_text().split()[1] == "0"
    except OSError:
        return False


def _delegated() -> Path:
    for line in Path("/proc/self/cgroup").read_text(encoding="utf-8").splitlines():
        if line.startswith("0::/"):
            own = ROOT / line.removeprefix("0::/")
            break
    else:
        msg = "this host has no cgroup v2"
        raise SandboxError(msg)
    if own.name == _WORKER:  # another worker of this process was first
        return own.parent
    leaf = own / _WORKER
    try:
        missing = _CONTROLLERS - set((own / "cgroup.controllers").read_text().split())
        if missing:
            msg = f"the cgroup {own} has no controller for {' and '.join(sorted(missing))}"
            raise SandboxError(msg)
        leaf.mkdir(exist_ok=True)
        (leaf / "cgroup.procs").write_text(str(os.getpid()))
        try:
            (own / "cgroup.subtree_control").write_text("+memory +pids")
        except OSError:
            (own / "cgroup.procs").write_text(str(os.getpid()))
            leaf.rmdir()
            raise
    except OSError as exc:
        why = "holds other processes too" if exc.errno == errno.EBUSY else "is not delegated"
        msg = f"the cgroup {own} {why} ({exc.strerror})"
        raise SandboxError(msg) from exc
    for old in own.glob(f"{_PREFIX}*"):  # of a worker that was killed
        with contextlib.suppress(OSError):
            old.rmdir()
    return own


class Cgroup:
    """The cgroup of one sandbox: its limits count for all processes together."""

    def __init__(self, parent: Path, sandbox_id: str, sandbox: Sandbox) -> None:
        self._path = parent / f"{_PREFIX}{sandbox_id}"
        self._path.mkdir()
        try:
            if sandbox.memory is not None:
                self._write("memory.max", int(sandbox.memory))
                with contextlib.suppress(FileNotFoundError):  # a kernel without swap accounting
                    self._write("memory.swap.max", 0)
                self._write("memory.oom.group", 1)  # no half-dead sandbox
            if sandbox.max_pids is not None:
                self._write("pids.max", sandbox.max_pids + 1)  # and the init of the sandbox
        except BaseException:
            self.remove()
            raise

    def _write(self, name: str, value: int) -> None:
        (self._path / name).write_text(str(value))

    def _read(self, name: str, key: str) -> int:
        for line in (self._path / name).read_text().splitlines():
            if line.startswith(f"{key} "):
                return int(line.split()[1])
        return 0

    def add(self, pid: int) -> None:
        self._write("cgroup.procs", pid)

    @property
    def cpu_seconds(self) -> float:
        return self._read("cpu.stat", "usage_usec") / 1e6

    @property
    def out_of_memory(self) -> bool:
        return self._read("memory.events", "oom_kill") > 0

    @property
    def out_of_pids(self) -> bool:
        return self._read("pids.events", "max") > 0

    def remove(self) -> None:
        """Only after the last process is dead; the next worker removes what stays."""
        with contextlib.suppress(OSError):
            self._path.rmdir()
