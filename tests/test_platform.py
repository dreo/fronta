"""What depends on the platform: the identity of processes, and Linux as the host of a sandbox."""

from __future__ import annotations

import os
import socket
from unittest.mock import Mock

import pytest

from fronta import Sandbox, SandboxError, Worker, gvisor, processes, program
from fronta.program import Host, Program
from tests.workers import sleep_task


@pytest.mark.parametrize("matches", [False, True])
def test_a_process_is_pinned_before_its_mark_is_checked(monkeypatch, matches):
    handle = Mock()
    acquired = []

    def opened(pid):
        acquired.append(pid)
        return handle

    def checked(pid, mark):
        assert acquired == [pid]
        assert mark == b"FRONTA_WORKER_ID=ours\0"
        return matches

    monkeypatch.setattr(processes.Pidfd, "open", opened)
    monkeypatch.setattr(processes, "_environ_has", checked)
    processes._kill_marked(123, b"FRONTA_WORKER_ID=ours\0")
    assert handle.send_signal.call_count == matches
    handle.close.assert_called_once()


def test_worker_ids_are_unique_without_proc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(processes, "_starttime", lambda _pid: None)

    first = processes.worker_id()
    second = processes.worker_id()

    assert first != second
    assert first.startswith(f"{socket.gethostname()}:{os.getpid()}:nonce-")
    monkeypatch.setattr(processes, "_starttime", lambda _pid: "123")
    assert processes.is_worker_alive(first) is None


def test_a_missing_worker_pid_is_dead(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(processes, "_starttime", lambda _pid: None)

    def missing(_pid: int, _signal: int) -> None:
        raise ProcessLookupError

    monkeypatch.setattr(processes.os, "kill", missing)

    worker = f"{socket.gethostname()}:999999:1"
    assert processes.is_worker_alive(worker) is False


async def test_a_sandbox_refuses_to_start_on_macos(client, monkeypatch) -> None:
    monkeypatch.setattr(gvisor.sys, "platform", "darwin")
    with pytest.raises(SandboxError, match=r"a sandbox needs Linux; this is darwin"):
        await Worker(client, [sleep_task], sandboxes=[Sandbox()]).run()


@pytest.mark.parametrize(
    ("argv", "exit_code", "error"),
    [
        (["/bin/sh", "-c", "sleep 600 & echo out; exit 3"], 3, b""),
        (["/no/such/program"], 127, b"cannot start '/no/such/program': No such file or directory"),
        (["/etc/passwd"], 126, b"cannot start '/etc/passwd': Permission denied"),
    ],
)
async def test_a_program_without_the_help_of_linux(monkeypatch, argv, exit_code, error) -> None:
    monkeypatch.setattr(program.sys, "platform", "darwin")
    result = await Program(argv, None, Host(processes.worker_id(), kill_timeout_s=1)).run()
    assert (result.exit_code, result.stderr.strip()) == (exit_code, error)
