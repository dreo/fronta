"""Sandbox: the process contract, the boundary, limits, the kill protocol, orphans, the probe."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest

from fronta import (
    Client,
    Reason,
    Sandbox,
    SandboxError,
    Settings,
    State,
    Worker,
    process_task,
    sandbox,
)
from fronta import worker as worker_module
from fronta.model import NewTask
from tests.conftest import FAST, leftover_sandboxes, spawn_worker, wait_until, worker_env
from tests.workers import In, echo_proc, hostile_proc, long_proc, sleep_proc

SH = "/bin/sh"
pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="bubblewrap process sandboxes require Linux"
)


def script(name, body, **kwargs):
    return process_task(name, [SH, "-c", body], input=In, **kwargs)


@contextlib.contextmanager
def no_free_thread():
    """The application keeps every thread of the default executor busy."""
    done = threading.Event()
    executor = ThreadPoolExecutor(1)
    asyncio.get_running_loop().set_default_executor(executor)
    executor.submit(done.wait)
    try:
        yield
    finally:
        done.set()


def impatient(dsn, **overrides):
    """A client whose worker stops each attempt after a second."""
    return Client(settings=Settings(dsn=dsn, **{**FAST, "attempt_timeout_s": 1.0, **overrides}))


async def run_one(client, run_worker, definition, inp=None, retries=0):
    async with run_worker(Worker(client, [definition])):
        task_id = await client.enqueue(definition, inp or In(), retries=retries)
        await wait_until(lambda: _terminal(client, task_id), timeout=30)
    return await client.get_task(task_id)


def _new_task(definition, inp, **kwargs):
    return NewTask(definition.name, inp.model_dump_json(), **kwargs)


async def _terminal(client, task_id):
    row = await client.get_task(task_id)
    return row is not None and row.state in (State.SUCCEEDED, State.FAILED, State.CANCELLED)


async def _state(client, task_id, state):
    row = await client.get_task(task_id)
    return row is not None and row.state is state


def marked(task_id):
    return sandbox.find_marked("FRONTA_TASK_ID", str(task_id))


async def test_contract_stdin_cwd_env_and_only_stdio_descriptors(client, run_worker):
    probe = script(
        "contract",
        "input=$(cat); printf '%s\\n' \"$input\"; pwd; env | sort;"
        " ls /proc/self/fd | tr '\\n' ' '; echo",
        sandbox=Sandbox(env={"EXTRA": "yes"}),
    )
    row = await run_one(client, run_worker, probe, In(n=42))
    assert row.state is State.SUCCEEDED
    out = row.result["stdout"].splitlines()
    assert json.loads(out[0]) == {"n": 42, "sleep_s": 0.0, "key": None}
    assert out[1] == "/work"
    env = dict(line.split("=", 1) for line in out[2:-1])
    assert env["FRONTA_TASK_ID"] == str(row.id)
    assert env["FRONTA_ATTEMPT"] == "1"
    assert env["FRONTA_WORKER_ID"] == row.worker
    assert len(env["FRONTA_SANDBOX_ID"]) == 32
    assert env["HOME"] == "/work"
    assert env["EXTRA"] == "yes"
    assert env["PATH"]
    assert env["LANG"] == "C.UTF-8"
    assert "FRONTA_DSN" not in env
    assert not any(
        k
        for k in env
        if k
        not in {
            "FRONTA_TASK_ID",
            "FRONTA_ATTEMPT",
            "FRONTA_WORKER_ID",
            "FRONTA_SANDBOX_ID",
            "HOME",
            "PATH",
            "LANG",
            "PWD",
            "EXTRA",
            "OLDPWD",
            "SHLVL",
            "_",
        }
    )
    assert out[-1].split() == ["0", "1", "2", "3"]  # 3 is ls's own directory descriptor
    assert row.result["exit_code"] == 0
    assert row.result["stderr"] == ""
    assert row.result["truncated"] is False


async def test_boundary_read_only_root_bounded_tmpfs_no_network_no_nested_namespaces(
    client, run_worker
):
    probe = script(
        "boundary",
        "touch /usr/x 2>/dev/null; echo usr=$?;"
        " touch /work/ok /tmp/ok; echo work=$?;"
        " head -c 3000000 /dev/zero > /work/big 2>/dev/null;"
        " echo big=$? size=$(stat -c %s /work/big);"
        " python3 -c 'import socket; s=socket.socket(); s.settimeout(2);"
        ' s.connect(("1.1.1.1", 53))\' 2>&1 | tail -1;'
        " python3 -c 'import socket; socket.gethostbyname(\"example.com\")' 2>&1 | tail -1;"
        " unshare -U true 2>&1 | tail -1;"
        " ls /home /root /etc/passwd 2>&1 | head -1",
        sandbox=Sandbox(disk=1 << 20),
    )
    row = await run_one(client, run_worker, probe)
    assert row.state is State.SUCCEEDED, row.error
    out = row.result["stdout"]
    assert "usr=1" in out
    assert "work=0" in out
    assert "big=1 size=1048576" in out
    assert "Network is unreachable" in out
    assert "Temporary failure in name resolution" in out or "Name or service not known" in out
    assert "unshare" in out
    assert "failed" in out or "denied" in out or "No space" in out
    assert "No such file" in out


async def test_exit_zero_is_a_result_and_non_zero_a_retried_failure(client, run_worker):
    failing = script("failing", "echo partial; echo bad >&2; exit 7")
    row = await run_one(client, run_worker, failing, retries=1)
    assert row.state is State.FAILED
    assert row.attempt == 2  # retried once
    assert row.reason is Reason.ERROR
    assert row.error["type"] == "ProcessFailed"
    assert row.error["exit_code"] == 7
    assert row.error["stdout"] == "partial\n"
    assert row.error["stderr"] == "bad\n"
    assert row.result is None
    fine = script("fine", "echo ok")
    row = await run_one(client, run_worker, fine)
    assert row.state is State.SUCCEEDED
    assert row.result == {"exit_code": 0, "stdout": "ok\n", "stderr": "", "truncated": False}


async def test_missing_executable_is_a_failed_attempt(client, run_worker):
    missing = process_task("missing", ["/nonexistent/binary"], input=In)
    row = await run_one(client, run_worker, missing)
    assert row.state is State.FAILED
    assert row.error["type"] == "ProcessFailed"
    assert "No such file" in row.error["stderr"]


async def test_output_is_truncated_at_the_cap_and_flagged(client, run_worker):
    chatty = script(
        "chatty",
        "head -c 300000 /dev/zero | tr '\\0' 'a'; echo; head -c 5000 /dev/zero | tr '\\0' 'b' >&2",
        sandbox=Sandbox(max_output=1000),
    )
    row = await run_one(client, run_worker, chatty)
    assert row.state is State.SUCCEEDED
    assert len(row.result["stdout"]) == 1000
    assert len(row.result["stderr"]) == 1000
    assert row.result["truncated"] is True


async def test_large_stdin_with_a_flooding_process_does_not_deadlock(client, run_worker):
    flood = script(
        "flood", "head -c 2000000 /dev/zero; cat | wc -c", sandbox=Sandbox(max_output=100)
    )
    big = In(key="x" * 900_000)
    started = time.monotonic()
    row = await run_one(client, run_worker, flood, big)
    assert row.state is State.SUCCEEDED
    assert time.monotonic() - started < 20
    assert row.result["truncated"] is True


async def test_memory_cpu_and_pid_limits_are_enforced(client, run_worker):
    hog = script(
        "hog",
        "python3 -c 'x = bytearray(300 << 20); print(\"allocated\")'",
        sandbox=Sandbox(memory=128 << 20),
    )
    row = await run_one(client, run_worker, hog)
    assert row.state is State.FAILED
    assert "MemoryError" in row.error["stderr"]

    spinner = script("spinner", "while :; do :; done", sandbox=Sandbox(cpu_seconds=1))
    started = time.monotonic()
    row = await run_one(client, run_worker, spinner)
    assert row.state is State.FAILED
    assert row.error["exit_code"] in (137, 152)  # SIGKILL or SIGXCPU
    assert time.monotonic() - started < 10

    forker = script(
        "forker",
        "for i in $(seq 40); do sleep 2 & done; wait; echo forks-done",
        sandbox=Sandbox(max_pids=10),
    )
    row = await run_one(client, run_worker, forker)
    assert "Cannot fork" in (row.error or {}).get("stderr", "") + (row.result or {}).get(
        "stderr", ""
    )


async def test_term_ignoring_setsid_tree_is_killed_after_the_grace_period_on_timeout(
    client, conn, dsn, settings, run_worker
):
    async with run_worker(Worker(impatient(dsn), [hostile_proc])):
        task_id = await client.store.enqueue(conn, _new_task(hostile_proc, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await wait_until(lambda: _marked(task_id), timeout=10)
        started = time.monotonic()
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=30)
        # The slot was freed only after the sandbox was verified dead.
        assert not marked(task_id)
        assert time.monotonic() - started <= settings.grace_s + settings.kill_timeout_s + 5
    assert (await client.get_task(task_id)).reason is Reason.TIMEOUT
    assert not marked(task_id)


async def test_term_ignoring_tree_is_killed_on_cancel_and_the_task_is_cancelled(
    client, conn, run_worker
):
    stubborn = process_task(
        "stubborn_proc",
        [SH, "-c", "trap '' TERM; setsid sleep 600 & sleep 600"],
        input=In,
        sandbox=Sandbox(max_pids=20),
    )
    async with run_worker(Worker(client, [stubborn])):
        task_id = await client.store.enqueue(conn, _new_task(stubborn, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await wait_until(lambda: _marked(task_id), timeout=10)
        assert await client.store.request_cancel(conn, task_id) is State.RUNNING
        await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=30)
    assert not marked(task_id)


@pytest.mark.parametrize("case", ["no cancel", "cancel", "cancel, slow SIGTERM"])
async def test_a_sandbox_that_ignores_sigterm_is_dead_before_its_lease_ends(
    client, settings, run_worker, monkeypatch, case
):
    """No renewal succeeds. A grace period, also one that already runs, ends with the lease."""
    cancelled = case != "no cancel"
    patient = {"lease_s": 8.0, "heartbeat_s": 4.0, "grace_s": 20, "reaper_interval_s": 60}
    patient["kill_timeout_s"] = 5
    worker = Worker(Client(settings=settings.model_copy(update=patient)), [hostile_proc])
    original, renewed = worker.client.store.renew, []

    async def renew(*args):
        if cancelled and not renewed:  # this one brings the cancel request
            renewed.append(await original(*args))
            return renewed[0]
        raise client.store.TEMPORARY_ERRORS[0]("simulated outage")

    monkeypatch.setattr(worker.client.store, "renew", renew)
    if case == "cancel, slow SIGTERM":  # the walk over `/proc` on a host with many processes
        monkeypatch.setattr(sandbox, "signal_marked", lambda *_args, **_kwargs: time.sleep(4))
    async with run_worker(worker):
        task_id = await client.enqueue(hostile_proc, In())
        await wait_until(lambda: _marked(task_id), timeout=10)
        # Only these from here on: a search through all processes blocks the worker of this test.
        processes = [Path(f"/proc/{pid}") for pid in marked(task_id)]
        if cancelled:
            await client.cancel(task_id)
        lease_until = None
        while any(process.exists() for process in processes):
            lease_until = (await client.get_task(task_id)).lease_until or lease_until
            await asyncio.sleep(0.01)
        assert time.time() < lease_until.timestamp()
    assert bool(renewed) is cancelled


@pytest.mark.parametrize("threads", [contextlib.nullcontext, no_free_thread])
async def test_cooperative_process_gets_sigterm_and_exits_in_time(
    client, conn, settings, run_worker, threads
):
    polite = script("polite", "trap 'echo bye; exit 0' TERM; sleep 600 & wait")
    async with run_worker(Worker(client, [polite])):
        task_id = await client.store.enqueue(conn, _new_task(polite, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await wait_until(lambda: _marked(task_id), timeout=10)
        with threads():
            started = time.monotonic()
            await client.store.request_cancel(conn, task_id)
            await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=10)
        assert time.monotonic() - started < settings.grace_s  # cooperative: no kill needed
    assert not marked(task_id)


async def test_sigkill_of_the_worker_leaves_no_sandboxed_process(client, conn, settings):
    await client.store.publish_types(conn, [long_proc.spec])
    task_id = await client.store.enqueue(conn, _new_task(long_proc, In()), notify=False)
    proc = spawn_worker("tests.subworkers:sandbox_crash_worker", worker_env(settings))
    try:
        await wait_until(lambda: _state(client, task_id, State.RUNNING), timeout=20)
        await wait_until(lambda: _marked(task_id), timeout=10)
        assert marked(task_id)
        proc.kill()
        proc.wait(timeout=10)
        await asyncio.sleep(0.5)
        assert marked(task_id) == []
        assert leftover_sandboxes() == []
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


async def test_orphaned_sandbox_is_killed_by_the_next_workers_scavenger(
    client, settings, run_worker
):
    """A marked sandbox whose owning worker is dead is killed by the next worker."""
    dead_worker = f"{sandbox.worker_id().split(':')[0]}:999999:1"
    env = sandbox.command_env(
        Sandbox(), worker=dead_worker, sandbox_id="orphan-" + os.urandom(4).hex()
    )
    orphan = await sandbox.SandboxProcess.spawn(
        bwrap_path=settings.bwrap_path, sandbox=Sandbox(), argv=(SH, "-c", "sleep 600"), env=env
    )
    running = asyncio.create_task(orphan.run(b"", 1000))
    try:
        await wait_until(lambda: _has_marked(sandbox.WORKER_ENV, dead_worker), timeout=5)
        async with run_worker(Worker(client, [echo_proc])):
            await wait_until(lambda: _none_marked(sandbox.WORKER_ENV, dead_worker), timeout=10)
        assert sandbox.find_marked(sandbox.WORKER_ENV, dead_worker) == []
        await asyncio.wait_for(running, 10)
    finally:
        await orphan.kill(5)


@pytest.mark.parametrize("turns", range(2, 7))
async def test_a_cancel_while_a_process_starts_takes_effect_soon(turns):
    """With several at once, `asyncio.create_subprocess_exec` waited for ever and left processes."""
    worker = sandbox.worker_id()

    def start():
        env = sandbox.command_env(Sandbox(), worker=worker, sandbox_id=uuid4().hex)
        return sandbox.SandboxProcess.spawn(
            bwrap_path="bwrap", sandbox=Sandbox(), argv=(SH, "-c", "sleep 600"), env=env
        )

    starting = [asyncio.create_task(start()) for _ in range(10)]
    try:
        for _ in range(turns):  # of the event loop
            await asyncio.sleep(0)
        for task in starting:
            task.cancel()
        await asyncio.wait(starting, timeout=5)
        assert [task.cancelled() for task in starting] == [True] * 10
        await wait_until(lambda: _none_marked(sandbox.WORKER_ENV, worker), timeout=5)
    finally:
        sandbox.signal_marked(sandbox.WORKER_ENV, worker, signal.SIGKILL)


async def test_a_stop_during_the_sandbox_spawn_leaves_nothing_behind(
    client, conn, dsn, run_worker, tmp_path
):
    """The attempt times out while bwrap is still starting: the spawn must clean up after itself."""
    wrapper = tmp_path / "slow-bwrap"
    wrapper.write_text('#!/bin/sh\nsleep 6\nexec bwrap "$@"\n')
    wrapper.chmod(0o755)
    lazy = script("lazy", "sleep 600")
    async with run_worker(Worker(impatient(dsn, bwrap_path=str(wrapper)), [lazy])):
        task_id = await client.store.enqueue(conn, _new_task(lazy, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=30)
    assert (await client.get_task(task_id)).reason is Reason.TIMEOUT
    assert marked(task_id) == []
    assert leftover_sandboxes() == []


async def test_a_failing_graceful_stop_still_ends_in_a_verified_kill(
    client, conn, run_worker, monkeypatch
):
    def broken(*_args, **_kwargs):
        msg = "simulated /proc failure"
        raise OSError(msg)

    monkeypatch.setattr(sandbox, "signal_marked", broken)
    stubborn = script("stubborn2", "trap '' TERM; sleep 600")
    async with run_worker(Worker(client, [stubborn])):
        task_id = await client.store.enqueue(conn, _new_task(stubborn, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        await wait_until(lambda: _marked(task_id), timeout=10)
        assert await client.store.request_cancel(conn, task_id) is State.RUNNING
        await wait_until(lambda: _state(client, task_id, State.CANCELLED), timeout=30)
        assert marked(task_id) == []
    assert leftover_sandboxes() == []


async def test_invalid_utf8_and_nul_in_output_become_replacement_characters(client, run_worker):
    binary = script("binary", "printf 'a\\377\\000b'; printf 'e\\000' >&2")
    row = await run_one(client, run_worker, binary)
    assert row.state is State.SUCCEEDED
    assert row.result["stdout"] == "a\ufffd\ufffdb"
    assert row.result["stderr"] == "e\ufffd"


async def test_a_full_tmp_is_an_ordinary_process_error(client, run_worker):
    filler = script(
        "filler",
        "head -c 3000000 /dev/zero > /tmp/big; echo rc=$?; stat -c %s /tmp/big",
        sandbox=Sandbox(disk=1 << 20),
    )
    row = await run_one(client, run_worker, filler)
    assert row.state is State.SUCCEEDED
    assert "rc=1" in row.result["stdout"]
    assert "1048576" in row.result["stdout"]
    assert "No space left" in row.result["stderr"]


async def _none_marked(name, value):
    return not sandbox.find_marked(name, value)


async def test_probe_fails_closed_when_the_sandbox_cannot_run(dsn):
    broken = Settings(dsn=dsn, **{**FAST, "bwrap_path": "/nonexistent/bwrap"})
    with pytest.raises(SandboxError, match="probe failed"):
        await Worker(Client(settings=broken), [echo_proc]).run()
    unbindable = process_task(
        "unbindable",
        [SH, "-c", "true"],
        input=In,
        sandbox=Sandbox(files=("/usr", "/nonexistent/path")),
    )
    with pytest.raises(SandboxError, match="probe failed"):
        await Worker(Client(settings=Settings(dsn=dsn, **FAST)), [unbindable]).run()


async def test_probe_runs_once_per_distinct_sandbox_configuration(dsn, run_worker, monkeypatch):
    calls = []
    original = sandbox.probe

    async def counting(bwrap_path, sandbox_, worker, **kwargs):
        calls.append(sandbox_.identity())
        await original(bwrap_path, sandbox_, worker, **kwargs)

    monkeypatch.setattr(sandbox, "probe", counting)
    a = script("a", "true")
    b = script("b", "true")
    c = script("c", "true", sandbox=Sandbox(max_pids=5))
    async with run_worker(
        Worker(Client(settings=Settings(dsn=dsn, **FAST)), [a, b, c, sleep_proc])
    ):
        pass
    assert len(calls) == 2


async def _has_marked(name, value):
    return bool(sandbox.find_marked(name, value))


async def _marked(task_id):
    return bool(marked(task_id))


@pytest.mark.parametrize("threads", [contextlib.nullcontext, no_free_thread])
async def test_cancelling_a_spawn_kills_what_it_started(tmp_path, threads):
    wrapper = tmp_path / "slow-bwrap"
    wrapper.write_text('#!/bin/sh\nsleep 600\nexec bwrap "$@"\n')
    wrapper.chmod(0o755)
    env = sandbox.command_env(
        Sandbox(), worker=sandbox.worker_id(), sandbox_id="spawn-" + os.urandom(4).hex()
    )
    spawning = asyncio.create_task(
        sandbox.SandboxProcess.spawn(
            bwrap_path=str(wrapper), sandbox=Sandbox(), argv=(SH, "-c", "sleep 600"), env=env
        )
    )

    async def wrapper_and_child_started():
        return len(sandbox.find_marked(sandbox.SANDBOX_ENV, env[sandbox.SANDBOX_ENV])) >= 2

    await wait_until(wrapper_and_child_started, timeout=5)
    spawning.cancel()
    with threads(), pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(spawning, 15)
    assert sandbox.find_marked(sandbox.SANDBOX_ENV, env[sandbox.SANDBOX_ENV]) == []


async def test_a_runner_that_crashes_after_the_spawn_does_not_leak_the_sandbox(
    client, conn, run_worker, monkeypatch
):
    original = sandbox.SandboxProcess.run

    async def crash(self, stdin, max_output):
        if self.sandbox_id.startswith("probe-"):  # the startup probe must keep working
            return await original(self, stdin, max_output)
        await asyncio.sleep(0.3)  # the sandbox is alive at this point
        msg = "simulated runner crash"
        raise RuntimeError(msg)

    monkeypatch.setattr(sandbox.SandboxProcess, "run", crash)
    sleeper = script("sleeper2", "sleep 600")
    async with run_worker(Worker(client, [sleeper])):
        task_id = await client.store.enqueue(conn, _new_task(sleeper, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=30)
        assert marked(task_id) == []
    row = await client.get_task(task_id)
    assert row.error["type"] == "RuntimeError"
    assert leftover_sandboxes() == []
    monkeypatch.setattr(sandbox.SandboxProcess, "run", original)


async def test_a_crashed_runner_has_its_sandbox_killed_before_the_outcome_is_written(
    client, conn, run_worker, monkeypatch
):
    """Even with the database down, a crashed runner's sandbox dies at once, not after the retry."""
    original_run = sandbox.SandboxProcess.run
    original_fail = client.store.complete
    gate = {"open": False, "calls": 0}

    async def crash(self, stdin, max_output):
        if self.sandbox_id.startswith("probe-"):
            return await original_run(self, stdin, max_output)
        await asyncio.sleep(0.3)
        msg = "simulated runner crash"
        raise RuntimeError(msg)

    async def gated_fail(*args, **kwargs):
        gate["calls"] += 1
        if not gate["open"]:
            msg = "simulated outage"
            raise client.store.TEMPORARY_ERRORS[0](msg)
        return await original_fail(*args, **kwargs)

    monkeypatch.setattr(sandbox.SandboxProcess, "run", crash)
    monkeypatch.setattr(client.store, "complete", gated_fail)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.1)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.1)
    sleeper = script("sleeper3", "sleep 600")
    async with run_worker(Worker(client, [sleeper])):
        task_id = await client.store.enqueue(conn, _new_task(sleeper, In()), notify=False)
        await wait_until(lambda: _calls_at_least(gate, 3), timeout=15)  # the transition is retrying
        assert marked(task_id) == []  # ... and the sandbox is already dead
        gate["open"] = True
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=15)
    assert leftover_sandboxes() == []


async def _calls_at_least(gate, n):
    return gate["calls"] >= n


async def test_an_unverified_kill_blocks_the_outcome_until_the_sandbox_is_verified_dead(
    client, conn, dsn, run_worker, monkeypatch
):
    """While `kill()` reports False the sandbox is really alive: no outcome, no free slot."""
    worker_client = impatient(dsn)
    original_kill = sandbox.SandboxProcess.kill
    original_fail = worker_client.store.complete
    state = {"refusals": 3, "fail_calls": 0, "alive_at_refusal": []}

    async def refusing_kill(self, timeout_s):
        if self.sandbox_id.startswith("probe-"):
            return await original_kill(self, timeout_s)
        if state["refusals"] > 0:
            state["refusals"] -= 1
            state["alive_at_refusal"].append(
                (
                    bool(sandbox.find_marked(sandbox.SANDBOX_ENV, self.sandbox_id)),
                    state["fail_calls"],
                )
            )
            await asyncio.sleep(0.2)  # a real kill waits on the pidfd; this one only pretends
            return False
        return await original_kill(self, timeout_s)

    async def counting_fail(*args, **kwargs):
        state["fail_calls"] += 1
        return await original_fail(*args, **kwargs)

    monkeypatch.setattr(sandbox.SandboxProcess, "kill", refusing_kill)
    monkeypatch.setattr(worker_client.store, "complete", counting_fail)
    lingering = script("lingering", "trap '' TERM; sleep 600")
    async with run_worker(Worker(worker_client, [lingering])):
        task_id = await client.store.enqueue(conn, _new_task(lingering, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=40)
    assert state["refusals"] == 0
    assert state["alive_at_refusal"] == [(True, 0)] * 3  # alive each time, outcome not yet written
    assert (await client.get_task(task_id)).reason is Reason.TIMEOUT
    assert leftover_sandboxes() == []


async def test_kill_errors_never_spin_the_event_loop(client, conn, dsn, run_worker, monkeypatch):
    """A kill that raises must yield: the watchdog would otherwise abort the worker (exit 70)."""
    original_kill = sandbox.SandboxProcess.kill
    state = {"errors": 3}

    async def failing_kill(self, timeout_s):
        if self.sandbox_id.startswith("probe-"):
            return await original_kill(self, timeout_s)
        if state["errors"] > 0:
            state["errors"] -= 1
            msg = "simulated pidfd failure"
            raise OSError(msg)
        return await original_kill(self, timeout_s)

    monkeypatch.setattr(sandbox.SandboxProcess, "kill", failing_kill)
    stubborn = script("stubborn3", "trap '' TERM; sleep 600")
    async with run_worker(Worker(impatient(dsn), [stubborn])):
        task_id = await client.store.enqueue(conn, _new_task(stubborn, In()), notify=False)
        await wait_until(lambda: _state(client, task_id, State.FAILED), timeout=40)
    assert state["errors"] == 0
    assert leftover_sandboxes() == []


async def test_the_configured_kill_timeout_reaches_every_spawn(dsn, run_worker, monkeypatch):
    """Probes and attempts alike spawn with the worker's `kill_timeout_s`, never a default."""
    original_spawn = sandbox.SandboxProcess.spawn
    seen: list[float] = []

    async def recording_spawn(cls, **kwargs):
        seen.append(kwargs["kill_timeout_s"])
        return await original_spawn.__func__(cls, **kwargs)

    monkeypatch.setattr(sandbox.SandboxProcess, "spawn", classmethod(recording_spawn))
    tuned = Settings(dsn=dsn, **{**FAST, "kill_timeout_s": 1.25})
    fine = script("fine2", "true")
    async with run_worker(Worker(Client(settings=tuned), [fine])):
        pass
    assert seen  # the startup probe spawned
    assert set(seen) == {1.25}


async def test_a_failing_startup_probe_cleans_up_with_the_configured_timeout(
    dsn, monkeypatch, tmp_path
):
    """A bwrap that dies before its status line: the probe's cleanup runs with `kill_timeout_s`."""
    original_abort = sandbox._abort
    seen: list[float] = []

    async def recording_abort(proc, outer_pidfd, timeout_s, sandbox_id):
        seen.append(timeout_s)
        return await original_abort(proc, outer_pidfd, timeout_s, sandbox_id)

    monkeypatch.setattr(sandbox, "_abort", recording_abort)
    broken = tmp_path / "broken-bwrap"
    broken.write_text("#!/bin/sh\necho 'bwrap: simulated failure' >&2\nexit 3\n")
    broken.chmod(0o755)
    tuned = Settings(dsn=dsn, **{**FAST, "kill_timeout_s": 1.25, "bwrap_path": str(broken)})
    fine = script("fine3", "true")
    with pytest.raises(SandboxError, match="simulated failure"):
        await Worker(Client(settings=tuned), [fine]).run()
    assert seen == [1.25]  # the failed probe's cleanup ran once, with the configured timeout
    assert leftover_sandboxes() == []
