"""`ctx.execute`: the same contract with and without a sandbox, through a real worker."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
import sys
import time
from pathlib import Path

import pytest

from fronta import Client, Reason, Sandbox, Settings, State, Worker, processes, task
from fronta.program import Host, Program
from fronta.worker import EXIT_FATAL
from tests.conftest import (
    FAST,
    RUNSC,
    fronta_cli,
    needs_gvisor,
    needs_linux,
    own_programs,
    request_cancel,
    wait_until,
    worker_env,
)
from tests.workers import (
    HOSTILE,
    In,
    boxed_program,
    deaf_program,
    hostile_program,
    long_program,
    program_task,
    sleep_task,
)

SH, PYTHON = "/bin/sh", "/usr/bin/python3" if sys.platform == "linux" else sys.executable
BOX = Sandbox()
both = pytest.mark.parametrize(
    "box", [None, pytest.param(BOX, marks=needs_gvisor)], ids=["host", "sandbox"]
)


@pytest.fixture
def local(sqlite_dsn):
    """Most of this file does not depend on the store."""
    return Client(settings=Settings(dsn=sqlite_dsn, **FAST))


async def done(client, handler, **options):
    """The row of one task with this handler, at its end."""
    job = task("job", input=In, **options)(handler)
    async with client:
        task_id = await client.enqueue(job, In())
        await Worker(client, [job]).run(until_idle=True)
        return await client.get_task(task_id)


async def result_of(client, argv, **options):
    """What `ctx.execute` returns, or the error that it raises."""
    got = []

    async def handler(ctx, _inp):
        try:
            got.append(await ctx.execute(argv, **options))
        except Exception as exc:
            got.append(exc)

    row = await done(client, handler)
    assert row.state is State.SUCCEEDED, row.error
    return got[0]


# ---------------------------------------------------------------------------- the contract


@both
async def test_input_output_and_exit_code_pass_as_they_are(local, box):
    data = bytes(range(256)) * 1000
    code = "import sys; d = sys.stdin.buffer.read(); sys.stdout.buffer.write(d[::-1]); sys.exit(7)"
    result = await result_of(local, [PYTHON, "-c", code], sandbox=box, stdin=data, check=False)
    assert (result.exit_code, result.stdout, result.stderr) == (7, data[::-1], b"")
    assert (result.truncated, result.stopped_by, result.problems) == (False, None, ())


@both
async def test_the_environment(local, box, monkeypatch):
    monkeypatch.setenv("ONLY_OF_THE_WORKER", "x")
    monkeypatch.setenv("FRONTA_DSN", "y")
    result = await result_of(
        local, ["env"], sandbox=box, env={"MINE": "1", "LANG": "C", "LARGE": "z" * 100_000}
    )
    env = dict(line.split("=", 1) for line in result.stdout.decode().splitlines() if "=" in line)
    assert (env["MINE"], env["LANG"], len(env["LARGE"])) == ("1", "C", 100_000)
    assert (env["FRONTA_TASK_ID"], env["FRONTA_ATTEMPT"]) == ("1", "1")
    if box is None:
        assert env["ONLY_OF_THE_WORKER"] == "x"
    else:
        own = {"MINE", "LANG", "LARGE", "PATH", "HOME", "FRONTA_TASK_ID", "FRONTA_ATTEMPT"}
        assert set(env) - {"PWD", "SHLVL", "_"} == own


@both
@needs_linux
async def test_only_three_descriptors_and_no_ignored_signals(local, box):
    code = "import os; d = os.listdir('/proc/self/fd'); print(sorted(d)[:3], len(d))"
    result = await result_of(local, [PYTHON, "-c", code], sandbox=box)
    assert result.stdout == b"['0', '1', '2'] 4\n"  # and the one of `listdir`
    result = await result_of(local, ["grep", "SigIgn", "/proc/self/status"], sandbox=box)
    assert int(result.stdout.split()[1], 16) == 0


@both
async def test_the_files_of_a_folder_stay(local, box, tmp_path):
    (tmp_path / "in.txt").write_text("before")
    script = 'cat in.txt; echo after > out.txt; mkdir -p a/b; pwd; test -n "$HOME"'
    result = await result_of(local, [SH, "-c", script], sandbox=box, folder=tmp_path)
    where = "/work" if box else str(tmp_path.resolve())
    assert result.stdout.decode() == f"before{where}\n"
    assert (tmp_path / "out.txt").read_text() == "after\n"
    assert (tmp_path / "a" / "b").is_dir()
    assert (tmp_path / "out.txt").stat().st_uid == os.getuid()
    missing = await result_of(local, ["true"], sandbox=box, folder=tmp_path / "missing")
    assert isinstance(missing, NotADirectoryError)


@both
async def test_a_failure_is_an_error_of_the_task_with_the_end_of_the_output(local, box):
    async def handler(ctx, _inp):
        script = "echo some output; echo first >&2; echo the reason >&2; exit 3"
        await ctx.execute([SH, "-c", script], sandbox=box)

    row = await done(local, handler)
    assert (row.state, row.reason) == (State.FAILED, Reason.ERROR)
    error = row.error
    assert (error["type"], error["message"]) == ("ProgramFailed", "exit code 3; the reason")
    assert (error["exit_code"], error["stdout"]) == (3, "some output\n")
    assert error["stderr"] == "first\nthe reason\n"
    assert "ctx.execute" in error["traceback"]


@both
@pytest.mark.parametrize("name", ["no-such-program", "/no/such/program"])
async def test_a_missing_program_is_exit_code_127(local, box, name):
    result = await result_of(local, [name, "x"], sandbox=box, check=False)
    assert result.exit_code == 127
    assert name in result.stderr.decode()


@both
async def test_a_signal_is_128_and_its_number(local, box):
    result = await result_of(local, [SH, "-c", "kill -TERM $$"], sandbox=box, check=False)
    assert (result.exit_code, result.stopped_by) == (143, None)


@both
async def test_the_result_has_the_end_of_a_long_output(local, box):
    code = "import sys; print('x' * 30_000_000); print('THE END')"
    result = await result_of(local, [PYTHON, "-c", code], sandbox=box, max_output=1000)
    assert result.stdout == b"x" * 991 + b"\nTHE END\n"
    assert result.truncated


@both
async def test_a_program_that_does_not_read_and_floods_does_not_hang(local, box):
    script = "head -c 5000000 /dev/zero; head -c 5000000 /dev/zero >&2"
    result = await result_of(local, [SH, "-c", script], sandbox=box, stdin=b"y" * 5_000_000)
    assert (len(result.stdout), len(result.stderr)) == (1 << 20, 1 << 20)


@both
async def test_the_output_comes_while_the_program_runs(local, box):
    code = """
import sys, time
for part in ("one ", "č".encode()[:1], "č".encode()[1:], b"\\xff", "three"):
    sys.stdout.buffer.write(part if isinstance(part, bytes) else part.encode())
    sys.stdout.flush(); time.sleep(0.15)
print("problem", file=sys.stderr)
"""
    parts, errors, began = [], [], time.monotonic()

    async def out(text):
        parts.append((time.monotonic() - began, text))

    async def err(text):
        errors.append(text)

    argv = [PYTHON, "-c", code]
    await result_of(local, argv, sandbox=box, on_stdout=out, on_stderr=err)
    assert "".join(text for _, text in parts) == "one č\ufffdthree"
    assert "".join(errors) == "problem\n"
    assert parts[-1][0] - parts[0][0] > 0.3


@both
async def test_a_slow_receiver_gets_everything(box):
    """It can need more time than the pause after which Fronta gives up a silent pipe."""
    got = []

    async def slow(text):
        await asyncio.sleep(0.8)
        got.append(text)

    host = Host(processes.worker_id(), RUNSC or "runsc", kill_timeout_s=0.3)
    script = "echo first; sleep 0.1; echo other >&2; echo last"
    result = await Program([SH, "-c", script], box, host, on_stdout=slow).run()
    assert (result.exit_code, result.stdout, result.truncated) == (0, b"first\nlast\n", False)
    assert "".join(got) == "first\nlast\n"


@both
async def test_an_error_of_the_receiver_ends_the_program(local, box):
    async def out(text):
        raise ValueError(text)

    began = time.monotonic()
    error = await result_of(local, [SH, "-c", "echo hi; sleep 60"], sandbox=box, on_stdout=out)
    assert repr(error) == "ValueError('hi\\n')"
    assert time.monotonic() - began < 20


# ---------------------------------------------------------------------------- the end


@both
async def test_a_program_gets_a_signal_and_time_to_end(local, box):
    polite = "trap 'echo bye; exit 5' TERM; echo ready; sleep 60 & wait"
    result = await result_of(local, [SH, "-c", polite], sandbox=box, timeout_s=1, check=False)
    assert (result.exit_code, result.stdout, result.stopped_by) == (5, b"ready\nbye\n", "time")
    error = await result_of(local, [SH, "-c", polite], sandbox=box, timeout_s=1)
    assert str(error) == "stopped by its limit: time"


@both
async def test_a_program_that_ignores_the_signal_is_killed(local, box):
    began = time.monotonic()
    result = await result_of(local, HOSTILE, sandbox=box, timeout_s=0.5, check=False)
    assert (result.exit_code, result.stopped_by) == (137, "time")
    assert time.monotonic() - began >= 0.5 + FAST["kill_timeout_s"]
    if sys.platform == "linux":
        assert own_programs() == []


@both
@needs_linux
async def test_no_process_outlives_the_program(local, box):
    """Also one with its own session, with the pipes still open, and one that hides in a sandbox."""
    left = "setsid sleep 611 & sleep 611 & echo done"
    if box is not None:
        left = "setsid env -i sleep 611 & " + left
    began = time.monotonic()
    result = await result_of(local, [SH, "-c", left], sandbox=box)
    assert result.stdout == b"done\n"
    assert time.monotonic() - began < 10
    assert own_programs() == []
    names = [path.read_bytes() for path in Path("/proc").glob("[0-9]*/cmdline")]
    assert b"sleep\x00611\x00" not in names


@both
@needs_linux
async def test_a_cancel_of_the_task_ends_the_program(local, run_worker, box):
    polite = program_task("polite", [SH, "-c", "trap 'exit 0' TERM; sleep 60 & wait"], box)
    async with local, run_worker(Worker(local, [polite])):
        task_id = await local.enqueue(polite, In())
        await wait_until(lambda: _runs(task_id))
        await asyncio.sleep(0.3)
        began = time.monotonic()
        await local.cancel(task_id)
        await wait_until(lambda: _ended(local, task_id))
        assert time.monotonic() - began < FAST["grace_s"]  # nobody had to kill it
        assert (await local.get_task(task_id)).state is State.CANCELLED
        assert own_programs() == []


@needs_linux
async def test_the_outcome_waits_for_the_end_of_a_hostile_program(
    client, conn, run_worker, monkeypatch
):
    original, alive = client.store.complete, []

    async def complete(tx, completions):
        alive.extend(await asyncio.to_thread(own_programs))
        return await original(tx, completions)

    monkeypatch.setattr(client.store, "complete", complete)
    async with run_worker(Worker(client, [hostile_program])):
        task_id = await client.enqueue(hostile_program, In())
        await wait_until(lambda: _runs(task_id))
        await request_cancel(client, conn, task_id)
        await wait_until(lambda: _ended(client, task_id), timeout=30)
    assert (await client.get_task(task_id)).state is State.CANCELLED
    assert alive == []


async def test_the_handler_can_limit_a_program_itself(local):
    """A cancel of the handler alone: SIGTERM, then SIGKILL after `kill_timeout_s`."""

    async def handler(ctx, _inp):
        times = []
        for argv in ([SH, "-c", "sleep 60"], HOSTILE):
            began = time.monotonic()
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.5):
                    await ctx.execute(argv, sandbox=None)
            times.append(time.monotonic() - began)
        return times

    polite, hostile = (await done(local, handler)).result
    assert polite < FAST["kill_timeout_s"] < hostile


async def test_a_program_that_nobody_waits_for_ends_with_the_handler(local, caplog):
    async def handler(ctx, _inp):
        ctx.state = asyncio.create_task(ctx.execute([SH, "-c", "sleep 60"], sandbox=None))
        await asyncio.sleep(0.5)
        leftovers.append(ctx)

    leftovers = []
    row = await done(local, handler)
    assert row.state is State.SUCCEEDED
    assert "did not wait for the end of its program" in caplog.text
    (ctx,) = leftovers
    assert ctx.state.done()
    assert ctx.state.result
    with contextlib.suppress(Exception):
        ctx.state.result()
    for late in (ctx.execute(["true"], sandbox=None), ctx.stream("late")):
        with pytest.raises(RuntimeError, match="has ended"):
            await late


async def test_one_program_at_a_time(local):
    async def handler(ctx, _inp):
        first = asyncio.create_task(ctx.execute([SH, "-c", "sleep 0.5"], sandbox=None))
        await asyncio.sleep(0.1)
        try:
            await ctx.execute(["true"], sandbox=None)
        except RuntimeError as exc:
            await first
            await ctx.execute(["true"], sandbox=None)  # one after the other is fine
            return str(exc)

    assert "wait for its end" in (await done(local, handler)).result


async def test_a_receiver_that_ignores_its_cancel_ends_the_worker(client, settings):
    """Nothing but the exit can stop it. Its program is dead before."""
    task_id = await client.enqueue(deaf_program, In())
    env = worker_env(settings, FRONTA_ATTEMPT_TIMEOUT_S="1", FRONTA_KILL_TIMEOUT_S="0.5")
    worker = await asyncio.create_subprocess_exec(
        fronta_cli(), "worker", "tests.subworkers:deaf_worker", env=env
    )
    try:
        assert await asyncio.wait_for(worker.wait(), 30) == EXIT_FATAL
    finally:
        if worker.returncode is None:
            worker.kill()
    assert (await client.get_task(task_id)).reason is Reason.TIMEOUT
    if sys.platform == "linux":
        assert own_programs(worker_pid=worker.pid) == []


@needs_linux
@pytest.mark.parametrize("case", ["no cancel", "cancel"])
async def test_a_hostile_program_is_dead_before_its_lease_ends(
    client, settings, run_worker, monkeypatch, case
):
    """No renewal succeeds. A grace period, also one that already runs, ends with the lease."""
    patient = {"lease_s": 8.0, "heartbeat_s": 4.0, "grace_s": 20, "reaper_interval_s": 60}
    worker = Worker(Client(settings=settings.model_copy(update=patient)), [hostile_program])
    original, renewed = worker.client.store.renew, []

    async def renew(*args):
        if case == "cancel" and not renewed:  # this one brings the cancel request
            renewed.append(await original(*args))
            return renewed[0]
        raise client.store.TEMPORARY_ERRORS[0]("simulated outage")

    monkeypatch.setattr(worker.client.store, "renew", renew)
    async with run_worker(worker):
        task_id = await client.enqueue(hostile_program, In())
        await wait_until(lambda: _runs(task_id))
        handles = [processes.Pidfd.open(pid) for pid in own_programs(task_id)]
        if case == "cancel":
            await client.cancel(task_id)
        lease_until = None
        while not all(handle.has_exited() for handle in handles):
            lease_until = (await client.get_task(task_id)).lease_until or lease_until
            await asyncio.sleep(0.01)
        assert time.time() < lease_until.timestamp()


async def test_the_cleanup_of_a_lost_task_starts_no_program(
    client, settings, run_worker, monkeypatch
):
    """Another attempt can run then."""
    answers = []

    async def handler(ctx, _inp):
        try:
            await asyncio.sleep(60)
        finally:
            try:
                await ctx.execute(["true"], sandbox=None)
            except RuntimeError as exc:
                answers.append(str(exc))

    async def renew(*_args):
        raise client.store.TEMPORARY_ERRORS[0]("simulated outage")

    job, short = task("job", input=In)(handler), {"lease_s": 2.0, "heartbeat_s": 1.0}
    worker = Worker(Client(settings=settings.model_copy(update=short)), [job])
    monkeypatch.setattr(worker.client.store, "renew", renew)
    async with run_worker(worker):
        await client.enqueue(job, In())
        await wait_until(lambda: _true(answers))
    assert "the time of task" in answers[0]


@needs_linux
@needs_gvisor
async def test_a_slow_gvisor_does_not_hold_up_the_end(tmp_path):
    """SIGTERM goes through `runsc kill`. If that does not answer, the program must die in time."""
    slow = tmp_path / "runsc"
    slow.write_text(f'#!/bin/sh\ncase "$*" in *" kill "*) sleep 30;; esac\nexec {RUNSC} "$@"\n')
    slow.chmod(0o755)
    host, ends = Host(processes.worker_id(), str(slow), kill_timeout_s=30), [float("inf")]
    program = Program([SH, "-c", "sleep 60"], BOX, host, must_end=lambda: ends[0])
    running = asyncio.create_task(program.run())
    await wait_until(lambda: _measured(program))
    ends[0] = time.monotonic() + 1.5
    program.stop(time.monotonic() + 30)
    result = await asyncio.wait_for(running, 10)
    assert result.exit_code == 137
    assert time.monotonic() - ends[0] < 1


@needs_linux
@needs_gvisor
async def test_nothing_survives_a_killed_worker(client, settings):
    """No other worker has to come for it: the next attempt can run on another host."""
    ids = [await client.enqueue(long_program, In()), await client.enqueue(boxed_program, In())]
    worker = await asyncio.create_subprocess_exec(
        fronta_cli(), "worker", "tests.subworkers:program_worker", env=worker_env(settings)
    )
    try:
        for task_id in ids:
            await wait_until(lambda id=task_id: _runs(id, worker.pid), timeout=20)
        await asyncio.sleep(1)
        handles = [processes.Pidfd.open(pid) for pid in own_programs(worker_pid=worker.pid)]
        assert len(handles) > 4  # two launchers, the shell with its child, and gVisor
    finally:
        worker.kill()
        await worker.wait()

    async def gone():
        return all(handle is None or handle.has_exited() for handle in handles)

    await wait_until(gone, timeout=3)


HIDDEN = "env -i setsid sleep 600 >/dev/null 2>&1 & echo $!; "


@needs_linux
async def test_a_process_without_marks_and_parent_ends_with_the_program(local):
    """It has another session and an empty environment, and its parent ends at once."""
    result = await result_of(local, [SH, "-c", f"({HIDDEN})"], sandbox=None)
    assert result.exit_code == 0
    assert processes.Pidfd.open(int(result.stdout)) is None


@needs_linux
async def test_many_processes_end_with_the_program(local):
    script = "for i in $(seq 200); do env -i setsid sleep 600 >/dev/null 2>&1 & done; sleep 0.5"
    started = time.monotonic()
    await result_of(local, [SH, "-c", script + "; echo $!"], sandbox=None)
    assert time.monotonic() - started < 10


@needs_linux
async def test_a_process_without_marks_ends_with_a_killed_worker():
    script = f"({HIDDEN}) ; sleep 600"
    code = (
        "import asyncio, sys; from fronta import processes; from fronta.program import *\n"
        "async def show(text): print(text, end='', flush=True)\n"
        "host = Host(processes.worker_id())\n"
        "asyncio.run(Program(['/bin/sh', '-c', sys.argv[1]], None, host, on_stdout=show).run())"
    )
    worker = await asyncio.create_subprocess_exec(
        sys.executable, "-c", code, script, stdout=asyncio.subprocess.PIPE
    )
    assert worker.stdout is not None
    hidden = processes.Pidfd.open(int(await asyncio.wait_for(worker.stdout.readline(), 10)))
    assert hidden is not None
    assert not hidden.has_exited()
    worker.kill()
    await worker.wait()
    assert await hidden.wait_exit(3)
    hidden.close()


@needs_linux
async def test_the_next_worker_ends_the_programs_of_a_dead_one(client):
    marks = {"FRONTA_WORKER_ID": f"{socket.gethostname()}:999999:1", "FRONTA_PROGRAM_ID": "x"}
    orphan = await asyncio.create_subprocess_exec(SH, "-c", "sleep 600", env=marks)
    try:
        await Worker(client, [sleep_task]).run(until_idle=True)
        assert await asyncio.wait_for(orphan.wait(), 5) == -signal.SIGKILL
    finally:
        if orphan.returncode is None:
            orphan.kill()


@needs_linux
@pytest.mark.parametrize("turns", range(2, 7))
async def test_a_cancel_while_a_program_starts_takes_effect_soon(turns):
    """With several at once, `asyncio.create_subprocess_exec` waited for ever and left processes."""
    host = Host(processes.worker_id())
    starting = [
        asyncio.create_task(Program([SH, "-c", "sleep 600"], None, host).run()) for _ in range(10)
    ]
    for _ in range(turns):  # of the event loop
        await asyncio.sleep(0)
    for one in starting:
        one.cancel()
    await asyncio.wait(starting, timeout=5)
    assert [one.cancelled() for one in starting] == [True] * 10
    assert own_programs() == []


# ---------------------------------------------------------------------------- wrong use


@pytest.mark.parametrize(
    ("options", "problem"),
    [
        ({"argv": "ls -l"}, "a list of its name and arguments"),
        ({"argv": []}, "a list of its name and arguments"),
        ({"argv": ["a\0b"]}, "NUL"),
        ({"env": {"FRONTA_DSN": "x"}}, "cannot have the name 'FRONTA_DSN'"),
        ({"env": {"A=B": "x"}}, "cannot have the name"),
        ({"env": {"A": "x\0"}}, "NUL"),
        ({"timeout_s": 0}, "timeout_s must be a positive number"),
        ({"max_output": 0}, "max_output must be at least 1"),
        ({"sandbox": "gvisor"}, "sandbox must be a `fronta.Sandbox` or None"),
    ],
)
async def test_wrong_options_are_refused_before_the_start(local, options, problem):
    argv = options.pop("argv", ["true"])
    error = await result_of(local, argv, **{"sandbox": None, **options})
    assert isinstance(error, ValueError | TypeError)
    assert problem in str(error)


# ---------------------------------------------------------------------------- helpers


async def _runs(task_id, worker_pid=None):
    return len(own_programs(task_id, worker_pid=worker_pid)) > 1


async def _true(value):
    return bool(value)


async def _measured(program):
    return program.measured


async def _ended(client, task_id):
    return (await client.get_task(task_id)).finished_at is not None
