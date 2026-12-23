"""The boundary and the limits of a sandbox: hostile programs try to get out or to take too much."""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest

from fronta import Client, Sandbox, SandboxError, Settings, State, Worker, processes
from fronta.program import Host, Program
from tests.conftest import FAST, RUNSC, needs_gvisor, own_programs
from tests.workers import In, program_task, sleep_task

pytestmark = needs_gvisor

SH, PYTHON = "/bin/sh", "/usr/bin/python3"
MIB = 1 << 20


async def run(argv, sandbox=None, **options):
    """Without a worker: what is tested here does not depend on it."""
    host = Host(processes.worker_id(), RUNSC or "runsc", kill_timeout_s=2)
    program = Program(argv, sandbox or Sandbox(), host, **options)
    return await asyncio.wait_for(program.run(), 40)


async def python(code, sandbox=None, **options):
    return await run([PYTHON, "-c", code], sandbox, **options)


# ---------------------------------------------------------------------------- the boundary


async def test_the_program_has_its_own_kernel_and_no_host(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("password")
    home = Path.home()
    code = f"""
import os
def attempt(what, *args):
    try: return what(*args)
    except OSError as exc: return exc.strerror
print(attempt(open, {str(secret)!r}))
print(attempt(os.listdir, {str(home)!r}))
print(attempt(open, "/etc/shadow"), attempt(open, "/etc/hostname"))
print(attempt(os.mkdir, "/usr/x"), attempt(os.mkdir, "/x"))
print(os.uname().nodename, len([p for p in os.listdir("/proc") if p.isdigit()]))
print(sorted(set(os.listdir("/")) - {{"bin", "sbin", "lib", "lib64", "lib32", "libx32"}}))
print(attempt(os.listdir, "/run"))
print("Starting gVisor" in os.popen("dmesg").read())
"""
    result = await python(code)
    gone = "No such file or directory"
    lines = result.stdout.decode().splitlines()
    assert lines[:3] == [gone, gone, f"{gone} {gone}"], result
    assert set(lines[3].replace(" file system", "").split()) == {"Read-only"}
    assert lines[4] == "sandbox 1"
    assert lines[5] == str(sorted(["dev", "etc", "proc", "sys", "tmp", "usr", "work"]))
    assert lines[6:] == [gone, "True"]


async def test_the_program_cannot_change_the_files_that_it_reads(tmp_path):
    readable = tmp_path / "data"
    readable.mkdir()
    (readable / "a").write_text("before")
    box = Sandbox(files=(*Sandbox().files, str(readable)))
    script = f"cat {readable}/a; echo x > {readable}/a; rm {readable}/a; touch {readable}/b"
    result = await run([SH, "-c", script], box)
    assert result.stdout == b"before"
    assert result.stderr.count(b"Read-only file system") == 3
    assert [p.name for p in readable.iterdir()] == ["a"]


async def test_a_link_in_the_folder_does_not_open_the_host(tmp_path):
    folder, secret = tmp_path / "folder", tmp_path / "secret"
    folder.mkdir()
    secret.write_text("password")
    (folder / "link").symlink_to(secret)
    (folder / "up").symlink_to("..")
    script = "cat link; cat up/secret; ls up; ln -s /etc/shadow new; cat new"
    result = await run([SH, "-c", script], folder=folder)
    assert b"password" not in result.stdout
    assert b"secret" not in result.stdout


async def test_the_values_of_env_are_not_in_the_process_list():
    marker = f"value-{os.getpid()}"
    task = asyncio.create_task(run([SH, "-c", "sleep 2"], env={"KEY": marker}))
    seen = []
    while not task.done():
        for path in Path("/proc").glob("[0-9]*/cmdline"):
            try:
                seen.append(marker.encode() in path.read_bytes())
            except OSError:
                continue
        await asyncio.sleep(0.2)
    assert (await task).exit_code == 0
    assert seen
    assert not any(seen)


async def test_programs_do_not_see_each_other():
    script = "sleep 1; ls /proc | grep -c '^[0-9]'; ls -A /work /tmp /dev/shm; touch /tmp/x /work/x"
    results = await asyncio.gather(*(run([SH, "-c", script]) for _ in range(4)))
    alone = b"4\n/dev/shm:\n\n/tmp:\n\n/work:\n"  # the shell, `ls` and `grep`; and `ls` again
    assert {r.stdout[1:] for r in results} == {alone[1:]}
    assert len({r.stdout for r in results}) == 1


# ---------------------------------------------------------------------------- the limits


async def test_memory_counts_for_all_processes_together():
    code = """
import os, time
for _ in range(3): os.fork()  # 8 processes
data = bytearray(os.urandom(1) * (60 << 20))
time.sleep(10)
"""
    began = time.monotonic()
    result = await python(code, Sandbox(memory=300 * MIB))
    assert (result.exit_code, result.stopped_by) == (137, "memory")
    assert time.monotonic() - began < 8
    assert (await python("bytearray(200 << 20)", Sandbox(memory=300 * MIB))).exit_code == 0


async def test_files_in_the_memory_count_and_have_a_size():
    script = "head -c 100M /dev/zero > $0; stat -c %s $0"
    for path in ("/tmp/x", "/work/x", "/dev/shm/x"):  # noqa: S108
        result = await run([SH, "-c", script, path], Sandbox(disk=20 * MIB))
        assert b"No space left" in result.stderr
        assert int(result.stdout) <= 20 * MIB
    result = await run([SH, "-c", script + "; sleep 5", "/tmp/x"], Sandbox(memory=80 * MIB))  # noqa: S108
    assert result.stopped_by == "memory"


async def test_the_processor_time_counts_for_all_processes_together():
    code = "import os\nfor _ in range(2): os.fork()\nwhile True: pass"
    began = time.monotonic()
    result = await python(code, Sandbox(cpu_seconds=2))
    assert result.stopped_by == "cpu"
    assert time.monotonic() - began < 15


async def test_a_fork_bomb_ends_and_ordinary_programs_have_room():
    code = "import os\nwhile True:\n    try: os.fork()\n    except OSError: pass"
    result = await python(code, Sandbox(max_processes=50), timeout_s=20)
    assert result.stopped_by in ("processes", "time")
    code = """
import subprocess, threading, time
some = [subprocess.Popen(["sleep", "1"]) for _ in range(40)]
threads = [threading.Thread(target=time.sleep, args=(1,)) for _ in range(100)]
for t in threads: t.start()
print(sum(p.wait() for p in some))
"""
    result = await python(code, Sandbox(max_processes=50))
    assert (result.exit_code, result.stdout) == (0, b"0\n"), result


async def test_none_takes_a_limit_away():
    box = Sandbox(memory=None, cpu_seconds=None, max_processes=None)
    assert (await python("bytearray(100 << 20)", box)).exit_code == 0


async def test_many_at_once():
    """More than the processor can start at the same time."""
    results = await asyncio.gather(*(run([SH, "-c", f"echo {n}"]) for n in range(24)))
    assert [int(r.stdout) for r in results] == list(range(24))
    assert own_programs() == []


# ---------------------------------------------------------------------------- the start


async def test_a_worker_does_not_start_if_a_sandbox_does_not_work(sqlite_dsn, tmp_path):
    broken = tmp_path / "runsc"
    broken.write_text("#!/bin/sh\necho nonsense >&2; exit 128\n")
    broken.chmod(0o755)
    for path, box, problem in (
        ("/no/runsc", Sandbox(), "there is no program '/no/runsc': install it"),
        (str(broken), Sandbox(), "the sandbox does not work here.*nonsense"),
        (RUNSC, Sandbox(files=["/usr", "/no/file"]), "needs '/no/file'"),
        (RUNSC, Sandbox(memory=MIB), "stopped_by='memory'"),
    ):
        async with Client(settings=Settings(dsn=sqlite_dsn, **FAST, runsc_path=path)) as client:
            with pytest.raises(SandboxError, match=problem):
                await Worker(client, [sleep_task], sandboxes=[box]).run()


async def test_a_task_hears_of_a_sandbox_that_does_not_work(sqlite_dsn):
    job = program_task("job", ["true"], Sandbox())
    async with Client(settings=Settings(dsn=sqlite_dsn, **FAST, runsc_path="/no/runsc")) as client:
        task_id = await client.enqueue(job, In())
        await Worker(client, [job]).run(until_idle=True)
        row = await client.get_task(task_id)
    assert (row.state, row.error["type"]) == (State.FAILED, "SandboxError")
    assert "FRONTA_RUNSC_PATH" in row.error["message"]


async def test_a_long_path_of_the_temporary_directory(tmp_path, monkeypatch):
    """The socket of the proxy is in it, and the address of a socket has at most 108 characters."""
    long = tmp_path / ("x" * 100) / ("y" * 100)
    long.mkdir(parents=True)
    monkeypatch.setattr("tempfile.tempdir", str(long))
    result = await run([SH, "-c", "echo $HTTPS_PROXY"], Sandbox(network=["a.test:443"]))
    assert result.stdout == b"http://127.0.0.1:3128\n"
    assert list(long.iterdir()) == []


@pytest.mark.parametrize(
    ("options", "problem"),
    [
        ({"files": "/usr"}, "a list of paths"),
        ({"files": ["usr"]}, "absolute paths"),
        ({"files": ["/usr/../etc"]}, "absolute paths"),
        ({"files": ["/"]}, "the sandbox has its own"),
        ({"files": ["/proc/1"]}, "the sandbox has its own"),
        ({"memory": 0}, "memory must be positive"),
        ({"cpu_seconds": -1}, "cpu_seconds must be positive"),
        ({"max_processes": 0}, "max_processes must be positive"),
        ({"disk": None}, "disk must be positive"),
    ],
)
def test_wrong_options_are_refused_at_once(options, problem):
    with pytest.raises(ValueError, match=problem):
        Sandbox(**options)
