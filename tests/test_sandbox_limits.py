"""The limits and the closed doors of a sandbox, attacked from the inside by small programs."""

from __future__ import annotations

import os
import platform
import secrets
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from fronta import Client, Reason, Sandbox, Settings, State, Worker, cgroup, process_task
from tests.conftest import FAST, fronta_cli, own_sandboxes, wait_until, worker_env
from tests.workers import In, limited_program

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="process tasks require Linux")

ALLOCATE = "x = bytearray({mib} << 20); print('allocated')"
FORK = """
import os, time
count = 0
try:
    while count < {most}:
        if os.fork() == 0:
            time.sleep(1)
            os._exit(0)
        count += 1
except OSError as exc:
    print(exc.strerror)
print("started", count)
"""


async def run_code(client, run_worker, code, sandbox=None):
    """The row of a process task that has run this Python program."""
    program = process_task("program", ["/usr/bin/python3", "-c", code], input=In, sandbox=sandbox)
    async with run_worker(Worker(client, [program])):
        return await finished(client, await client.enqueue(program, In()))


async def finished(client, task_id, timeout=30):
    async def ended():
        return (await client.get_task(task_id)).finished_at is not None

    await wait_until(ended, timeout=timeout)
    return await client.get_task(task_id)


@pytest.fixture
def rlimits(monkeypatch, tmp_path):
    """A host that gives the worker no cgroup."""
    monkeypatch.setattr(cgroup, "ROOT", tmp_path)


@pytest.mark.usefixtures("rlimits")
async def test_a_process_task_without_settings_has_limits(client, run_worker, caplog):
    row = await run_code(client, run_worker, ALLOCATE.format(mib=2100))
    assert row.state is State.FAILED
    assert "MemoryError" in row.error["stderr"]
    row = await run_code(client, run_worker, FORK.format(most=400))
    assert row.result["stdout"] == "Resource temporarily unavailable\nstarted 255\n"
    cpu = "import resource; print(resource.getrlimit(resource.RLIMIT_CPU)[0])"
    assert (await run_code(client, run_worker, cpu)).result["stdout"] == "3600\n"
    assert "memory and CPU count for each process, not for the whole sandbox" in caplog.text


@pytest.mark.usefixtures("rlimits")
async def test_the_default_memory_is_enough_for_many_threads(client, run_worker):
    """Each thread reserves 72 MB of addresses and uses almost nothing of it."""
    code = """
import threading
end = threading.Event()
for _ in range(200):
    threading.Thread(target=end.wait).start()
end.set()
"""
    row = await run_code(client, run_worker, code)
    assert row.state is State.SUCCEEDED, row.error


@pytest.mark.usefixtures("rlimits")
async def test_none_takes_a_limit_away(client, run_worker):
    free = Sandbox(memory=None, max_pids=None, cpu_seconds=None)
    row = await run_code(client, run_worker, ALLOCATE.format(mib=2100), free)
    assert row.state is State.SUCCEEDED, row.error
    row = await run_code(client, run_worker, FORK.format(most=300), free)
    assert row.result["stdout"] == "started 300\n"


async def test_the_program_can_write_only_to_places_with_a_size(client, run_worker):
    """`/` and `/dev` were a tmpfs that could take half of the memory of the host."""
    code = """
for place in ("/work", "/tmp", "/dev/shm", "/", "/dev", "/usr", "/etc", "/proc", "/proc/sys"):
    written = 0
    try:
        with open(place + "/flood", "wb", buffering=0) as file:
            while written < 8 << 20:
                written += file.write(bytes(65536))
    except OSError:
        pass
    print(place, written >> 10)
"""
    row = await run_code(client, run_worker, code, Sandbox(disk=1 << 20))
    written = dict(line.split() for line in row.result["stdout"].splitlines())
    closed = dict.fromkeys(("/", "/dev", "/usr", "/etc", "/proc", "/proc/sys"), "0")
    assert written == {**dict.fromkeys(("/work", "/tmp", "/dev/shm"), "1024"), **closed}  # noqa: S108


@pytest.mark.usefixtures("rlimits")
async def test_the_error_says_that_the_cpu_time_ended(client, run_worker):
    """As far as it is known: a program can end with the same exit code."""
    row = await run_code(client, run_worker, "while True: pass", Sandbox(cpu_seconds=1))
    assert row.reason is Reason.ERROR
    probably = "exit code 152; it probably used more CPU time than cpu_seconds=1"
    assert row.error["message"] == probably
    for limits in (Sandbox(), Sandbox(cpu_seconds=None)):
        chosen = await run_code(client, run_worker, "raise SystemExit(152)", limits)
        assert chosen.error["message"] == "exit code 152"


async def test_max_seconds_replaces_the_timeout_of_the_worker(dsn, run_worker):
    client = Client(settings=Settings(dsn=dsn, **{**FAST, "attempt_timeout_s": 1.0}))
    short = process_task("short", ["/bin/sleep", "60"], input=In, sandbox=Sandbox(max_seconds=0.5))
    patient = process_task(
        "patient", ["/bin/sleep", "2"], input=In, sandbox=Sandbox(max_seconds=30)
    )
    async with client, run_worker(Worker(client, [short, patient])):
        stopped = await client.enqueue(short, In())
        ended = await client.enqueue(patient, In())
        row = await finished(client, stopped)
        assert (row.state, row.reason) == (State.FAILED, Reason.TIMEOUT)
        assert row.error["message"] == "attempt exceeded 0.5 s"
        assert (await finished(client, ended)).state is State.SUCCEEDED


async def test_the_program_sees_nothing_of_the_worker(client, run_worker, monkeypatch):
    """Not its environment, also not through process 1, and no descriptor beside stdio."""
    monkeypatch.setenv("PATH", os.environ["PATH"] + ":/worker-secret")
    monkeypatch.setenv("FRONTA_SERVER_TOKEN", "worker-secret")
    code = """
import os
for path in ("/proc/1/environ", "/proc/self/environ"):
    print("worker-secret" in open(path).read())
print(sorted(os.listdir("/proc/self/fd")), [p for p in os.listdir("/proc") if p.isdigit()])
"""
    row = await run_code(client, run_worker, code)
    assert row.result["stdout"].splitlines() == ["False"] * 2 + ["['0', '1', '2', '3'] ['1', '2']"]


async def test_the_environment_can_be_large(client, run_worker):
    """It went to bwrap through a pipe, whose size has a limit, also one for all of a user."""
    box = Sandbox(env={f"PART_{number}": "x" * 100_000 for number in range(12)})
    code = "import os; print(sum(len(os.environ[f'PART_{number}']) for number in range(12)))"
    row = await run_code(client, run_worker, code, box)
    assert row.state is State.SUCCEEDED, row.error
    assert row.result["stdout"] == "1200000\n"


async def test_the_values_of_env_are_not_in_the_process_list(client, run_worker):
    """Each user of the host can read the command line of each process."""
    key = secrets.token_hex()
    keyed = process_task(
        "keyed",
        ["/bin/sh", "-c", "echo $KEY; sleep 1"],
        input=In,
        sandbox=Sandbox(env={"KEY": key}),
    )
    seen, lines = 0, []
    async with run_worker(Worker(client, [keyed])):
        task_id = await client.enqueue(keyed, In())
        while (row := await client.get_task(task_id)).finished_at is None:
            seen += len(own_sandboxes())
            for path in Path("/proc").glob("[0-9]*/cmdline"):
                try:
                    lines.append(path.read_bytes())
                except OSError:
                    continue
    assert row.result["stdout"] == f"{key}\n"
    assert seen > 0
    assert not [line for line in lines if key.encode() in line]


@pytest.mark.skipif(platform.machine() not in {"x86_64", "aarch64"}, reason="no filter here")
async def test_no_way_to_the_host_beside_the_network(client, run_worker):
    """A network namespace does not cover vsock (the hypervisor, services of this host) and keys."""
    code = """
import ctypes, errno, platform, socket
def attempt(*args):
    try:
        with socket.socket(*args[:2]) as sock:
            sock.connect(args[2])
        return "connected"
    except OSError as exc:
        return errno.errorcode[exc.errno]
print(attempt(socket.AF_UNIX, socket.SOCK_STREAM, "\\0fronta-test-canary"))
for cid in (0, 1, 2):
    print(attempt(socket.AF_VSOCK, socket.SOCK_STREAM, (cid, 22)))
print(attempt(socket.AF_ALG, socket.SOCK_SEQPACKET, ("hash", "sha256")))
libc = ctypes.CDLL(None, use_errno=True)
keys = 248 if platform.machine() == "x86_64" else 217
for number, *args in ((keys, b"user", b"a", b"b", 1, -3), (keys + 1, b"user", b"a", 0, -3),
                      (keys + 2, 0, -3, 0), (425, 1, ctypes.create_string_buffer(256))):
    print(errno.errorcode[ctypes.get_errno()] if libc.syscall(number, *args) < 0 else "done")
"""
    with socket.socket(socket.AF_UNIX) as canary:
        canary.bind("\0fronta-test-canary")
        canary.listen()
        row = await run_code(client, run_worker, code)
    assert row.state is State.SUCCEEDED, row.error
    blocked = ["ECONNREFUSED", *["EAFNOSUPPORT"] * 4, *["ENOSYS"] * 4]
    assert row.result["stdout"].splitlines() == blocked


async def test_a_child_does_not_outlive_the_program(client, run_worker):
    code = """
import os
if os.fork() == 0:
    os.setsid()
    for fd in range(3):
        os.close(fd)
    os.execv("/bin/sleep", ["sleep", "600"])
"""
    row = await run_code(client, run_worker, code)
    assert row.state is State.SUCCEEDED
    assert own_sandboxes() == []


async def test_a_flood_of_output_takes_only_a_part_of_the_worker(client, run_worker):
    """The worker reads the output in its event loop; the flood took a whole core."""
    flood = process_task("flood", ["/bin/sh", "-c", "timeout 2 cat /dev/zero"], input=In)
    async with run_worker(Worker(client, [flood])):
        used, started = time.process_time(), time.monotonic()
        row = await finished(client, await client.enqueue(flood, In()))
        assert time.process_time() - used < 0.6 * (time.monotonic() - started)
    assert row.error["truncated"] is True


# ---------------------------------------------------------------- the limits of a whole sandbox


@pytest.fixture
async def worker_in_a_cgroup(settings, tmp_path):
    """A worker process that systemd has given a cgroup of its own; yields that cgroup."""
    scope = ["systemd-run", "--user", "--scope", "--quiet", "--property=Delegate=yes"]
    if not shutil.which(scope[0]) or subprocess.run([*scope, "true"], check=False).returncode:  # noqa: S603
        pytest.skip("no user instance of systemd that could delegate a cgroup")
    log = tmp_path / "worker.log"
    with log.open("wb") as stderr:
        proc = subprocess.Popen(  # noqa: S603  # our own CLI
            [*scope, fronta_cli(), "worker", "tests.subworkers:limited_worker"],
            env=worker_env(settings),
            cwd=Path(__file__).parent.parent,
            stderr=stderr,
        )
    try:

        async def ready():
            assert proc.poll() is None, log.read_text()
            return "listening for notifications" in log.read_text()

        await wait_until(ready, timeout=20)
        assert "sandbox limits count for the whole sandbox" in log.read_text()
        path = Path(f"/proc/{proc.pid}/cgroup").read_text().strip().removeprefix("0::/")
        yield (cgroup.ROOT / path).parent
    finally:
        proc.terminate()
        proc.wait(timeout=30)


@pytest.mark.parametrize(
    ("code", "problem"),
    [
        (
            "import os, time\nfor _ in range(3): os.fork()\nx = bytearray(40 << 20); time.sleep(3)",
            "exit code 137; it needed more memory than memory=134217728 bytes",
        ),
        (
            "import os\nfor _ in range(3): os.fork()\nwhile True: pass",
            "exit code 137; it used more CPU time than cpu_seconds=2",
        ),
        (
            "import signal\nsignal.signal(signal.SIGXCPU, signal.SIG_IGN)\nwhile True: pass",
            "exit code 137; it used more CPU time than cpu_seconds=2",
        ),
        ("raise SystemExit(152)", "exit code 152"),
        (
            FORK.format(most=100) + "raise SystemExit(3)",
            "exit code 3; it needed more processes and threads than max_pids=20",
        ),
    ],
    ids=["memory", "cpu", "cpu, deaf to SIGXCPU", "exit code", "processes"],
)
async def test_a_cgroup_limits_all_processes_together(client, worker_in_a_cgroup, code, problem):
    """Eight processes use 40 MiB and 0.3 s each: no rlimit of a single process stops them."""
    row = await finished(client, await client.enqueue(limited_program, {"code": code}))
    assert row.error["message"] == problem
    assert row.reason is Reason.ERROR
    assert not list(worker_in_a_cgroup.glob("fronta-sandbox-*"))
