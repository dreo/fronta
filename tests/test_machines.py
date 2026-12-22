"""Machines: the same promises for each provider, and what is special to one.

Docker runs here for real, with the image that Cloudflare also gets. The tests for each provider
also run against a deployed Worker, if `FRONTA_TEST_MACHINES_URL` and `FRONTA_TEST_MACHINES_TOKEN`
name one.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import random
import secrets
import shutil
import subprocess
import time

import pytest
from pydantic import BaseModel

import fronta
from fronta.machines import MAX_FILE
from fronta.machines.cloudflare import CloudflareMachines
from fronta.machines.docker import DockerMachines
from tests.conftest import REPO, wait_until

IMAGE = "fronta-test-machine"


@pytest.fixture(scope="session")
def image() -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("machines in Docker need Docker")
    command = [docker, "build", "--quiet", "--tag", IMAGE, REPO / "cloudflare"]
    built = subprocess.run(  # noqa: S603  # fixed argv
        command, capture_output=True, text=True, check=False, timeout=600
    )
    assert built.returncode == 0, built.stderr
    return IMAGE


class Keys(list):
    def new(self) -> str:
        self.append(f"t-{secrets.token_hex(6)}")
        return self[-1]


@pytest.fixture(params=["docker", "cloudflare"])
async def machines(request):
    if request.param == "docker":
        provider = DockerMachines(request.getfixturevalue("image"), name="fronta-test")
    elif url := os.environ.get("FRONTA_TEST_MACHINES_URL"):
        provider = CloudflareMachines(url, os.environ["FRONTA_TEST_MACHINES_TOKEN"])
    else:
        pytest.skip("FRONTA_TEST_MACHINES_URL is not set")
    async with provider:
        yield provider


@pytest.fixture
async def keys(machines):
    keys = Keys()
    yield keys
    await asyncio.gather(*(machines.delete(key) for key in keys))


@pytest.fixture
def key(keys) -> str:
    return keys.new()


@contextlib.asynccontextmanager
async def docker(image, **options):
    """Machines with other settings, and a key that is deleted at the end."""
    machines, key = DockerMachines(image, name="fronta-test", **options), Keys().new()
    try:
        yield machines, key
    finally:
        await machines.delete(key)


async def docker_says(*argv: str) -> str:
    process = await asyncio.create_subprocess_exec("docker", *argv, stdout=subprocess.PIPE)
    return (await process.communicate())[0].decode().strip()


# Each provider


async def test_commands_build_on_each_other(machines, key):
    assert await machines.run(key, "echo milk > list.txt; mkdir notes") == (0, "", False)
    result = await machines.run(key, "grep -r milk .; pwd; id -u; echo no >&2; exit 3")
    assert result == (3, "./list.txt:milk\n/work\n1000\nno\n", False)


async def test_output_comes_while_the_command_runs(machines, key):
    times = []

    async def on_output(text: str) -> None:
        times.append((text, time.monotonic()))

    result = await machines.run(key, "echo ä; sleep 1.5; printf ß", on_output=on_output)
    assert result.output == "ä\nß" == "".join(text for text, _ in times)
    assert times[-1][1] - times[0][1] > 1


async def test_a_character_can_come_in_two_parts(machines, key):
    seen = []

    async def on_output(text: str) -> None:
        seen.append(text)

    command = r"printf 'a\303'; sleep 0.5; printf '\244\377'"
    assert (await machines.run(key, command, on_output=on_output)).output == "aä\ufffd"
    assert "".join(seen) == "aä\ufffd"


async def test_time_limit(machines, key):
    started = time.monotonic()
    result = await machines.run(key, "echo begin; (sleep 60) ; echo end", timeout_s=1)
    assert (result.exit_code, result.output) == (124, "begin\n")
    assert time.monotonic() - started < 30
    assert (await machines.run(key, "echo works")).output == "works\n"


async def test_a_cancelled_call_stops_the_command(machines, key):
    loop = "while :; do echo x >> ticks; sleep 0.1; done"
    call = asyncio.create_task(machines.run(key, f"echo go; {loop}"))
    await wait_until(lambda: _size(machines, key, "ticks"), timeout=30)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call

    async def still():
        size = await _size(machines, key, "ticks")
        await asyncio.sleep(1)
        return size == await _size(machines, key, "ticks")

    await wait_until(still, timeout=30)


async def _size(machines, key, path) -> int:
    result = await machines.run(key, f"cat {path} 2>/dev/null | wc -c")
    return int(result.output)


async def test_an_error_of_on_output_stops_the_command(machines, key):
    async def on_output(_: str) -> None:
        raise LookupError("the browser has gone")

    with pytest.raises(LookupError, match="browser"):
        await machines.run(key, "echo x; sleep 100", on_output=on_output)
    assert (await machines.run(key, "echo works")).output == "works\n"


async def test_an_error_of_a_slow_on_output_stops_the_command(machines, key):
    """The output of the command is waiting when the error comes."""

    async def on_output(_: str) -> None:
        await asyncio.sleep(2)
        raise LookupError("the browser has gone")

    with pytest.raises(LookupError, match="browser"):
        async with asyncio.timeout(30):
            await machines.run(key, "yes", on_output=on_output)

    async def ended():
        command = "cat /proc/[0-9]*/cmdline 2>/dev/null | tr '\\0' '\\n' | grep -c '^ye[s]$'"
        return (await machines.run(key, command)).output == "0\n"

    await wait_until(ended, timeout=30)


async def test_output_has_a_limit(machines, key):
    result = await machines.run(key, "head -c 5000000 /dev/zero | tr '\\0' x", max_output=1000)
    assert result == (0, "x" * 1000, True)
    assert await machines.run(key, "printf 1234567", max_output=7) == (0, "1234567", False)


async def test_a_slow_reader_gets_all_output(machines, key):
    """The command has ended long before its output is read."""
    calls = 0

    async def on_output(_: str) -> None:
        nonlocal calls
        calls += 1
        if calls <= 2:
            await asyncio.sleep(3)

    size = 20_000_000
    command = f"head -c {size} /dev/zero | tr '\\0' x"
    result = await machines.run(key, command, max_output=2 * size, on_output=on_output)
    assert (result.exit_code, len(result.output), result.truncated) == (0, size, False)


async def test_a_command_right_after_a_flood(machines, key):
    flood = "trap '' TERM PIPE; while :; do head -c 1000000 /dev/zero 2>/dev/null; done"
    async with asyncio.timeout(60):
        result = await machines.run(key, flood, timeout_s=3, max_output=1000)
        assert (result.exit_code, len(result.output), result.truncated) == (137, 1000, True)
        for _ in range(3):
            assert (await machines.run(key, "echo works")).output == "works\n"


async def test_files(machines, key):
    data = secrets.token_bytes(3 << 20)
    path = 'a new/folder/-it\'s "big".bin'
    await machines.write(key, path, data)
    assert await machines.read(key, path) == data
    await machines.write(key, path, b"")
    assert await machines.read(key, f"/work/{path}") == b""
    with pytest.raises(fronta.MachineError, match="No such file"):
        await machines.read(key, "missing")
    with pytest.raises(fronta.MachineError, match="is not written"):
        await machines.write(key, "/proc/x", b"1")


async def test_a_write_touches_no_other_file(machines, key):
    await machines.write(key, "report.part", b"mine")
    versions = [secrets.token_bytes(300_000) for _ in range(6)]
    await asyncio.gather(*(machines.write(key, "report", data) for data in versions))
    assert await machines.read(key, "report") in versions
    assert await machines.read(key, "report.part") == b"mine"
    await machines.run(key, "mkdir folder")
    with pytest.raises(fronta.MachineError, match="is not written"):
        await machines.write(key, "folder", b"x")
    assert (await machines.run(key, "ls -A . folder")).output.split() == [
        *(".:", "folder", "report", "report.part", "folder:")
    ]


async def test_stdin(machines, key):
    assert (await machines.run(key, "wc -c", stdin=b"12345")).output.strip() == "5"
    # It does not read it.
    assert (await machines.run(key, "echo ok", stdin=b"x" * (2 << 20))).output == "ok\n"


async def test_a_program_goes_on_in_the_background(machines, key):
    started = time.monotonic()
    await machines.run(key, "python3 -m http.server 8000 & sleep 1", timeout_s=100)
    assert time.monotonic() - started < 40
    result = await machines.run(key, "echo hi > x; curl -s --retry 5 localhost:8000/x")
    assert result.output.endswith("hi\n")


async def test_a_program_in_the_background_that_writes_does_not_hold_the_call(machines, key):
    async with asyncio.timeout(60):
        result = await machines.run(key, "(while :; do echo x; sleep 0.2; done) & echo started")
        assert result.exit_code == 0
        assert "started" in result.output
        left = "setsid sh -c 'while :; do echo x; sleep 0.2; done' & sleep 30"
        assert (await machines.run(key, left, timeout_s=2)).exit_code in {124, 137}


async def test_machines_do_not_see_each_other(machines, keys):
    one, two = keys.new(), keys.new()
    await machines.run(one, "echo secret > secret.txt")
    find = "find / -name secret.txt -not -path '/proc/*' 2>/dev/null; ls -A /work"
    assert (await machines.run(two, find)).output == ""


async def test_no_network_by_default(machines, key):
    curl = "curl -s -m 5 -o /dev/null https://example.com || echo no; curl -s -m 5 http://1.1.1.1"
    result = await machines.run(key, f"{curl} || echo no")
    assert result.output == "no\nno\n"


async def test_first_commands_at_the_same_time(machines, keys):
    """They share one machine."""
    key = keys.new()
    results = await asyncio.gather(*(machines.run(key, f"echo {n} >> all") for n in range(8)))
    assert {result.exit_code for result in results} == {0}
    assert (await machines.run(key, "sort all | tr -d '\\n'")).output == "01234567"


async def test_delete(machines, key):
    await machines.delete(key)  # there is no machine yet
    await machines.run(key, "echo milk > list.txt")
    await machines.delete(key)
    await machines.delete(key)
    assert (await machines.run(key, "ls -A")).output == ""


async def test_wrong_use(machines):
    for key in ("", "a/b", "../x", "-x", "x" * 101, "a b", "ä"):
        with pytest.raises(fronta.InvalidInput):
            await machines.run(key, "true")
        with pytest.raises(fronta.InvalidInput):
            await machines.delete(key)
    for options in ({"timeout_s": 0}, {"max_output": 0}, {"stdin": bytes(MAX_FILE + 1)}):
        with pytest.raises(fronta.InvalidInput):
            await machines.run("x", "true", **options)


# Docker


async def test_an_idle_container_ends_and_the_files_stay(image):
    async with docker(image, idle_s=2) as (machines, key):
        await machines.run(key, "echo milk > list.txt; touch /tmp/mark", timeout_s=1)

        async def ended():
            return not await docker_says("ps", "-aq", "--filter", f"name=fronta-test.{key}")

        await wait_until(ended, timeout=40)
        result = await machines.run(key, "cat list.txt; ls /tmp")
        assert result.output == "milk\n"


async def test_a_container_does_not_end_during_a_command(image):
    async with docker(image, idle_s=1) as (machines, key):
        assert await machines.run(key, "sleep 8; echo end") == (0, "end\n", False)


async def test_commands_while_the_container_ends(image):
    """Each command runs exactly once, also if the container is about to end."""

    async def one_chat() -> None:
        async with docker(image, idle_s=1) as (machines, key):
            for n in range(4):
                result = await machines.run(key, f"echo {n} >> all", timeout_s=1)
                assert result == (0, "", False)
                await asyncio.sleep(random.uniform(1.5, 4.5))  # noqa: S311
            assert (await machines.run(key, "tr -d '\\n' < all")).output == "0123"

    await asyncio.gather(*(one_chat() for _ in range(5)))


async def test_after_an_interrupted_start(image):
    """`docker run` was stopped after it created the container."""
    async with docker(image) as (machines, key):
        name = f"{machines.name}.{key}"
        volume = f"--volume={name}:/work"
        await docker_says("create", "--rm", f"--name={name}", volume, *machines._start)
        assert (await machines.run(key, "echo works")).output == "works\n"


async def test_a_cancelled_start_does_not_block_the_key(image):
    async with docker(image) as (machines, key):
        for delay in (0.05, 0.15, 0.3, 0.5):
            call = asyncio.create_task(machines.run(key, "true"))
            await asyncio.sleep(delay)
            call.cancel()
            await asyncio.wait({call})
            assert (await machines.run(key, "echo works")).output == "works\n"
            await machines.delete(key)


async def test_what_docker_refuses(image, monkeypatch):
    async with docker(image, options=["--runtime=unknown"]) as (machines, key):
        with pytest.raises(fronta.MachineError, match="unknown"):
            await machines.run(key, "true")
    monkeypatch.setenv("PATH", "/nowhere")
    with pytest.raises(fronta.MachineError, match="need the program `docker`"):
        await DockerMachines(image).run("x", "true")


# Cloudflare, without a Worker


@contextlib.asynccontextmanager
async def worker_that_says(answer: bytes):
    """An HTTP server that gives one answer and closes the connection."""

    async def handle(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(answer)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        async with CloudflareMachines(f"http://127.0.0.1:{port}", "secret") as machines:
            yield machines


OK = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n"


def chunk(text: bytes) -> bytes:
    return b"%x\r\n%s\r\n" % (len(text), text)


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (b"HTTP/1.1 401 No\r\ncontent-length: 11\r\n\r\nwrong token", "401: wrong token"),
        (OK + chunk(b'{"output":"YQ=="}\n'), "can have run"),  # the connection was lost
        (OK + chunk(b'{"output":"YQ=="}\n') + b"0\r\n\r\n", "ended before the command"),
        (OK + chunk(b'{"error":"no space"}\n') + b"0\r\n\r\n", "no space"),
        (OK + chunk(b"<html>\n") + b"0\r\n\r\n", "can have run"),
    ],
)
async def test_an_answer_without_a_result(answer, message):
    async with worker_that_says(answer) as machines:
        with pytest.raises(fronta.MachineError, match=message):
            await machines.run("x", "true")


async def test_no_worker():
    async with CloudflareMachines("http://127.0.0.1:9", "secret") as machines:
        with pytest.raises(fronta.MachineError):
            await machines.run("x", "true")
        with pytest.raises(fronta.MachineError):
            await machines.delete("x")
    with pytest.raises(RuntimeError, match="open the machines first"):
        await machines.run("x", "true")


# With the queue


class Chat(BaseModel):
    id: str


async def test_the_machine_goes_with_the_chat(image, client):
    """Its delete commits, or not, with the transaction of the application."""
    async with docker(image) as (machines, key):

        @fronta.task("delete_machine", input=Chat)
        async def delete_machine(_: fronta.Context, chat: Chat) -> None:
            await machines.delete(chat.id)

        await machines.run(key, "echo milk > list.txt")

        async def delete_chat(*, fail: bool) -> None:
            async with client.transaction() as tx:
                await tx.enqueue(delete_machine, Chat(id=key), retries=9)
                if fail:
                    raise LookupError

        with pytest.raises(LookupError):
            await delete_chat(fail=True)
        await fronta.Worker(client, [delete_machine]).run(until_idle=True)
        assert (await machines.run(key, "cat list.txt")).output == "milk\n"
        await delete_chat(fail=False)
        await fronta.Worker(client, [delete_machine]).run(until_idle=True)
        assert not await docker_says("volume", "ls", "-q", "--filter", f"name=fronta-test.{key}")
