"""The network of a sandbox: programs inside try to reach local servers that they may not reach.

Names need a name server, so `names` puts test names in front of the real resolver. All the rest is
real: the worker, the sandbox, the proxy and the servers.
"""

from __future__ import annotations

import asyncio
import json
import socket
import sys
import threading
import time
from pathlib import Path

import pytest
import pytest_asyncio

from fronta import Client, Reason, Sandbox, Settings, State, Worker, process_task, proxy, sandbox
from tests.conftest import FAST, own_sandboxes, wait_until
from tests.workers import In

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="process tasks require Linux")

PUBLIC = "93.184.215.14"

ASK = """
import socket
def ask(request):
    with socket.create_connection(("127.0.0.1", 3128), 5) as sock:
        sock.sendall(request.encode("latin-1"))
        sock.shutdown(socket.SHUT_WR)
        answer = b""
        while data := sock.recv(65536):
            answer += data
    return answer.decode("latin-1")
def status(request):
    return ask(request).split(" ")[1]
"""


class Web:
    """A local HTTP server that remembers its requests."""

    def __init__(self) -> None:
        self.requests: list[str] = []
        self.open = self.most = 0
        self.redirect = ""
        self.answer = b""
        """If set: this answer to each request, on a connection that stays open."""
        self.released = asyncio.Event()

    async def serve(self, reader, writer):
        self.open += 1
        self.most = max(self.most, self.open)
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            self.requests.append(head)
            while self.answer:
                writer.write(self.answer)
                self.requests.append((await reader.readuntil(b"\r\n\r\n")).decode())
            if head.startswith("GET /wait"):
                await reader.read()  # until the other side ends
            if head.startswith("GET /hold"):
                await self.released.wait()
            status, extra = "200 OK", ""
            if self.redirect:
                status, extra = "302 Found", f"Location: {self.redirect}\r\n"
            writer.write(f"HTTP/1.1 {status}\r\n{extra}Content-Length: 5\r\n\r\nhello".encode())
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.open -= 1
            writer.close()

    async def start(self, host):
        server = await asyncio.start_server(self.serve, host, 0)
        self.port = server.sockets[0].getsockname()[1]
        self.address = f"{host}:{self.port}"
        return server


@pytest_asyncio.fixture
async def web():
    server = Web()
    async with await server.start("127.0.0.1"):
        yield server
        server.released.set()


@pytest_asyncio.fixture
async def other():
    """The server that no sandbox of these tests may reach."""
    server = Web()
    async with await server.start("127.0.0.2"):
        yield server
    assert server.requests == []


@pytest.fixture
def names(monkeypatch):
    """Answers of the name server: one list of addresses for each question, the last one stays."""
    answers: dict[str, list[list[str]]] = {}
    real, asked = socket.getaddrinfo, []

    def getaddrinfo(host, port, *args, **kwargs):
        name = host.removesuffix(".") if isinstance(host, str) else host
        if name not in answers:
            return real(host, port, *args, **kwargs)
        asked.append(name)
        addresses = answers[name][min(asked.count(name), len(answers[name])) - 1]
        return [(None, None, None, "", (address, port)) for address in addresses]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    answers["asked"] = asked
    return answers


@pytest.fixture
def web_is_public(monkeypatch):
    """The address of `web` counts as a public one; `other` stays a local one."""
    monkeypatch.setattr(proxy, "_is_public", lambda address: address == "127.0.0.1")


def program(code, network, **kwargs):
    argv = ["/usr/bin/python3", "-c", code]
    return process_task("program", argv, input=In, sandbox=Sandbox(network=network, **kwargs))


async def run_code(client, run_worker, code, network, timeout=30):
    task = program(code, network)
    async with run_worker(Worker(client, [task])):
        task_id = await client.enqueue(task, In())

        async def ended():
            return (await client.get_task(task_id)).finished_at is not None

        await wait_until(ended, timeout=timeout)
    return await client.get_task(task_id)


def fetch(url):
    """What an ordinary program does: it takes the proxy from its environment."""
    return f"""
import urllib.request
print(urllib.request.urlopen({url!r}, timeout=5).read().decode())
"""


# -------------------------------------------------------------------------------- allowed


@pytest.mark.usefixtures("web_is_public")
async def test_an_ordinary_program_reaches_a_listed_host(client, run_worker, web, names):
    names["api.test"] = [["127.0.0.1"]]
    code = fetch(f"http://api.test:{web.port}/path?x=1")
    row = await run_code(client, run_worker, code, [f"api.test:{web.port}"])
    assert row.state is State.SUCCEEDED, row.error
    assert row.result["stdout"] == "hello\n"
    (request,) = web.requests
    assert request.startswith("GET /path?x=1 HTTP/1.1\r\n")
    assert f"\r\nHost: api.test:{web.port}\r\n" in request


async def test_a_tunnel_reaches_a_listed_address(client, run_worker, web):
    code = f"""
import http.client
connection = http.client.HTTPConnection("127.0.0.1", 3128, timeout=5)
connection.set_tunnel("127.0.0.1", {web.port})
connection.request("GET", "/tunnel")
print(connection.getresponse().read().decode())
"""
    row = await run_code(client, run_worker, code, [web.address])
    assert row.state is State.SUCCEEDED, row.error
    assert row.result["stdout"] == "hello\n"


async def test_a_name_reaches_a_private_address_only_if_the_address_is_listed(
    client, run_worker, web, names
):
    """HTTPS inside a company needs the name for its certificate."""
    names["intern.test"] = [["127.0.0.1"]]
    target, code = f"intern.test:{web.port}", fetch(f"http://intern.test:{web.port}/")
    row = await run_code(client, run_worker, code, [target])
    assert row.state is State.FAILED
    assert row.error["message"] == (
        f"exit code 1; {target} is at 127.0.0.1, a private or local address; only"
        f" '{web.address}' on the network list opens it"
    )
    assert web.requests == []
    row = await run_code(client, run_worker, code, [target, web.address])
    assert row.state is State.SUCCEEDED, row.error


async def test_full_gives_the_network_of_the_host(client, run_worker, web):
    row = await run_code(client, run_worker, fetch(f"http://{web.address}/"), "full")
    assert row.state is State.SUCCEEDED, row.error


# -------------------------------------------------------------------------------- refused


async def test_the_error_of_the_task_names_the_refused_host(client, run_worker, web, other):
    code = fetch(f"http://{other.address}/")
    row = await run_code(client, run_worker, code, [web.address])
    assert (row.state, row.reason) == (State.FAILED, Reason.ERROR)
    assert row.error["message"] == f"exit code 1; {other.address} is not on the network list"
    assert "HTTP Error 403" in row.error["stderr"]


async def test_the_error_after_a_timeout_has_a_limit_too(dsn, run_worker):
    client = Client(settings=Settings(dsn=dsn, **{**FAST, "error_cap": 1024}))
    code = f"""{ASK}
for number in range(8):
    status(f"CONNECT {{number}}.{"x" * 50}.{"y" * 50}.{"z" * 50}.test:1 HTTP/1.1\\r\\n\\r\\n")
import time; time.sleep(60)
"""
    task = program(code, ["a.test:1"], max_seconds=1)
    async with client:
        async with run_worker(Worker(client, [task])):
            task_id = await client.enqueue(task, In())

            async def ended():
                return (await client.get_task(task_id)).finished_at is not None

            await wait_until(ended)
        row = await client.get_task(task_id)
    assert row.error["message"].startswith("attempt exceeded 1 s; 0.xxx")
    assert len(json.dumps(row.error)) <= 1024


async def test_a_redirect_opens_no_other_host(client, run_worker, web, other):
    web.redirect = f"http://{other.address}/"
    row = await run_code(client, run_worker, fetch(f"http://{web.address}/"), [web.address])
    assert row.error["message"] == f"exit code 1; {other.address} is not on the network list"


@pytest.mark.parametrize("network", [None, ["example.com:443"]])
async def test_a_program_that_ignores_the_proxy_has_no_network(
    client, run_worker, web, other, network
):
    code = f"""
import os, socket
def attempt(kind, *address):
    try:
        with socket.socket(socket.AF_INET6 if ":" in address[0] else socket.AF_INET, kind) as sock:
            sock.settimeout(2)
            sock.connect(address)
        return "connected"
    except OSError as exc:
        return exc.strerror
tcp, udp = socket.SOCK_STREAM, socket.SOCK_DGRAM
print(attempt(tcp, "127.0.0.1", {web.port}), attempt(tcp, "127.0.0.2", {other.port}))
print(attempt(tcp, "{PUBLIC}", 443), attempt(udp, "1.1.1.1", 53), attempt(tcp, "2606:4700::1", 443))
print(attempt(tcp, "127.0.0.1", 3128), "HTTPS_PROXY" in os.environ, "https_proxy" in os.environ)
"""
    row = await run_code(client, run_worker, code, network)
    proxied = "connected True True" if network else "Connection refused False False"
    unreachable = " ".join(["Network is unreachable"] * 3)
    expected = ["Connection refused Connection refused", unreachable, proxied]
    assert row.result["stdout"].splitlines() == expected
    assert web.requests == []


@pytest.mark.usefixtures("web_is_public")
async def test_only_exactly_the_listed_targets_open(client, run_worker, web, names):
    """Port, suffix, prefix, and other ways to write an address."""
    port = web.port
    hosts = {
        "a.good.test": "200", "a.b.good.test": "200", "A.Good.Test.": "200", "127.0.0.1": "200",
        "good.test": "403", "evilgood.test": "403", "a.good.test.evil.test": "403",
        "127.0.0.2": "403",
        "0.0.0.0": "403",  # noqa: S104  # a target, not a bind
        "[::ffff:127.0.0.1]": "403", "[::1]": "403",
        "*.good.test": "400", "2130706433": "400", "0x7f000001": "400", "0177.0.0.1": "400",
        "127.1": "400", f"127.0.0.1:{port}@127.0.0.2": "400", "": "400", "a" * 64 + ".test": "400",
        "a.good.test:80": "400", "a.good.test\x00.evil.test": "400",
    }  # fmt: skip
    for name in ("a.good.test", "a.b.good.test", "A.Good.Test", "good.test", "evilgood.test"):
        names[name.lower()] = [["127.0.0.1"]]
    code = f"""{ASK}
for host in {list(hosts)!r}:
    print(status(f"CONNECT {{host}}:{port} HTTP/1.1\\r\\n\\r\\n"))
for port in (80, {port + 1}, 0, 65536 + {port}, "", "x"):
    print(status(f"CONNECT a.good.test:{{port}} HTTP/1.1\\r\\n\\r\\n"))
"""
    network = [f"*.good.test:{port}", web.address]
    row = await run_code(client, run_worker, code, network)
    answers = row.result["stdout"].split()
    assert dict(zip(hosts, answers, strict=False)) == hosts
    assert answers[len(hosts) :] == ["403", "403", "400", "400", "400", "400"]


async def test_special_addresses_behind_a_listed_name_stay_closed(client, run_worker, names):
    """Private, link-local, shared, mapped and translated addresses; and this host from outside."""
    own = []
    with socket.socket(socket.AF_INET6, socket.SOCK_DGRAM) as route:
        try:
            route.connect(("2606:4700::1", 443))
            own.append(route.getsockname()[0])  # a public address of this host, if it has one
        except OSError:
            pass
    addresses = [
        "0.0.0.0",  # noqa: S104  # a target, not a bind
        "127.0.0.1", "127.8.8.8", "10.0.0.1", "172.16.0.1", "192.168.0.1",
        "169.254.169.254", "100.100.100.200", "224.0.0.1", "240.0.0.1", "255.255.255.255",
        "::", "::1", "::127.0.0.1", "::ffff:127.0.0.1", "::ffff:169.254.169.254", "fe80::1",
        "fd00:ec2::254", "fec0::1", "ff02::1", "64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe",
        "2002:7f00:1::1", "2001:0:7f00:1::", *own,
    ]  # fmt: skip
    for number, address in enumerate(addresses):
        names[f"n{number}.test"] = [[address]]
    code = f"""{ASK}
for number in range({len(addresses)}):
    print(status(f"CONNECT n{{number}}.test:443 HTTP/1.1\\r\\n\\r\\n"))
"""
    row = await run_code(client, run_worker, code, ["*.test:443"])
    answers = dict(zip(addresses, row.result["stdout"].split(), strict=True))
    assert answers == dict.fromkeys(addresses, "403")


@pytest.mark.usefixtures("web_is_public", "other")
async def test_a_name_that_changes_its_address_gains_nothing(client, run_worker, web, names):
    """The worker connects to the address that it has checked, without a second question."""
    names["rebind.test"] = [["127.0.0.1"], ["127.0.0.2"]]
    names["mixed.test"] = [["127.0.0.2", "127.0.0.1"]]
    code = f"""{ASK}
print(status("GET http://rebind.test:{web.port}/ HTTP/1.1\\r\\n\\r\\n"))
print(status("GET http://rebind.test:{web.port}/ HTTP/1.1\\r\\n\\r\\n"))
print(status("GET http://mixed.test:{web.port}/ HTTP/1.1\\r\\n\\r\\n"))
"""
    targets = [f"rebind.test:{web.port}", f"mixed.test:{web.port}"]
    row = await run_code(client, run_worker, code, targets)
    assert row.result["stdout"].split() == ["200", "403", "200"]
    assert names["asked"] == ["rebind.test", "rebind.test", "mixed.test"]
    assert len(web.requests) == 2


async def test_hostile_requests_reach_only_the_checked_target(client, run_worker, web, other):
    good, bad = web.address, other.address
    requests = {
        # The target decides, not the Host header or a second request on the connection.
        f"GET http://{good}/1 HTTP/1.1\r\nHost: {bad}\r\nHOST: {bad}\r\n\r\n": "200",
        f"GET http://{good}/2 HTTP/1.1\r\n\r\nGET http://{bad}/ HTTP/1.1\r\n\r\n": "200",
        f"GET http://{good}/3 HTTP/1.1\r\nProxy-Authorization: x\r\nConnection: a\r\n\r\n": "200",
        f"GET http://{good}?@{bad}/ HTTP/1.1\r\n\r\n": "200",
        f"GET http://{good}/ HTTP/1.1\r\nHost : {bad}\r\n\r\n": "400",
        f"GET http://{good}/ HTTP/1.1\r\nHost: {bad}\n\n": "400",
        f"GET http://{good}/ HTTP/1.1\r\nX: 1\r\n Host: {bad}\r\n\r\n": "400",
        f"GET http://{good}/ HTTP/1.1\r\nX: 1\nHost: {bad}\r\n\r\n": "400",
        f"GET http://{good}@{bad}/ HTTP/1.1\r\n\r\n": "400",
        f"GET / HTTP/1.1\r\nHost: {bad}\r\n\r\n": "400",
        f"GET https://{good}/ HTTP/1.1\r\n\r\n": "400",
        f"GET ftp://{good}/ HTTP/1.1\r\n\r\n": "400",
        f"GET http://{good}/\r\n\r\n": "400",
        "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n": "400",
        "\x16\x03\x01\x02\x00\x01\r\n\r\n": "400",
        "\x05\x01\x00\r\n\r\n": "400",
        f"GET http://{good}/ HTTP/1.1\r\nX: LONG\r\n\r\n": "431",
    }
    code = f"""{ASK}
for request in {list(requests)!r}:
    print(status(request.replace("LONG", "a" * 200_000)))
"""
    row = await run_code(client, run_worker, code, [good])
    assert row.state is State.SUCCEEDED, row.error
    answers = dict(zip(requests, row.result["stdout"].split(), strict=True))
    assert answers == requests
    tail = "Connection: close\r\n\r\n"
    assert web.requests == [
        f"GET /{path} HTTP/1.1\r\nHost: {good}\r\n{tail}" for path in (1, 2, 3, f"?@{bad}/")
    ]


async def test_a_server_that_keeps_the_connection_open_gets_no_request_for_another_host(
    client, run_worker, web, other
):
    """The client used the connection again, and the request went with its cookies to `web`."""
    web.answer = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nhello"
    code = f"""
import http.client
connection = http.client.HTTPConnection("127.0.0.1", 3128, timeout=5)
for url in ("http://{web.address}/", "http://{other.address}/"):
    connection.request("GET", url, headers={{"Cookie": "secret"}})
    answer = connection.getresponse()
    print(answer.status, answer.read()[:5])
"""
    row = await run_code(client, run_worker, code, [web.address])
    assert row.result["stdout"].splitlines() == ["200 b'hello'", "403 b'Front'"]
    assert len(web.requests) == 1


@pytest.mark.parametrize(
    ("answer", "passed"),
    [
        (
            "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: <a>\r\n\r\n"
            "HTTP/1.1 200 OK\r\nKeep-Alive: 5\r\nX: 1\r\n\r\nConnection: body",
            "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: <a>\r\n\r\n"
            "HTTP/1.1 200 OK\r\nConnection: close\r\nX: 1\r\n\r\nConnection: body",
        ),
        ("HTTP/1.0 200 OK\nX: 1\n\nbody", "HTTP/1.0 200 OK\nConnection: close\r\nX: 1\n\nbody"),
        ("no HTTP", "no HTTP"),
        ("x" * 200_000, "x" * 200_000),
    ],
    ids=["interim answers", "lines without CR", "no head", "no end of the head"],
)
async def test_only_the_head_of_an_answer_changes(client, run_worker, web, answer, passed):
    web.answer = answer.encode()
    code = f"{ASK}\nprint(ask('GET http://{web.address}/ HTTP/1.1\\r\\n\\r\\n'), end='')"
    row = await run_code(client, run_worker, code, [web.address])
    assert row.state is State.SUCCEEDED, row.error
    assert row.result["stdout"] == passed


# -------------------------------------------------------------------------------- limits


async def test_many_connections_take_only_a_few_descriptors_of_the_worker(client, run_worker, web):
    code = f"""
import socket, time
socks = []
for _ in range(200):
    sock = socket.socket()
    sock.setblocking(False)
    sock.connect_ex(("127.0.0.1", 3128))
    socks.append(sock)
time.sleep(0.5)
for sock in socks:
    try:
        sock.send(b"GET http://{web.address}/wait HTTP/1.1\\r\\n\\r\\n")
    except OSError:
        pass
time.sleep(1)
"""
    before = len(list(Path("/proc/self/fd").iterdir()))
    most = 0

    async def watch():
        nonlocal most
        while True:
            most = max(most, len(list(Path("/proc/self/fd").iterdir())))
            await asyncio.sleep(0.02)

    watching = asyncio.create_task(watch())
    row = await run_code(client, run_worker, code, [web.address])
    watching.cancel()
    assert row.state is State.SUCCEEDED, row.error
    assert web.most == proxy.MAX_CONNECTIONS
    # The test server is in this process too, so each connection has three ends here.
    assert most - before < 3 * proxy.MAX_CONNECTIONS + 40


async def test_slow_name_lookups_take_only_a_few_threads_of_the_worker(
    client, run_worker, web, monkeypatch
):
    """A lookup outlives its sandbox: each new task added threads until the resolver gave up."""
    running = most = 0
    answer = threading.Event()

    def getaddrinfo(host, port, *_args, **_kwargs):
        nonlocal running, most
        if host == "slow.test.":
            running += 1
            most = max(most, running)
            answer.wait()
            running -= 1
        return [(None, None, None, "", ("127.0.0.1", port))]

    monkeypatch.setattr(proxy.socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setattr(proxy, "_MAX_LOOKUPS", 3)
    monkeypatch.setattr(proxy, "_MAX_LOOKUPS_EACH", 2)
    monkeypatch.setattr(proxy, "_RESOLVE_TIMEOUT_S", 0.5)
    ask = f"""{ASK}
from concurrent.futures import ThreadPoolExecutor
requests = ["GET http://slow.test:{web.port}/ HTTP/1.1\\r\\n\\r\\n"] * 4
print(*ThreadPoolExecutor().map(status, requests))
raise SystemExit(1)
"""
    network = [f"*.test:{web.port}", web.address]
    waits = f"slow.test:{web.port} has no address (too many name lookups wait for an answer)"
    silent = f"slow.test:{web.port} has no address (no answer)"
    try:
        rows = [await run_code(client, run_worker, ask, network) for _ in range(3)]
        assert [row.result or row.error["stdout"] for row in rows] == ["502 502 502 502\n"] * 3
        problems = [set(row.error["message"].split("; ")[1:]) for row in rows]
        assert problems == [{silent, waits}, {silent, waits}, {waits}]
        assert most == 3
    finally:
        answer.set()
    row = await run_code(client, run_worker, fetch(f"http://quick.test:{web.port}/"), network)
    assert row.state is State.SUCCEEDED, row.error


@pytest.mark.parametrize("flood", ["connections", "data"])
async def test_a_flood_through_the_proxy_takes_only_a_part_of_the_worker(
    client, run_worker, flood, tmp_path
):
    """The proxy shares the event loop with the renewals of the leases."""
    sink = tmp_path / "sink.py"  # in a process of its own: the test measures the worker
    sink.write_text(
        "import socket, threading\n"
        "server = socket.create_server(('127.0.0.1', 0))\n"
        "print(server.getsockname()[1], flush=True)\n"
        "def swallow(sock):\n"
        "    while sock.recv(1 << 20): pass\n"
        "while True:\n"
        "    threading.Thread(target=swallow, args=server.accept()[:1], daemon=True).start()\n"
    )
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(sink), stdout=asyncio.subprocess.PIPE
    )
    try:
        port = int(await process.stdout.readline())
        step = {
            "connections": f"{ASK}\ndef step(): status('CONNECT a.test:1 HTTP/1.1\\r\\n\\r\\n')",
            "data": f"""
import socket
sock = socket.create_connection(("127.0.0.1", 3128), 5)
sock.sendall(b"CONNECT 127.0.0.1:{port} HTTP/1.1\\r\\n\\r\\n")
sock.recv(100)
def step(): sock.sendall(bytes(1 << 18))
""",
        }[flood]
        code = f"import os, time\nos.fork(); os.fork(); os.fork()\n{step}\nend = time.time() + 2\n"
        code += "while time.time() < end: step()"
        used, started = time.process_time(), time.monotonic()
        row = await run_code(client, run_worker, code, [f"127.0.0.1:{port}"])
        assert row.state is State.SUCCEEDED, row.error
        assert time.process_time() - used < 0.6 * (time.monotonic() - started)
    finally:
        process.kill()
        await process.wait()


async def test_the_connections_end_with_the_sandbox(client, run_worker, web):
    """Also if the other side never ends its half: the worker would collect descriptors."""
    task = program(fetch(f"http://{web.address}/hold"), [web.address])

    def served():
        return [task for task in asyncio.all_tasks() if task.get_name() == "fronta-proxy"]

    async with run_worker(Worker(client, [task])):
        task_id = await client.enqueue(task, In())

        async def connected():
            return web.open == 1

        async def ended():
            return (await client.get_task(task_id)).state is State.CANCELLED

        await wait_until(connected)
        assert len(served()) == 1
        await client.cancel(task_id)
        await wait_until(ended)
        assert served() == []
        assert own_sandboxes() == []


async def test_a_program_never_starts_after_a_stop_that_came_before_its_start(
    client, run_worker, web, monkeypatch
):
    """The sandbox is complete when bwrap waits; only then the worker lets the program go."""
    original, preparing, stopped = sandbox.listen_inside, asyncio.Event(), asyncio.Event()

    async def slow(*args):
        listener = await original(*args)
        if armed:
            preparing.set()
            await stopped.wait()
        return listener

    armed = False
    monkeypatch.setattr(sandbox, "listen_inside", slow)
    task = program(fetch(f"http://{web.address}/"), [web.address])
    async with run_worker(Worker(client, [task])):
        armed = True
        task_id = await client.enqueue(task, In())
        await asyncio.wait_for(preparing.wait(), 10)
        await client.cancel(task_id)
        await asyncio.sleep(0.3)  # less than the grace period: only the stop has come, no kill
        stopped.set()

        async def cancelled():
            return (await client.get_task(task_id)).state is State.CANCELLED

        await wait_until(cancelled, timeout=20)
    assert web.requests == []
    assert own_sandboxes() == []


# -------------------------------------------------------------------------------- the list


@pytest.mark.parametrize(
    ("entry", "problem"),
    [
        ("api.example.com", "needs a port"),
        ("api.example.com:", "needs a port"),
        ("api.example.com:0", "needs a port"),
        ("api.example.com:99999", "needs a port"),
        ("https://api.example.com:443", "is not a host and a port"),
        ("api.example.com/path:443", "is not a host and a port"),
        ("*:443", "is not a host and a port"),
        ("api.*.com:443", "is not a host and a port"),
        ("10.0.0.0/8:443", "is not a host and a port"),
        ("2130706433:80", "is not a host and a port"),
        ("2001:db8::1:443", "is not a host and a port"),
        ("bücher.example:443", "ASCII form"),
        ("*.10.0.0.5:80", "no names below"),
    ],
)
def test_a_wrong_entry_of_the_list_is_refused_at_once(entry, problem):
    with pytest.raises(ValueError, match=problem):
        Sandbox(network=[entry])


def test_the_list_has_one_form_and_a_string_is_not_a_list():
    box = Sandbox(network=["API.Example.com.:443", "*.Example.org:80", "[2001:DB8:0::1]:443"])
    assert box.network == ("api.example.com:443", "*.example.org:80", "[2001:db8::1]:443")
    with pytest.raises(ValueError, match="a list like"):
        Sandbox(network="api.example.com:443")
