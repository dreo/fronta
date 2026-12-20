"""The way out of a sandbox that has a list of hosts: an HTTP proxy in the worker.

The sandbox has its own network namespace without any route. The only thing in it that leads
outside is one listening socket of the worker on the loopback interface. The worker compares host
and port with the list, resolves the name itself and connects to the address that it has checked, so
a name server that changes its answer gains nothing.

Everything that comes from the sandbox is hostile. A program can hold up only its own connections:
their number, their memory and the time of each step have a limit, and no step keeps the event loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import socket
import sys
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from typing import TYPE_CHECKING

from fronta.cleanup import in_own_thread, started
from fronta.errors import SandboxError
from fronta.model import join_target, split_target

if TYPE_CHECKING:
    from collections.abc import Sequence

log = logging.getLogger("fronta.proxy")

PORT = 3128
MAX_CONNECTIONS = 32
"""At one time, for one sandbox; the others wait. Each one needs two descriptors of the worker."""

_MAX_HEAD = 64 * 1024
_MAX_PROBLEMS = 10
_CHUNK = 64 * 1024
_READS_PER_S = 2000  # up to 128 MB/s, for about a tenth of a core
_MAX_LOOKUPS = 64
_MAX_LOOKUPS_EACH = 8
_lookups: list[Proxy] = []
"""The owner of each name lookup that runs in this process. A lookup takes a thread until the
resolver of the host gives up, also after the end of its sandbox: so there is a limit for all, and a
lower one for each sandbox, which must leave some for the others."""
_HEAD_TIMEOUT_S = 30.0
_RESOLVE_TIMEOUT_S = 30.0
_CONNECT_TIMEOUT_S = 10.0
_LINGER_S = 1.0
_HELPER_TIMEOUT_S = 30.0
_REQUEST = re.compile(r"([A-Za-z-]+) ([!-~]+) (HTTP/1\.[01])")
_HEADER = re.compile(r"([!#$%&'*+.^_`|~0-9A-Za-z-]+):[^\x00\r\n]*")
_HOP_HEADERS = {"host", "connection", "proxy-connection", "proxy-authorization", "keep-alive"}
_ANSWER_HOP_HEADERS = re.compile(
    rb"\n(?:proxy-)?(?:connection|keep-alive):[^\n]*(?=\n)", re.IGNORECASE
)
_MAX_INTERIM = 10

# Only a process with one thread can enter a namespace; the worker has many. The helper first enters
# the user namespace that owns the network (0xB701 is NS_GET_USERNS), which gives it the right to do
# so. Option 15 (IP_FREEBIND) binds also before the loopback interface is up.
_HELPER = f"""
import fcntl, os, socket
os.setns(fcntl.ioctl(0, 0xB701), os.CLONE_NEWUSER)
os.setns(0, os.CLONE_NEWNET)
listener = socket.socket()
listener.setsockopt(socket.SOL_IP, 15, 1)
listener.bind(("127.0.0.1", {PORT}))
listener.listen({MAX_CONNECTIONS})
socket.send_fds(socket.socket(fileno=1), [b"."], [listener.fileno()])
"""

_PUBLIC_IPV6 = IPv6Network("2000::/3")
_NAT64 = IPv6Network("64:ff9b::/96")


async def listen_inside(network_namespace: int, env: dict[str, str]) -> socket.socket:
    """A socket that listens on the loopback interface of the namespace with this descriptor."""
    ours, theirs = socket.socketpair()
    with ours, theirs:
        helper, cancelled = await started(
            asyncio.create_subprocess_exec(
                sys.executable,
                *("-I", "-S", "-c", _HELPER),
                stdin=network_namespace,
                stdout=theirs.fileno(),
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        )
        try:
            if cancelled:
                raise asyncio.CancelledError
            async with asyncio.timeout(_HELPER_TIMEOUT_S):
                _, stderr = await helper.communicate()
        finally:
            if helper.returncode is None:
                helper.kill()
        if helper.returncode != 0:
            reason = stderr.decode(errors="replace").strip().rpartition("\n")[2]
            msg = f"cannot open the network list in the sandbox: {reason}"
            raise SandboxError(msg)
        ours.setblocking(False)
        _, fds, _, _ = socket.recv_fds(ours, 1, 1)
    listener = socket.socket(fileno=fds[0])
    listener.set_inheritable(False)
    listener.setblocking(False)
    return listener


def _is_address(host: str) -> bool:
    try:
        ip_address(host)
    except ValueError:
        return False
    return True


def _is_public(address: str) -> bool:
    """False for private, link-local and all other special addresses, and for this host itself."""
    ip = ip_address(address)
    if isinstance(ip, IPv6Address) and ip in _NAT64:  # a gateway connects to this IPv4 address
        ip = IPv4Address(int(ip) & 0xFFFFFFFF)
    if isinstance(ip, IPv6Address) and (ip not in _PUBLIC_IPV6 or ip.sixtofour is not None):
        return False
    if not ip.is_global or ip.is_multicast:
        return False
    # A host can have public addresses. To reach itself, it takes the target as the source. This
    # sends nothing: connect() of a UDP socket only looks up the route.
    family = socket.AF_INET6 if ":" in address else socket.AF_INET
    with socket.socket(family, socket.SOCK_DGRAM) as route:
        try:
            route.connect((address, PORT))
        except OSError:  # no route, so the real connection says why
            return True
        return bool(route.getsockname()[0] != address)


class _RefusedError(Exception):
    """The request ends here. `problem` is for the program and for the error of the task."""

    def __init__(self, status: str, problem: str) -> None:
        super().__init__(problem)
        self.status = status
        self.problem = problem


def _parse(head: bytes) -> tuple[str, bytes]:
    """The target (`host:port`) of a request, and what the target must get first."""
    if not head.endswith(b"\r\n\r\n"):
        raise _RefusedError("400 Bad Request", "the proxy got a malformed header")
    request, *headers = head[:-4].decode("latin-1").split("\r\n")
    words = _REQUEST.fullmatch(request)
    if words is None:
        raise _RefusedError("400 Bad Request", "the proxy got something that is not HTTP/1.1")
    method, url, version = words.groups()
    if method == "CONNECT":
        return url, b""
    scheme, _, rest = url.partition("://")
    if scheme.lower() != "http":
        problem = "the proxy needs CONNECT or a request like 'GET http://host/path'"
        raise _RefusedError("400 Bad Request", problem)
    host = re.split("[/?]", rest, maxsplit=1)[0]
    path = rest.removeprefix(host)
    if not path.startswith("/"):  # http://host?query
        path = f"/{path}"
    lines = [f"{method} {path} {version}", f"Host: {host}"]
    for line in headers:
        header = _HEADER.fullmatch(line)
        if header is None:
            raise _RefusedError("400 Bad Request", "the proxy got a malformed header")
        if header[1].lower() not in _HOP_HEADERS:
            lines.append(line)
    # One request for each connection: the next one can be for another host.
    lines += ["Connection: close", "", ""]
    has_port = host.rpartition(":")[2].isdigit()
    return host if has_port else f"{host}:80", "\r\n".join(lines).encode("latin-1")


def _end_of_head(data: bytearray, start: int) -> int:
    """The place after the empty line, or -1. Some servers end their lines without CR."""
    lines = (b"\n\r\n", b"\n\n")
    ends = [at + len(line) for line in lines if (at := data.find(line, start)) >= 0]
    return min(ends, default=-1)


class Proxy:
    """Serves one sandbox from its creation until `close()`."""

    def __init__(self, listener: socket.socket, network: Sequence[str]) -> None:
        self.problems: dict[str, None] = {}
        """What was refused or failed, in words, each once and in this order."""
        self._listener = listener
        self._network = frozenset(network)
        self._next_read = 0.0
        self._task = asyncio.create_task(self._serve(), name="fronta-proxy")

    def close(self) -> None:
        """End all connections in the next step of the event loop."""
        self._task.cancel()

    async def _serve(self) -> None:
        loop = asyncio.get_running_loop()
        slots = asyncio.Semaphore(MAX_CONNECTIONS)
        with self._listener:
            async with asyncio.TaskGroup() as connections:
                while True:
                    await slots.acquire()
                    try:
                        client, _ = await loop.sock_accept(self._listener)
                    except OSError as exc:  # no free descriptor in the worker
                        log.warning("a sandbox cannot connect: %s", exc)
                        slots.release()
                        await asyncio.sleep(_LINGER_S)
                        continue
                    connection = connections.create_task(self._handle(client))
                    connection.add_done_callback(lambda _: slots.release())

    async def _receive(self, sock: socket.socket) -> bytes:
        """Read at most `_READS_PER_S` times in a second, for all connections together.

        A program could otherwise keep the event loop of the worker busy. The pause is also
        necessary: without it, a socket that is always ready never gives the loop to others.
        """
        loop = asyncio.get_running_loop()
        now = loop.time()
        self._next_read = max(now, self._next_read + 1 / _READS_PER_S)
        await asyncio.sleep(self._next_read - now)
        return await loop.sock_recv(sock, _CHUNK)

    async def _copy(self, source: socket.socket, sink: socket.socket) -> None:
        while data := await self._receive(source):
            await asyncio.get_running_loop().sock_sendall(sink, data)
        sink.shutdown(socket.SHUT_WR)

    async def _handle(self, client: socket.socket) -> None:
        with client, contextlib.suppress(OSError):  # a broken connection; TimeoutError is one
            try:
                async with asyncio.timeout(_HEAD_TIMEOUT_S):
                    head, rest = await self._read_head(client)
                if not head:
                    if len(rest) <= _MAX_HEAD:  # the client ended first
                        return
                    problem = "the proxy got a request with too long headers"
                    raise _RefusedError("431 Request Header Fields Too Large", problem)
                target, first = _parse(head)
                upstream = await self._connect(target)
            except _RefusedError as refused:
                await self._refuse(client, refused)
                return
            with upstream:
                loop = asyncio.get_running_loop()
                if not first:
                    await loop.sock_sendall(client, b"HTTP/1.1 200 Connection established\r\n\r\n")
                await loop.sock_sendall(upstream, first + rest)
                async with asyncio.TaskGroup() as both:  # if one side breaks, both end
                    both.create_task(self._copy(client, upstream))
                    both.create_task((self._copy_answer if first else self._copy)(upstream, client))

    async def _copy_answer(self, upstream: socket.socket, client: socket.socket) -> None:
        """Tell the client that the connection ends after this answer.

        A server can keep it open although the request says `Connection: close`. The client would
        then use it for its next request, which can be for another host, and the proxy does not
        read it: it would go to this server.
        """
        loop, rest = asyncio.get_running_loop(), b""
        for _ in range(_MAX_INTERIM):
            head, rest = await self._read_head(upstream, rest)
            if not head.startswith(b"HTTP/1.1 1") or head.startswith(b"HTTP/1.1 101"):
                break
            await loop.sock_sendall(client, head)  # 100 Continue, 103 Early Hints: more follows
        else:
            head = b""
        if head.startswith(b"HTTP/1."):
            status, _, headers = _ANSWER_HOP_HEADERS.sub(b"", head).partition(b"\n")
            head = status + b"\nConnection: close\r\n" + headers
        await loop.sock_sendall(client, head + rest)
        await self._copy(upstream, client)

    async def _read_head(self, sock: socket.socket, start: bytes = b"") -> tuple[bytes, bytes]:
        """The head of a message that begins with `start`, and what came after the head.

        No head (b"") if the other side ends before its end, or if it is too long.
        """
        data, seen = bytearray(start), 0
        while (end := _end_of_head(data, seen)) < 0:
            chunk = b"" if len(data) > _MAX_HEAD else await self._receive(sock)
            if not chunk:
                return b"", bytes(data)
            seen = max(0, len(data) - 2)
            data += chunk
        return bytes(data[:end]), bytes(data[end:])

    async def _connect(self, target: str) -> socket.socket:
        try:
            host, port = split_target(target)
        except ValueError as exc:
            raise _RefusedError("400 Bad Request", "the proxy got a malformed host") from exc
        target = join_target(host, port)
        labels = host.split(".")
        above = (join_target(".".join(["*", *labels[n:]]), port) for n in range(1, len(labels)))
        if self._network.isdisjoint((target, *above)):
            problem = f"{target} is not on the network list"
            raise _RefusedError("403 Forbidden", problem)
        addresses = [host] if _is_address(host) else await self._resolve(host, port)
        error: OSError = ConnectionRefusedError("no address")
        for address in addresses:
            family = socket.AF_INET6 if ":" in address else socket.AF_INET
            upstream = socket.socket(family)
            try:
                upstream.setblocking(False)
                async with asyncio.timeout(_CONNECT_TIMEOUT_S):
                    await asyncio.get_running_loop().sock_connect(upstream, (address, port))
            except OSError as exc:
                upstream.close()
                error = exc
            except BaseException:
                upstream.close()
                raise
            else:
                return upstream
        problem = f"{target} cannot be reached ({error.strerror or 'no answer'})"
        raise _RefusedError("502 Bad Gateway", problem)

    async def _resolve(self, host: str, port: int) -> list[str]:
        """The addresses of a name that the sandbox may reach."""
        missing = "too many name lookups wait for an answer"
        try:
            async with asyncio.timeout(_RESOLVE_TIMEOUT_S):
                while len(_lookups) >= _MAX_LOOKUPS or _lookups.count(self) >= _MAX_LOOKUPS_EACH:
                    await asyncio.sleep(0.05)
                missing = "no answer"
                _lookups.append(self)  # `_look_up` removes it
                addresses = await in_own_thread(self._look_up, host, port)
        except OSError as exc:
            problem = f"{host}:{port} has no address ({exc.strerror or missing})"
            raise _RefusedError("502 Bad Gateway", problem) from exc
        except RuntimeError as exc:  # no new thread, so `_look_up` did not run
            _lookups.remove(self)
            problem = f"{host}:{port} has no address (the worker has no thread for the lookup)"
            raise _RefusedError("502 Bad Gateway", problem) from exc
        allowed = [a for a in addresses if _is_public(a) or join_target(a, port) in self._network]
        if not allowed:
            problem = (
                f"{host}:{port} is at {addresses[0]}, a private or local address; only"
                f" {join_target(addresses[0], port)!r} on the network list opens it"
            )
            raise _RefusedError("403 Forbidden", problem)
        return allowed

    def _look_up(self, host: str, port: int) -> list[str]:
        """Runs in a thread. The final dot keeps the search domains of the worker's host out."""
        try:
            found = socket.getaddrinfo(f"{host}.", port, socket.AF_UNSPEC, socket.SOCK_STREAM)
        finally:
            _lookups.remove(self)
        return [str(info[4][0]) for info in found]

    async def _refuse(self, client: socket.socket, refused: _RefusedError) -> None:
        if refused.problem not in self.problems and len(self.problems) < _MAX_PROBLEMS:
            self.problems[refused.problem] = None
        body = f"Fronta sandbox: {refused.problem}\n"
        answer = (
            f"HTTP/1.1 {refused.status}\r\nContent-Type: text/plain\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}"
        )
        async with asyncio.timeout(_LINGER_S):
            await asyncio.get_running_loop().sock_sendall(client, answer.encode())
            client.shutdown(socket.SHUT_WR)
            while await self._receive(client):  # closing with unread data would destroy the answer
                pass
