"""FastAPI application: REST, dashboard and MCP, with bearer auth and a request body limit."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import secrets
from importlib import resources
from typing import TYPE_CHECKING

import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.datastructures import Headers
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from fronta.errors import (
    ConfigurationError,
    InvalidInput,
    NotCancellable,
    NotRequeueable,
    PayloadTooLarge,
    RunNotFound,
    TaskNotFound,
    UnknownTaskType,
)
from fronta.server.api import router
from fronta.server.service import UNAVAILABLE, Service, first_line

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Mapping

    from starlette.types import ASGIApp, Message, Receive, Scope, Send

    from fronta.client import Client

log = logging.getLogger(__name__)

BODY_LIMIT_MARGIN = 64 * 1024
"""Bytes allowed on top of the payload cap for the JSON envelope around the input."""

NO_MCP = "no MCP endpoint here: the server needs pip install 'fronta[mcp]'"

_STATUS_BY_ERROR: dict[type[Exception], int] = {
    UnknownTaskType: 404,
    TaskNotFound: 404,
    RunNotFound: 404,
    NotCancellable: 409,
    NotRequeueable: 409,
    TimeoutError: 503,  # a run that others have open
    ConfigurationError: 501,  # SQLite has no workflow runs yet
    PayloadTooLarge: 413,
    InvalidInput: 422,
}


class BodyLimit:
    """Reject request bodies over `limit` bytes with 413 before the application parses them.

    A declared `Content-Length` over the limit is refused at once. A streamed body is counted as
    it arrives; past the limit the middleware answers 413 itself, reports a disconnect to the
    application (which then aborts its body parsing) and drops whatever the application sends.
    """

    def __init__(self, app: ASGIApp, limit: int) -> None:
        self.app = app
        self.limit = limit

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = dict(scope.get("headers", []))
        declared = headers.get(b"content-length")
        if declared is not None and declared.isdigit() and int(declared) > self.limit:
            await _reply(send, 413, "request body too large")
            return
        seen = 0
        rejected = False

        async def limited_receive() -> Message:
            nonlocal seen, rejected
            message = await receive()
            if message["type"] == "http.request":
                seen += len(message.get("body", b""))
                if seen > self.limit and not rejected:
                    rejected = True
                    await _reply(send, 413, "request body too large")
                    return {"type": "http.disconnect"}
            return message

        async def guarded_send(message: Message) -> None:
            if not rejected:
                await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except Exception:
            if not rejected:
                raise


def _is_public(path: str) -> bool:
    """The page and its files tell nothing about the system."""
    return path == "/" or path.startswith("/static/")


class BearerGate:
    """Only public paths answer without the token. A new route is behind it without its own work."""

    def __init__(self, app: ASGIApp, token: str) -> None:
        self.app = app
        self.token = token.encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and not _is_public(scope["path"]):
            scheme, _, value = Headers(scope=scope).get("authorization", "").partition(" ")
            valid = secrets.compare_digest(value.strip().encode(), self.token)
            if scheme.lower() != "bearer" or not valid:
                await _reply(
                    send,
                    401,
                    "missing or invalid bearer token",
                    headers={"WWW-Authenticate": "Bearer"},
                )
                return
        await self.app(scope, receive, send)


_PROTECTION = [
    (b"x-content-type-options", b"nosniff"),
    (b"referrer-policy", b"no-referrer"),
    # In a frame, another page could get a click of the operator on "Cancel".
    (b"x-frame-options", b"DENY"),
    (b"content-security-policy", b"frame-ancestors 'none'"),
]


class ProtectiveHeaders:
    """Headers that tell a browser what it must not do with an answer."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def guarded_send(message: Message) -> None:
            if message["type"] == "http.response.start":
                cache = [] if _is_public(scope["path"]) else [(b"cache-control", b"no-store")]
                message["headers"] = [*message.get("headers", []), *_PROTECTION, *cache]
            await send(message)

        await self.app(scope, receive, guarded_send)


async def _reply(
    send: Send, status: int, detail: str, *, headers: Mapping[str, str] | None = None
) -> None:
    body = JSONResponse({"detail": detail}, status_code=status, headers=headers)
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": list(body.raw_headers),
        }
    )
    await send({"type": "http.response.body", "body": body.body})


def create_app(client: Client) -> FastAPI:
    """The ASGI application. It opens and closes the client with its own lifespan."""
    settings = client.settings
    if settings.server_token is None:
        # Never open, not even on loopback: a page in a browser on the same host could enqueue
        # or cancel tasks with a cross-origin request; a bearer header cannot be forged that way.
        msg = "FRONTA_SERVER_TOKEN is required: the server does not run without authentication"
        raise ConfigurationError(msg)
    if not re.fullmatch(r"[!-~]+", settings.server_token):
        msg = (
            "FRONTA_SERVER_TOKEN must be printable ASCII without spaces: no client can send others"
        )
        raise ConfigurationError(msg)
    service = Service(client)
    body_limit = settings.payload_cap + settings.progress_cap + BODY_LIMIT_MARGIN
    try:
        from fronta.server.mcp import make_mcp  # noqa: PLC0415  # the extra `mcp`
    except ModuleNotFoundError as exc:
        if (exc.name or "").partition(".")[0] != "mcp":
            raise
        mcp = None
    else:
        mcp, mcp_app = make_mcp(service, body_limit)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await service.start()
        try:
            async with contextlib.nullcontext() if mcp is None else mcp.session_manager.run():
                yield
        finally:
            await service.stop()

    # Not its pages: they are public and load scripts of other hosts into the origin of the token.
    app = FastAPI(title="Fronta", version="1", lifespan=lifespan, openapi_url=None)
    app.state.service = service
    app.include_router(router)

    for error, status in _STATUS_BY_ERROR.items():
        app.add_exception_handler(error, _handler(status))
    app.add_exception_handler(RequestValidationError, _request_validation)
    for error in client.store.TEMPORARY_ERRORS:
        app.add_exception_handler(error, _unavailable)

    package = resources.files("fronta.server")
    page = (package / "static" / "index.html").read_text(encoding="utf-8")
    app.mount("/static", StaticFiles(directory=str(package / "static")), name="static")

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def dashboard() -> HTMLResponse:
        return HTMLResponse(page)

    if mcp is None:

        @app.api_route("/mcp", methods=["GET", "POST", "DELETE"], include_in_schema=False)
        async def no_mcp() -> None:
            raise HTTPException(404, NO_MCP)

        log.info(NO_MCP)
    else:
        # The MCP app answers exactly `/mcp` (a `Mount("/mcp")` would redirect to `/mcp/`, which
        # MCP clients do not follow), so it is the root fall-through.
        app.mount("/", mcp_app, name="mcp")
    app.add_middleware(BearerGate, token=settings.server_token)
    app.add_middleware(BodyLimit, limit=body_limit)
    app.add_middleware(ProtectiveHeaders)
    return app


def _json(payload: object, status: int) -> Response:
    """A JSON error response that survives any input.

    `ensure_ascii` escapes code points without a UTF-8 encoding: a lone surrogate echoed from a
    rejected field would otherwise turn the error into a 500.
    """
    body = json.dumps(payload, ensure_ascii=True, separators=(",", ":"))
    return Response(body, status_code=status, media_type="application/json")


def _handler(status: int) -> Callable[[Request, Exception], Awaitable[Response]]:
    async def handle(_: Request, exc: Exception) -> Response:
        return _json({"detail": str(exc)}, status)

    return handle


async def _unavailable(request: Request, exc: Exception) -> Response:
    log.warning(
        "%s %s: no answer from the database: %s",
        request.method,
        request.url.path,
        first_line(exc),
    )
    response = _json({"detail": UNAVAILABLE}, 503)
    response.headers["Retry-After"] = "5"
    return response


async def _request_validation(_: Request, exc: Exception) -> Response:
    errors = exc.errors() if isinstance(exc, RequestValidationError) else [str(exc)]
    return _json({"detail": jsonable_encoder(errors)}, 422)


def serve(client: Client) -> None:
    """Run the server with uvicorn until SIGTERM/SIGINT."""
    settings = client.settings
    app = create_app(client)

    async def preflight() -> None:
        await app.state.service.start()
        await app.state.service.stop()

    asyncio.run(preflight())  # surface actionable CLI errors before uvicorn owns startup
    uvicorn.run(
        app,
        host=settings.server_host,
        port=settings.server_port,
        log_config=None,
        timeout_graceful_shutdown=int(settings.grace_s),
    )
