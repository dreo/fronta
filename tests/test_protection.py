"""What the server refuses without its token, tells a browser, and answers without its database."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING

import httpx
import psycopg
import pytest
import pytest_asyncio
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from fronta import Client, ConfigurationError, Settings
from fronta.server import create_app
from fronta.server.api import router
from tests.conftest import FAST, free_port, serve
from tests.test_server import TOKEN, mcp_session
from tests.workers import sleep_task

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

METHODS = ("GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS")
DESCRIPTIONS = {"/docs", "/api/docs", "/redoc", "/openapi.json"}  # FastAPI has them by default


@pytest.fixture
def app(dsn):
    limits = {"pool_size": 4, "connect_timeout_s": 1, "statement_timeout_s": 1}
    settings = Settings(dsn=dsn, **{**FAST, **limits, "server_token": TOKEN})
    return create_app(Client(settings=settings))


@pytest_asyncio.fixture
async def server(app) -> AsyncIterator[str]:
    async for base in serve(app, free_port()):
        yield base


@pytest_asyncio.fixture
async def api(server) -> AsyncIterator[httpx.AsyncClient]:
    bearer = {"Authorization": f"Bearer {TOKEN}"}
    async with httpx.AsyncClient(base_url=server, headers=bearer, timeout=20) as http:
        yield http


@pytest_asyncio.fixture
async def published(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])


async def test_without_the_token_only_the_page_and_its_files_answer(app, server):
    @app.get("/new")  # its author has not thought of the token
    async def new() -> None:
        pass

    paths = {getattr(route, "path", None) for route in [*router.routes, *app.routes]}
    paths = {path for path in paths if path} | DESCRIPTIONS | {"/mcp", "/nothing"}
    assert {"/", "/static", "/new", "/api/v1/tasks", "/api/v1/openapi.json"} < paths
    async with httpx.AsyncClient(base_url=server) as anon:
        for path in sorted(paths):
            for method in METHODS:
                response = await anon.request(method, path.replace("{task_id}", "1"))
                assert response.status_code == 401 or path == "/", (method, path)
                if response.status_code == 401:
                    assert response.headers["www-authenticate"] == "Bearer"
        assert (await anon.get("/")).status_code == 200
        assert (await anon.get("/static/alpine.min.js")).status_code == 200
        assert (await anon.get("/static/%2e%2e/api/v1/stats")).status_code == 404


async def test_the_description_of_the_api_is_json_behind_the_token(api):
    description = (await api.get("/api/v1/openapi.json")).json()
    assert "/api/v1/tasks/{task_id}/cancel" in description["paths"]
    for path in DESCRIPTIONS:
        assert (await api.get(path)).status_code == 404


async def test_no_page_can_frame_the_dashboard_and_no_cache_keeps_data(api):
    for path in ("/", "/static/alpine.min.js", "/api/v1/stats", "/api/v1/tasks/1"):
        headers = (await api.get(path)).headers
        assert headers["x-frame-options"] == "DENY"
        assert headers["content-security-policy"] == "frame-ancestors 'none'"
        assert headers["x-content-type-options"] == "nosniff"
        assert headers["referrer-policy"] == "no-referrer"
        assert (headers.get("cache-control") == "no-store") is path.startswith("/api/")


@pytest.mark.parametrize("token", ["klíč", "two words", " edge", "line\n"])
def test_a_token_that_no_client_can_send_is_refused_at_the_start(dsn, token):
    with pytest.raises(ConfigurationError, match="FRONTA_SERVER_TOKEN must be printable ASCII"):
        create_app(Client(settings=Settings(dsn=dsn, server_token=token)))


@contextlib.asynccontextmanager
async def _no_database(maint_dsn, dsn):
    name = conninfo_to_dict(dsn)["dbname"]
    allow = sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS {}")
    async with await psycopg.AsyncConnection.connect(maint_dsn, autocommit=True) as conn:
        await conn.execute(allow.format(sql.Identifier(name), sql.SQL("false")))
        try:
            await conn.execute(
                "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname = %s",
                (name,),
            )
            yield
        finally:
            await conn.execute(allow.format(sql.Identifier(name), sql.SQL("true")))


@contextlib.asynccontextmanager
async def _locked_tasks(_maint_dsn, dsn):
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        await conn.execute("LOCK TABLE fronta.tasks")
        yield


@pytest.mark.postgres
@pytest.mark.usefixtures("published")
@pytest.mark.parametrize("outage", [_no_database, _locked_tasks])
async def test_without_an_answer_of_the_database_a_client_learns_to_try_again(
    api, maint_dsn, dsn, caplog, outage
):
    body = {"type": "sleep", "input": {}}
    async with mcp_session(str(api.base_url).rstrip("/")) as session:
        await asyncio.gather(*(api.get("/api/v1/stats") for _ in range(8)))  # all connections
        async with outage(maint_dsn, dsn):
            for method, path in (
                ("GET", "/api/v1/stats"),
                ("GET", "/api/v1/tasks/1"),
                ("POST", "/api/v1/tasks"),
                ("POST", "/api/v1/tasks/1/cancel"),
            ):
                caplog.clear()
                response = await api.request(method, path, json=body)
                assert response.status_code == 503, (path, response.text)
                assert response.headers["retry-after"] == "5"
                assert "try again" in response.json()["detail"]
                [line] = [r for r in caplog.records if r.name.startswith("fronta.")]
                assert line.exc_info is None
                assert "\n" not in line.getMessage()
            result = await session.call_tool("stats", {})
            assert result.is_error
            assert "try again" in result.content[0].text
        # No request pays for a connection that died in the pool.
        after = await asyncio.gather(*(api.get("/api/v1/stats") for _ in range(8)))
        assert [response.status_code for response in after] == [200] * 8
        assert not (await session.call_tool("stats", {})).is_error


@pytest.mark.postgres
async def test_an_error_of_our_own_is_still_a_500_with_a_traceback(api, conn, caplog):
    logging.getLogger("uvicorn.error").addHandler(caplog.handler)
    await conn.execute("ALTER TABLE fronta.limits RENAME TO limits_away")
    try:
        response = await api.get("/api/v1/limits")
    finally:
        await conn.execute("ALTER TABLE fronta.limits_away RENAME TO limits")
        logging.getLogger("uvicorn.error").removeHandler(caplog.handler)
    assert response.status_code == 500
    assert "UndefinedTable" in caplog.text
    assert "Traceback" in caplog.text
