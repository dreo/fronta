"""REST, MCP and dashboard: every operation and error code, auth, pagination, body limits."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import httpx
import pytest
import pytest_asyncio
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from pydantic import BaseModel

from fronta import Client, Reason, Settings, State, Worker, __version__, task
from fronta.model import NewTask
from fronta.server import create_app
from fronta.server.service import Service
from tests.conftest import FAST, free_port, serve, wait_until
from tests.workers import In, limited_task, progress_task, sleep_task, timed_task

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

TOKEN = "s3cret"  # noqa: S105  # test fixture value
FAST_LIMIT = 1024 * 1024 + 64 * 1024 + 64 * 1024  # payload + metadata + envelope
FAR_RUN_AT = "9999-12-31T23:00:00-05:00"  # the year 10000 in UTC
INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "t", "version": "0"},
    },
}


@pytest.mark.parametrize("key", [None, "dedupe"])
async def test_service_enqueue_commits_and_hints(client, conn, key):
    await client.store.publish_types(conn, [sleep_task.spec])
    service = Service(client)
    await service.start()
    try:
        task_id = await service.enqueue("sleep", {"n": 7}, key=key)
        row = await client.get_task(task_id)
        assert row.input["n"] == 7
        assert row.key == key
    finally:
        await service.stop()


@pytest_asyncio.fixture
async def server(dsn) -> AsyncIterator[str]:
    port = free_port()
    settings = Settings(
        dsn=dsn,
        **{
            **FAST,
            "server_token": TOKEN,
            "server_port": port,
            "list_page_size": 3,
            "list_page_max": 5,
        },
    )
    async for base in serve(create_app(Client(settings=settings)), port):
        yield base


@pytest_asyncio.fixture
async def api(server) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        base_url=server + "/api/v1", headers={"Authorization": f"Bearer {TOKEN}"}
    ) as http:
        yield http


@contextlib.asynccontextmanager
async def mcp_session(server) -> AsyncIterator[ClientSession]:
    async with (
        httpx.AsyncClient(headers={"Authorization": f"Bearer {TOKEN}"}) as http,
        streamable_http_client(server + "/mcp", http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session


@pytest_asyncio.fixture
async def published(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])


@pytest.mark.usefixtures("published")
async def test_requests_without_a_valid_token_get_401(server):
    async with httpx.AsyncClient(base_url=server) as anon:
        for method, path in [
            ("GET", "/api/v1/task-types"),
            ("POST", "/api/v1/tasks"),
            ("GET", "/api/v1/tasks"),
            ("GET", "/api/v1/tasks/1"),
            ("POST", "/api/v1/tasks/1/cancel"),
            ("GET", "/api/v1/runs"),
            ("GET", "/api/v1/runs/1"),
            ("POST", "/api/v1/runs/1/cancel"),
            ("POST", "/api/v1/pause"),
            ("POST", "/api/v1/resume"),
            ("GET", "/api/v1/limits"),
            ("POST", "/api/v1/limits"),
            ("GET", "/api/v1/stats"),
        ]:
            response = await anon.request(method, path, json={})
            assert response.status_code == 401, path
            assert response.headers["www-authenticate"] == "Bearer"
        wrong = await anon.get("/api/v1/task-types", headers={"Authorization": "Bearer nope"})
        assert wrong.status_code == 401
        basic = await anon.get("/api/v1/task-types", headers={"Authorization": f"Basic {TOKEN}"})
        assert basic.status_code == 401
        # The dashboard and its assets stay public. They tell nothing about the system.
        page = await anon.get("/")
        assert page.status_code == 200
        assert "sleep" not in page.text
        assert __version__ not in page.text
        assert (await anon.get("/static/alpine.min.js")).status_code == 200


@pytest.mark.usefixtures("published")
async def test_list_task_types_returns_the_published_definitions(api):
    response = await api.get("/task-types")
    assert response.status_code == 200
    (row,) = response.json()
    assert row["name"] == "sleep"
    assert row["executor"] == "asyncio"
    assert row["input_schema"]["properties"]["n"]["type"] == "integer"
    assert row["output_schema"]["properties"]["n"]["type"] == "integer"
    assert (row["limit_name"], row["tags"], row["paused"]) == (None, [], False)
    assert row["fingerprint"] == sleep_task.spec.fingerprint


async def test_the_retries_of_the_type_count_for_rest_and_mcp(client, conn, api, server):
    await client.store.publish_types(conn, [replace(sleep_task.spec, retries=6)])
    (row,) = (await api.get("/task-types")).json()
    assert row["retries"] == 6
    ids = [
        (await api.post("/tasks", json={"type": "sleep", "input": {}, **more})).json()["id"]
        for more in ({}, {"retries": 0}, {"retries": None})
    ]
    async with mcp_session(server) as session:
        added = await session.call_tool("enqueue", {"type": "sleep", "input": {}})
        ids.append(added.structured_content["id"])
    assert [(await client.get_task(id)).max_attempts for id in ids] == [7, 1, 7, 7]


@pytest.mark.usefixtures("published")
async def test_enqueue_get_and_cancel_through_rest(client, api):
    created = await api.post(
        "/tasks",
        json={
            "type": "sleep",
            "input": {"n": 5},
            "priority": 2,
            "key": "k",
            "limit_key": "c",
            "retries": 2,
        },
    )
    assert created.status_code == 201
    task_id = created.json()["id"]
    got = await api.get(f"/tasks/{task_id}")
    assert got.status_code == 200
    body = got.json()
    assert body["state"] == "queued"
    assert body["input"] == {"n": 5}  # server-side enqueue stores the JSON as given
    assert body["priority"] == 2
    assert body["key"] == "k"
    assert body["limit_key"] == "c"
    assert (body["attempt"], body["max_attempts"], body["reason"]) == (0, 3, None)
    assert "token" not in body
    assert body["result"] is None
    duplicate = await api.post("/tasks", json={"type": "sleep", "input": {"n": 6}, "key": "k"})
    assert duplicate.status_code == 201
    assert duplicate.json()["id"] == task_id
    cancelled = await api.post(f"/tasks/{task_id}/cancel")
    assert cancelled.status_code == 200
    assert cancelled.json() == {"id": task_id, "state": "cancelled"}
    again = await api.post(f"/tasks/{task_id}/cancel")
    assert again.status_code == 409
    assert (await api.get(f"/tasks/{task_id}")).json()["reason"] == "cancelled"
    (summary,) = (await api.get("/tasks")).json()["items"]
    assert (summary["state"], summary["reason"]) == ("cancelled", "cancelled")
    assert (await client.get_task(task_id)).reason is Reason.CANCELLED


@pytest.mark.usefixtures("published")
async def test_enqueue_validates_against_the_published_schema(api):
    bad = await api.post("/tasks", json={"type": "sleep", "input": {"n": "text"}})
    assert bad.status_code == 422
    assert "n: 'text' is not of type 'integer'" in bad.json()["detail"]
    not_object = await api.post("/tasks", json={"type": "sleep", "input": [1]})
    assert not_object.status_code == 422
    naive = await api.post(
        "/tasks", json={"type": "sleep", "input": {}, "run_at": "2030-01-01T00:00:00"}
    )
    assert naive.status_code == 422
    unknown = await api.post("/tasks", json={"type": "nope", "input": {}})
    assert unknown.status_code == 404
    long_key = await api.post("/tasks", json={"type": "sleep", "input": {}, "key": "k" * 1025})
    assert long_key.status_code == 422
    nul = await api.post("/tasks", json={"type": "sleep", "input": {"key": "a\x00b"}})
    assert nul.status_code == 422
    aware = await api.post(
        "/tasks",
        json={
            "type": "sleep",
            "input": {},
            "run_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
        },
    )
    assert aware.status_code == 201


@pytest.mark.usefixtures("published")
async def test_unknown_task_ids_are_404(api):
    for absent in (424242, 10**30):
        assert (await api.get(f"/tasks/{absent}")).status_code == 404
        for action in ("cancel", "requeue"):
            assert (await api.post(f"/tasks/{absent}/{action}")).status_code == 404


@pytest.mark.usefixtures("published")
async def test_oversized_input_and_bodies_are_413(api):
    over_cap = await api.post(
        "/tasks", json={"type": "sleep", "input": {"key": "x" * (1024 * 1024 + 1)}}
    )
    assert over_cap.status_code == 413
    assert "cap" in over_cap.json()["detail"]
    huge = await api.post(
        "/tasks",
        content=b"{" + b" " * (3 * 1024 * 1024) + b"}",
        headers={"Content-Type": "application/json"},
    )
    assert huge.status_code == 413
    chunked = await api.post(  # an async generator body is sent chunked, without Content-Length
        "/tasks", content=_chunks(3 * 1024 * 1024), headers={"Content-Type": "application/json"}
    )
    assert chunked.status_code == 413


async def _chunks(total, size=65536):
    sent = 0
    while sent < total:
        yield b" " * min(size, total - sent)
        sent += size


@pytest.mark.usefixtures("published")
async def test_list_returns_summaries_with_keyset_pagination_and_filters(client, api, conn):
    ids = [await client.store.enqueue(conn, NewTask("sleep", "{}", key=f"k{i}")) for i in range(7)]
    page = await api.get("/tasks")
    assert page.status_code == 200
    body = page.json()
    assert [t["id"] for t in body["items"]] == ids[::-1][:3]  # newest first, page size 3
    assert body["next"] == ids[-3]
    assert "input" not in body["items"][0]
    assert "result" not in body["items"][0]
    assert set(body["items"][0]) >= {
        "id",
        "type",
        "state",
        "priority",
        "key",
        "attempt",
        "max_attempts",
        "reason",
        "created_at",
        "run_at",
    }
    second = (await api.get("/tasks", params={"before": body["next"]})).json()
    assert [t["id"] for t in second["items"]] == ids[::-1][3:6]
    third = (await api.get("/tasks", params={"before": second["next"]})).json()
    assert [t["id"] for t in third["items"]] == ids[:1]
    assert third["next"] is None
    capped = (await api.get("/tasks", params={"limit": 100})).json()
    assert len(capped["items"]) == 5  # list_page_max
    clamped = (await api.get("/tasks", params={"limit": 0})).json()
    assert [t["id"] for t in clamped["items"]] == ids[-1:]
    assert clamped["next"] == ids[-1]
    by_key = (await api.get("/tasks", params={"key": "k2"})).json()
    assert [t["id"] for t in by_key["items"]] == [ids[2]]
    by_state = (await api.get("/tasks", params={"state": "running"})).json()
    assert by_state["items"] == []
    by_type = (await api.get("/tasks", params={"type": "other"})).json()
    assert by_type["items"] == []
    bad_state = await api.get("/tasks", params={"state": "bogus"})
    assert bad_state.status_code == 422


@pytest.mark.usefixtures("published")
async def test_rest_reflects_a_running_workers_results(client, api, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        created = await api.post("/tasks", json={"type": "sleep", "input": {"n": 9}})
        task_id = created.json()["id"]
        await wait_until(lambda: _done(api, task_id))
    body = (await api.get(f"/tasks/{task_id}")).json()
    assert body["state"] == "succeeded"
    assert body["result"]["n"] == 9
    assert body["attempt"] == 1
    assert body["worker"]


async def _done(api, task_id):
    return (await api.get(f"/tasks/{task_id}")).json()["state"] == "succeeded"


@pytest.mark.usefixtures("published")
async def test_mcp_tools_mirror_the_rest_operations(client, server):
    async with mcp_session(server) as session:
        tools = await session.list_tools()
        assert [t.name for t in tools.tools] == [
            "list_task_types",
            "enqueue",
            "get_task",
            "list_tasks",
            "list_runs",
            "get_run",
            "cancel_run",
            "cancel",
            "pause",
            "resume",
            "requeue",
            "limits",
            "set_limit",
            "stats",
        ]
        assert all(t.input_schema["additionalProperties"] is False for t in tools.tools)
        types = await session.call_tool("list_task_types", {})
        assert not types.is_error
        assert types.structured_content["result"][0]["name"] == "sleep"
        created = await session.call_tool(
            "enqueue", {"type": "sleep", "input": {"n": 1}, "key": "mcp", "retries": 1}
        )
        assert not created.is_error
        task_id = created.structured_content["id"]
        duplicate = await session.call_tool(
            "enqueue", {"type": "sleep", "input": {"n": 2}, "key": "mcp"}
        )
        assert duplicate.structured_content["id"] == task_id
        got = await session.call_tool("get_task", {"id": task_id})
        assert got.structured_content["state"] == "queued"
        assert got.structured_content["input"] == {"n": 1}
        assert got.structured_content["max_attempts"] == 2
        listed = await session.call_tool("list_tasks", {"state": "queued"})
        assert [t["id"] for t in listed.structured_content["items"]] == [task_id]
        clamped = await session.call_tool("list_tasks", {"state": "queued", "limit": 0})
        assert [t["id"] for t in clamped.structured_content["items"]] == [task_id]
        assert clamped.structured_content["next"] == task_id
        cancelled = await session.call_tool("cancel", {"id": task_id})
        assert cancelled.structured_content == {"id": task_id, "state": "cancelled"}
        got = await session.call_tool("get_task", {"id": task_id})
        assert got.structured_content["reason"] == "cancelled"
        listed = await session.call_tool("list_tasks", {})
        assert listed.structured_content["items"][0]["reason"] == "cancelled"
        for name, args, text in [
            ("cancel", {"id": task_id}, "NotCancellable"),
            ("cancel", {"id": 424242}, "TaskNotFound"),
            ("get_task", {"id": 424242}, "TaskNotFound"),
            ("enqueue", {"type": "nope", "input": {}}, "UnknownTaskType"),
            ("enqueue", {"type": "bad\x00name", "input": {}}, "InvalidInput"),
            ("enqueue", {"type": "é" * 128, "input": {}}, "InvalidInput"),
            ("enqueue", {"type": "sleep", "input": {}, "priority": True}, "integer"),
            ("enqueue", {"type": "sleep", "input": {}, "retries": True}, "integer"),
            ("enqueue", {"type": "sleep", "input": {}, "retries": -1}, "InvalidInput"),
            ("enqueue", {"type": "sleep", "input": {"n": "x"}}, "InvalidInput"),
            ("enqueue", {"type": "sleep", "input": {}, "priority": 2**31}, "InvalidInput"),
            ("enqueue", {"type": "sleep", "input": {}, "key": "a\x00b"}, "InvalidInput"),
            (
                "enqueue",
                {"type": "sleep", "input": {}, "run_at": "2030-01-01T00:00:00"},
                "timezone",
            ),
            ("enqueue", {"type": "sleep", "input": {}, "run_at": FAR_RUN_AT}, "run_at must be"),
            ("enqueue", {"type": "sleep", "input": {}, "run_at": "5"}, "ISO 8601"),
            ("list_tasks", {"state": "bogus"}, "invalid state"),
            ("list_tasks", {"key": "a\x00b"}, "InvalidInput"),
            # A wrong name is never ignored: this task would start without its limit.
            ("enqueue", {"type": "sleep", "input": {}, "limitkey": "customer"}, "limitkey"),
            ("list_tasks", {"status": "queued"}, "status"),
            ("stats", {"type": "sleep"}, "type"),
        ]:
            result = await session.call_tool(name, args)
            assert result.is_error, name
            assert text in result.content[0].text
    assert (await client.get_task(task_id)).state is State.CANCELLED


async def test_mcp_takes_only_integers_as_ids(client, published, server):
    del published
    task_id = await client.enqueue(sleep_task, In())
    assert task_id == 1  # `true` is 1 for Pydantic
    async with mcp_session(server) as session:
        for wrong in (True, "1", 1.0):
            for name, args in (
                ("cancel", {"id": wrong}),
                ("requeue", {"id": wrong}),
                ("get_task", {"id": wrong}),
                ("get_run", {"id": wrong}),
                ("cancel_run", {"id": wrong}),
                ("list_runs", {"before": wrong}),
                ("list_tasks", {"run_id": wrong}),
                ("list_tasks", {"before": wrong}),
                ("list_tasks", {"limit": wrong}),
            ):
                result = await session.call_tool(name, args)
                assert result.is_error, (name, args)
                assert "valid integer" in result.content[0].text
    assert (await client.get_task(task_id)).state is State.QUEUED


async def test_rest_takes_only_digits_as_ids(client, api, published):
    del published
    task_id = await client.enqueue(sleep_task, In())
    for wrong in ("true", f"{task_id}.0", f"0_{task_id}", f"%20{task_id}", f"+{task_id}"):
        for method, path in (
            ("GET", f"/tasks/{wrong}"),
            ("GET", f"/runs/{wrong}"),
            ("POST", f"/runs/{wrong}/cancel"),
            ("POST", f"/tasks/{wrong}/cancel"),
            ("POST", f"/tasks/{wrong}/requeue"),
            ("GET", f"/tasks?before={wrong}"),
            ("GET", f"/tasks?run_id={wrong}"),
            ("GET", f"/runs?before={wrong}"),
            ("GET", f"/tasks?limit={wrong}"),
        ):
            response = await api.request(method, path)
            assert response.status_code == 422, (path, response.text)
    assert (await client.get_task(task_id)).state is State.QUEUED


@pytest.mark.usefixtures("published")
async def test_rest_refuses_a_run_at_that_no_list_could_read_again(api):
    for wrong in (FAR_RUN_AT, "0001-01-01T00:00:00+14:00", "2030-01-01T00:00:00", "5", 5, True):
        response = await api.post("/tasks", json={"type": "sleep", "input": {}, "run_at": wrong})
        assert response.status_code == 422, (wrong, response.text)
        assert "run_at" in response.text
    assert (await api.get("/tasks")).json()["items"] == []


@pytest.mark.usefixtures("published")
async def test_mcp_without_a_token_is_rejected(server):
    async with httpx.AsyncClient() as http:
        response = await http.post(
            server + "/mcp",
            json=INITIALIZE,
            headers={"Accept": "application/json, text/event-stream"},
        )
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


async def test_dashboard_serves_the_shell_and_alpine(server):
    async with httpx.AsyncClient(base_url=server) as anon:
        page = await anon.get("/")
        assert page.status_code == 200
        assert "text/html" in page.headers["content-type"]
        assert 'x-data="dashboard()"' in page.text
        assert 'data-testid="token-input"' in page.text
        assert "x-html" not in page.text  # the data of tasks is untrusted
        alpine = await anon.get("/static/alpine.min.js")
        assert alpine.status_code == 200
        assert "javascript" in alpine.headers["content-type"]
        assert len(alpine.content) > 10000


async def test_enqueue_enforces_json_schema_formats(client, api, conn):
    await client.store.publish_types(conn, [timed_task.spec])
    bad = await api.post("/tasks", json={"type": "timed", "input": {"at": "not-a-date"}})
    assert bad.status_code == 422
    assert "date-time" in bad.json()["detail"]
    good = await api.post("/tasks", json={"type": "timed", "input": {"at": "2030-01-02T03:04:05Z"}})
    assert good.status_code == 201


@pytest.mark.usefixtures("published")
async def test_body_limit_boundary_is_exact(api):
    limit = FAST_LIMIT
    prefix = b'{"type": "sleep", "input": {}'
    at_limit = prefix + b" " * (limit - len(prefix) - 1) + b"}"
    assert len(at_limit) == limit
    json_type = {"Content-Type": "application/json"}
    accepted = await api.post("/tasks", content=at_limit, headers=json_type)
    assert accepted.status_code == 201
    over = prefix + b" " * (limit - len(prefix)) + b"}"
    assert len(over) == limit + 1
    rejected = await api.post("/tasks", content=over, headers=json_type)
    assert rejected.status_code == 413


def test_the_server_never_runs_without_a_token(dsn):
    from fronta import ConfigurationError  # noqa: PLC0415
    from fronta.server import create_app  # noqa: PLC0415

    with pytest.raises(ConfigurationError, match="FRONTA_SERVER_TOKEN"):
        create_app(Client(settings=Settings(dsn=dsn, **FAST)))


@pytest.mark.usefixtures("published")
async def test_invalid_arguments_are_422_and_insert_nothing(api, conn):
    rejected = [
        {"type": "a\x00b", "input": {}},
        {"type": "é" * 128, "input": {}},
        {"type": "sleep", "input": {}, "priority": True},
        {"type": "sleep", "input": {}, "priority": "1"},
        {"type": "sleep", "input": {}, "priority": 2**31},
        {"type": "sleep", "input": {}, "retries": True},
        {"type": "sleep", "input": {}, "retries": -1},
        {"type": "sleep", "input": {}, "retries": 2**31 - 1},
        {"type": "sleep", "input": {}, "priority": -(2**31) - 1},
        {"type": "sleep", "input": {}, "key": "a\x00b"},
        {"type": "sleep", "input": {}, "limit_key": "\udcff"},
        {"type": "sleep", "input": {}, "limitkey": "customer"},
        {"type": "sleep", "input": {"key": "\udcff"}},
        {"type": "sleep", "input": {}, "key": "é" * 513},
    ]
    for body in rejected:
        # Sent as ASCII-escaped JSON: a lone surrogate has no UTF-8 form for httpx to encode.
        response = await api.post(
            "/tasks", content=json.dumps(body), headers={"Content-Type": "application/json"}
        )
        assert response.status_code == 422, (body, response.text)
    cur = await conn.execute("SELECT count(*) FROM fronta.tasks")
    assert (await cur.fetchone())[0] == 0
    accepted = [
        {"type": "sleep", "input": {}, "priority": 2**31 - 1},
        {"type": "sleep", "input": {}, "priority": -(2**31)},
        {"type": "sleep", "input": {}, "key": "é" * 512},
    ]
    for body in accepted:
        response = await api.post("/tasks", json=body)
        assert response.status_code == 201, (body, response.text)


class RecursiveInput(BaseModel):
    child: RecursiveInput | None = None


async def test_recursive_schema_input_is_rejected_without_crashing(client, api, conn):
    @task("recursive", input=RecursiveInput)
    async def recursive(ctx, inp):
        del ctx, inp

    await client.store.publish_types(conn, [recursive.spec])
    nested = {}
    for _ in range(180):
        nested = {"child": nested}
    response = await api.post("/tasks", json={"type": "recursive", "input": nested})
    assert response.status_code == 422
    assert "deeply nested" in response.json()["detail"]
    assert (await (await conn.execute("SELECT count(*) FROM fronta.tasks")).fetchone())[0] == 0


async def test_body_limit_allows_configured_metadata_and_payload(client, dsn, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    settings = Settings(dsn=dsn, server_token=TOKEN, payload_cap=1024, progress_cap=128 * 1024)
    app = create_app(Client(settings=settings))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {TOKEN}"},
        ) as api,
    ):
        metadata = "x" * (100 * 1024)
        response = await api.post(
            "/api/v1/tasks", json={"type": "sleep", "input": {}, "metadata": metadata}
        )
        assert response.status_code == 201, response.text
        row = await client.get_task(response.json()["id"])
        assert row.metadata == metadata


PROXY_HOST = "fronta.example.com"


@pytest_asyncio.fixture
async def proxied(dsn) -> AsyncIterator[str]:
    """A server whose MCP endpoint is reached through a proxy that keeps the public hostname."""
    port = free_port()
    settings = Settings(
        dsn=dsn,
        **{
            **FAST,
            "server_token": TOKEN,
            "server_port": port,
            "server_allowed_hosts": f"{PROXY_HOST}, api.example.com:8443",
            "server_allowed_origins": f"https://{PROXY_HOST}",
        },
    )
    async for base in serve(create_app(Client(settings=settings)), port):
        yield base


@pytest.mark.usefixtures("published")
async def test_mcp_behind_a_reverse_proxy_accepts_the_configured_names_only(proxied):
    async with (
        httpx.AsyncClient(headers={"Authorization": f"Bearer {TOKEN}", "Host": PROXY_HOST}) as http,
        streamable_http_client(proxied + "/mcp", http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        assert "enqueue" in [t.name for t in (await session.list_tools()).tools]
        created = await session.call_tool("enqueue", {"type": "sleep", "input": {"n": 1}})
        assert not created.is_error
    mcp = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    bearer = {"Authorization": f"Bearer {TOKEN}"}
    async with httpx.AsyncClient() as anon:
        for headers, status in [
            ({**mcp, **bearer, "Host": PROXY_HOST}, 200),
            ({**mcp, **bearer, "Host": "api.example.com:8443"}, 200),
            ({**mcp, **bearer, "Host": "127.0.0.1:9"}, 200),  # loopback stays allowed
            ({**mcp, **bearer, "Host": PROXY_HOST, "Origin": f"https://{PROXY_HOST}"}, 200),
            ({**mcp, **bearer, "Host": "evil.example.com"}, 421),
            ({**mcp, **bearer, "Host": PROXY_HOST, "Origin": "https://evil.example.com"}, 403),
            ({**mcp, "Host": PROXY_HOST}, 401),
        ]:
            response = await anon.post(proxied + "/mcp", json=INITIALIZE, headers=headers)
            assert response.status_code == status, (headers, response.status_code, response.text)
        rest = await anon.get(
            proxied + "/api/v1/task-types", headers={**bearer, "Host": PROXY_HOST}
        )
        assert rest.status_code == 200


@pytest.mark.usefixtures("published")
async def test_rest_and_mcp_show_a_type_that_nobody_has_published(client, api, server):
    await client.enqueue(progress_task, In())
    async with mcp_session(server) as session:
        shown = (await session.call_tool("stats", {})).structured_content
    for now in (shown, (await api.get("/stats")).json()):
        assert [(t["type"], t["waiting"]) for t in now["types"]] == [
            ("progress", "not_published"),
            ("sleep", None),
        ]
        assert (now["recent_failures"], now["last_failures"]) == (0, [])


@pytest.mark.usefixtures("published")
async def test_operator_rest_operations_and_metadata(api):
    assert (await api.post("/pause", json={"task": "sleep"})).json() == {"paused_types": ["sleep"]}
    assert (await api.get("/task-types")).json()[0]["paused"]
    created = await api.post(
        "/tasks", json={"type": "sleep", "input": {}, "metadata": {"trace": "rest"}}
    )
    task_id = created.json()["id"]
    body = (await api.get(f"/tasks/{task_id}")).json()
    assert (body["metadata"], body["waiting"]) == ({"trace": "rest"}, "paused")
    assert (await api.post(f"/tasks/{task_id}/requeue")).status_code == 409
    await api.post(f"/tasks/{task_id}/cancel")
    assert (await api.post(f"/tasks/{task_id}/requeue")).json()["state"] == "queued"
    now = (await api.get("/stats")).json()
    assert (now["types"][0]["queued_due"], now["types"][0]["waiting"]) == (1, "paused")
    assert [(p["task"], p["tag"]) for p in now["pauses"]] == [("sleep", None)]
    assert (await api.post("/resume", json={"task": "sleep"})).json() == {"paused_types": []}
    assert (await api.get("/stats")).json()["pauses"] == []
    assert (await api.post("/pause", json={"task": "absent"})).status_code == 404
    for wrong in ({}, {"task": "sleep", "tag": "external"}, {"type": "sleep"}, {"task": 1}):
        assert (await api.post("/pause", json=wrong)).status_code == 422, wrong
    assert (await api.post("/tasks/999999/requeue")).status_code == 404
    huge = await api.post(
        "/tasks", json={"type": "sleep", "input": {}, "metadata": "x" * (64 * 1024)}
    )
    assert huge.status_code == 413


async def test_a_resume_tells_that_a_tag_still_holds_the_type(client, conn, api):
    await client.store.publish_types(conn, [replace(sleep_task.spec, tags=("external",))])
    await client.pause(tag="external")
    still = await api.post("/resume", json={"task": "sleep"})
    assert still.json() == {"paused_types": ["sleep"]}
    over = await api.post("/resume", json={"tag": "external"})
    assert over.json() == {"paused_types": []}


async def test_limits_through_rest(client, conn, api):
    await client.store.publish_types(conn, [limited_task.spec])
    [service] = (await api.get("/limits")).json()
    assert (service["name"], service["is_set"], service["types"]) == ("service", False, ["limited"])
    values = {"rate": 600, "per": 60, "running_per_key": 2}
    service = (await api.post("/limits", json={"name": "service", **values})).json()
    assert service.items() >= {**values, "is_set": True, "burst": 1, "running": None}.items()
    assert (await api.get("/limits")).json()[0].items() >= values.items()
    for wrong in (
        {"running": 1},
        {"name": "service", "parallel": 1},
        {"name": "service", "running": "1"},
        {"name": "service", "running": True},
        {"name": "service", "running": 0},
        {"name": "service", "burst": 5},
        {"name": "service", "rate": 1, "per": 0},
        {"name": "service", "rate": 1, "per": 1e300},
        {"name": "a\x00b", "running": 1},
    ):
        response = await api.post("/limits", json=wrong)
        assert response.status_code == 422, (wrong, response.text)
    assert (await api.get("/limits")).json()[0].items() >= values.items()


@pytest.mark.usefixtures("published")
async def test_an_unknown_or_wrong_filter_is_422(api):
    response = await api.get("/tasks", params={"status": "failed"})
    assert response.status_code == 422
    assert response.json()["detail"] == "unknown query parameters: status"
    assert (await api.get("/stats", params={"type": "sleep"})).status_code == 422
    assert (await api.get("/tasks", params={"key": "a\x00b"})).status_code == 422
    assert (await api.get("/tasks", params={"key": "a", "limit": 1})).status_code == 200


@pytest.mark.usefixtures("published")
async def test_operator_mcp_operations_and_metadata(server):
    async with (
        httpx.AsyncClient(headers={"Authorization": f"Bearer {TOKEN}"}) as http,
        streamable_http_client(server + "/mcp", http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        names = {t.name for t in (await session.list_tools()).tools}
        assert {"pause", "resume", "requeue", "stats"} <= names
        paused = await session.call_tool("pause", {"task": "sleep"})
        assert paused.structured_content == {"paused_types": ["sleep"]}
        assert (await session.call_tool("pause", {"type": "sleep"})).is_error
        values = {"name": "service", "running": 3}
        limit = await session.call_tool("set_limit", values)
        assert limit.structured_content.items() >= values.items()
        assert (await session.call_tool("set_limit", {**values, "parallel": 3})).is_error
        assert (await session.call_tool("set_limit", {**values, "running": 0})).is_error
        shown = await session.call_tool("limits", {})
        assert shown.structured_content["result"][0].items() >= values.items()
        created = await session.call_tool(
            "enqueue", {"type": "sleep", "input": {}, "metadata": {"trace": "mcp"}}
        )
        task_id = json.loads(created.content[0].text)["id"]
        row = await session.call_tool("get_task", {"id": task_id})
        assert json.loads(row.content[0].text)["metadata"] == {"trace": "mcp"}
        assert (await session.call_tool("requeue", {"id": task_id})).is_error
        await session.call_tool("cancel", {"id": task_id})
        assert not (await session.call_tool("requeue", {"id": task_id})).is_error
        assert not (await session.call_tool("resume", {"task": "sleep"})).is_error
        assert not (await session.call_tool("stats", {})).is_error
        assert (
            await session.call_tool(
                "enqueue", {"type": "sleep", "input": {}, "metadata": "x" * (64 * 1024)}
            )
        ).is_error


def _fronta_without(package: str, *args: str) -> list[str]:
    """`fronta` in an environment where `package` is not installed."""
    program = f"import sys; sys.modules[{package!r}] = None; from fronta.cli import main; main()"
    return [sys.executable, "-c", program, *args]


@pytest.mark.parametrize("package", ["fastapi", "uvicorn"])
def test_without_its_packages_the_server_names_the_extra(package):
    done = subprocess.run(  # noqa: S603  # our own command
        _fronta_without(package, "server"), capture_output=True, text=True, timeout=60, check=False
    )
    message = "Error: the Fronta server needs pip install 'fronta[server]'\n"
    assert (done.returncode, done.stderr) == (1, message)


@pytest.mark.usefixtures("client")
async def test_a_server_without_the_extra_mcp_serves_the_rest(dsn):
    port = free_port()
    env = {**os.environ, "FRONTA_DSN": dsn, "FRONTA_SERVER_TOKEN": TOKEN}
    command = _fronta_without("mcp", "server", "--port", str(port))
    process = subprocess.Popen(command, env=env, stderr=subprocess.PIPE)  # noqa: S603
    try:
        bearer = {"Authorization": f"Bearer {TOKEN}"}
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", headers=bearer) as http:

            async def answers():
                try:
                    return (await http.get("/")).status_code == 200
                except httpx.HTTPError:
                    return False

            await wait_until(answers, timeout=30)
            assert (await http.get("/api/v1/stats")).status_code == 200
            response = await http.post("/mcp", json=INITIALIZE)
            assert response.status_code == 404
            assert "pip install 'fronta[mcp]'" in response.json()["detail"]
            anonymous = await http.post("/mcp", json=INITIALIZE, headers={"Authorization": ""})
            assert anonymous.status_code == 401
    finally:
        process.terminate()
        _, log = await asyncio.to_thread(process.communicate, timeout=30)
    assert b"pip install 'fronta[mcp]'" in log
