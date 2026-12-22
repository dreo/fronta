"""MCP tools (streamable HTTP), 1:1 with the REST operations. Needs the extra `mcp`."""

from __future__ import annotations

import functools
import logging
from dataclasses import asdict
from typing import TYPE_CHECKING, Annotated, Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import Field

from fronta.errors import FrontaError
from fronta.model import JSON, State
from fronta.server.service import UNAVAILABLE, first_line, parse_run_at

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from starlette.types import ASGIApp

    from fronta.config import Settings
    from fronta.server.service import Service

log = logging.getLogger(__name__)

Integer = Annotated[int, Field(strict=True)]
"""Pydantic reads `true` as 1, and `cancel` would stop task 1."""

_LOOPBACK_HOSTS = ("127.0.0.1:*", "localhost:*", "[::1]:*")
_LOOPBACK_ORIGINS = ("http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*")


def transport_security(settings: Settings) -> TransportSecuritySettings | None:
    """DNS-rebinding protection for the MCP endpoint: loopback plus the configured public names.

    With nothing configured the MCP SDK's own defaults apply: loopback hosts only on a loopback
    bind, no check on other binds. `FRONTA_SERVER_ALLOWED_HOSTS` / `_ORIGINS` add the names a
    reverse proxy forwards (a bare host also matches any port) while keeping the check enabled.
    """
    hosts = settings.allowed_hosts()
    origins = settings.allowed_origins()
    if not hosts and not origins:
        return None
    allowed_hosts = list(_LOOPBACK_HOSTS)
    for host in hosts:
        allowed_hosts.append(host)
        if not host.endswith(":*") and ":" not in host.rsplit("]", 1)[-1]:
            allowed_hosts.append(f"{host}:*")
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=[*_LOOPBACK_ORIGINS, *origins],
    )


def _strict(tool: Tool) -> Tool:
    """Refuse unknown arguments, also in the published schema.

    The SDK ignores them, and a task with a wrong `limit_key` would start without its limit.
    """
    arguments = tool.fn_metadata.arg_model
    arguments.model_config["extra"] = "forbid"
    arguments.model_rebuild(force=True)
    tool.parameters = arguments.model_json_schema(by_alias=True)
    return tool


def make_mcp(service: Service, body_limit: int) -> tuple[MCPServer[Any], ASGIApp]:
    """The MCP server over `service`, and its ASGI app, which answers exactly `/mcp`."""
    tools: list[Tool] = []

    def tool[**P, R](
        name: str, description: str
    ) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
        def register(function: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
            @functools.wraps(function)
            async def call(*args: P.args, **kwargs: P.kwargs) -> R:
                try:
                    return await function(*args, **kwargs)
                except (FrontaError, TimeoutError) as exc:
                    raise ToolError(f"{exc.__class__.__name__}: {exc}") from exc
                except service.client.store.TEMPORARY_ERRORS as exc:
                    log.warning(
                        "MCP tool %s: no answer from the database: %s", name, first_line(exc)
                    )
                    raise ToolError(UNAVAILABLE) from exc

            tools.append(_strict(Tool.from_function(call, name, description=description)))
            return call

        return register

    @tool(name="list_task_types", description="Published task types with their input schemas.")
    async def list_task_types() -> list[dict[str, Any]]:
        return await service.list_task_types()

    @tool(
        name="enqueue",
        description="Enqueue a task; returns its id (dedupe by key). It starts at most"
        " 1 + `retries` times; without `retries`, the number of its type counts.",
    )
    async def enqueue(  # noqa: PLR0913  # the operation's parameters, as specified
        type: str,
        input: dict[str, Any],
        *,
        retries: Integer | None = None,
        priority: Integer = 0,
        run_at: str | None = None,
        key: str | None = None,
        limit_key: str | None = None,
        metadata: JSON = None,
    ) -> dict[str, int]:
        task_id = await service.enqueue(
            type,
            input,
            retries=retries,
            priority=priority,
            run_at=parse_run_at(run_at),
            key=key,
            limit_key=limit_key,
            metadata=metadata,
        )
        return {"id": task_id}

    @tool(
        name="get_task",
        description="One task with its input, result, error and progress. `reason`: why its last"
        " attempt ended; `waiting`: why it cannot start now.",
    )
    async def get_task(id: Integer) -> dict[str, Any]:
        return asdict(await service.client.get_task(id))

    @tool(name="list_tasks", description="Task summaries, newest first; keyset by `before`.")
    async def list_tasks(  # noqa: PLR0913  # the operation's parameters, as specified
        *,
        type: str | None = None,
        state: str | None = None,
        key: str | None = None,
        run_id: Integer | None = None,
        before: Integer | None = None,
        limit: Integer | None = None,
    ) -> dict[str, Any]:
        try:
            selected = None if state is None else State(state)
        except ValueError as exc:
            raise ToolError(f"invalid state {state!r}") from exc
        return await service.list_tasks(
            type=type, state=selected, key=key, run_id=run_id, before=before, limit=limit
        )

    @tool(
        name="list_runs",
        description="Workflow runs, newest first; keyset by `before`. `key` is the name that the"
        " application gave the run, `id` the number for get_run and list_tasks(run_id).",
    )
    async def list_runs(
        workflow: str | None = None,
        key: str | None = None,
        before: Integer | None = None,
        limit: Integer | None = None,
    ) -> dict[str, Any]:
        return await service.list_runs(workflow, key, before, limit)

    @tool(
        name="get_run",
        description="One workflow run: its state, the last error of the workflow code (`failures`"
        " in a row, next try at `not_before`), its `tasks` by state, and the `events` (finished"
        " tasks) that wait for the workflow code.",
    )
    async def get_run(id: Integer) -> dict[str, Any]:
        return await service.get_run(id)

    @tool(
        name="cancel_run",
        description="Cancel all open tasks of a workflow run and close it for good: nobody can"
        " start the run or its tasks again.",
    )
    async def cancel_run(id: Integer) -> dict[str, Any]:
        await service.client.cancel_run(id)
        return {"id": id, "cancelled": True}

    @tool(name="cancel", description="Cancel a queued task at once or a running one soon.")
    async def cancel(id: Integer) -> dict[str, Any]:
        state = await service.client.cancel(id)
        return {"id": id, "state": state.value}

    @tool(
        name="pause",
        description="Start no more tasks of one task type (`task`) or of all types with one"
        " `tag`. Running tasks continue.",
    )
    async def pause(task: str | None = None, tag: str | None = None) -> dict[str, list[str]]:
        return await service.set_paused(task=task, tag=tag, paused=True)

    @tool(
        name="resume",
        description="End one pause of a task type (`task`) or a `tag`. Returns the types that are"
        " still paused.",
    )
    async def resume(task: str | None = None, tag: str | None = None) -> dict[str, list[str]]:
        return await service.set_paused(task=task, tag=tag, paused=False)

    @tool(
        name="requeue",
        description="Start a failed or cancelled task once more, without further retries.",
    )
    async def requeue(id: Integer) -> dict[str, Any]:
        await service.client.requeue(id)
        return {"id": id, "state": "queued"}

    @tool(
        name="limits",
        description="All limits with their numbers and their use now. With `is_set` false, the"
        " tasks of its `types` wait until somebody calls set_limit.",
    )
    async def limits() -> list[dict[str, Any]]:
        return await service.limits()

    @tool(
        name="set_limit",
        description="Create a limit or replace ALL its values: `rate` starts in `per` seconds, up"
        " to `burst` at the same moment; `running` tasks at once, `running_per_key` for each"
        " limit_key. Without numbers: no restriction.",
    )
    async def set_limit(  # noqa: PLR0913  # the operation's parameters, as specified
        name: str,
        *,
        rate: Annotated[float | None, Field(strict=True)] = None,
        per: Annotated[float, Field(strict=True)] = 1.0,
        burst: Integer | None = None,
        running: Integer | None = None,
        running_per_key: Integer | None = None,
    ) -> dict[str, Any]:
        return await service.set_limit(
            name,
            rate=rate,
            per=per,
            burst=burst,
            running=running,
            running_per_key=running_per_key,
        )

    @tool(
        name="stats",
        description="What the queue does now: for each task type its active tasks and why the"
        " due ones wait, all pauses, the last failures, and the backlog of each subscription and"
        " workflow.",
    )
    async def stats() -> dict[str, Any]:
        return await service.stats()

    mcp: MCPServer[Any] = MCPServer(
        "fronta",
        instructions="Enqueue, inspect and cancel Fronta tasks. Task types list the input schema.",
        tools=tools,
    )
    app = mcp.streamable_http_app(
        streamable_http_path="/mcp",
        max_request_body_size=body_limit,
        transport_security=transport_security(service.settings),
        host=service.settings.server_host,
    )
    return mcp, app
