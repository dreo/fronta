"""MCP tools (streamable HTTP), 1:1 with the REST operations."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field

from fronta.errors import FrontaError
from fronta.model import JSON, State
from fronta.server.service import task_to_dict

if TYPE_CHECKING:
    from collections.abc import Iterator

    from fronta.server.service import Service


@contextmanager
def _tool_errors() -> Iterator[None]:
    try:
        yield
    except FrontaError as exc:
        raise ToolError(f"{exc.__class__.__name__}: {exc}") from exc


def _parse_run_at(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        msg = f"run_at must be an ISO 8601 timestamp, got {value!r}"
        raise ToolError(msg) from exc
    if parsed.tzinfo is None:
        msg = "run_at must carry a timezone offset"
        raise ToolError(msg)
    return parsed


def make_mcp(service: Service) -> MCPServer[Any]:
    """The MCP server exposing the control plane over `service`."""
    mcp: MCPServer[Any] = MCPServer(
        "fronta",
        instructions="Enqueue, inspect and cancel Fronta tasks. Task types list the input schema.",
    )

    @mcp.tool(name="list_task_types", description="Published task types with their input schemas.")
    async def list_task_types() -> list[dict[str, Any]]:
        return await service.list_task_types()

    @mcp.tool(
        name="enqueue",
        description="Enqueue a task; returns its id (dedupe by key). It starts at most"
        " 1 + `retries` times.",
    )
    async def enqueue(  # noqa: PLR0913  # the operation's parameters, as specified
        type: str,
        input: dict[str, Any],
        *,
        retries: Annotated[int, Field(strict=True)] = 0,
        priority: Annotated[int, Field(strict=True)] = 0,
        run_at: str | None = None,
        key: str | None = None,
        concurrency_key: str | None = None,
        metadata: JSON = None,
    ) -> dict[str, int]:
        with _tool_errors():
            task_id = await service.enqueue(
                type,
                input,
                retries=retries,
                priority=priority,
                run_at=_parse_run_at(run_at),
                key=key,
                concurrency_key=concurrency_key,
                metadata=metadata,
            )
        return {"id": task_id}

    @mcp.tool(
        name="get_task", description="One task with its input, result, reason, error and progress."
    )
    async def get_task(id: int) -> dict[str, Any]:
        with _tool_errors():
            return task_to_dict(await service.client.get_task(id))

    @mcp.tool(name="list_tasks", description="Task summaries, newest first; keyset by `before`.")
    async def list_tasks(
        type: str | None = None,
        state: str | None = None,
        key: str | None = None,
        before: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        try:
            selected = None if state is None else State(state)
        except ValueError as exc:
            raise ToolError(f"invalid state {state!r}") from exc
        return await service.list_tasks(type, selected, key, before, limit)

    @mcp.tool(name="cancel", description="Cancel a queued task at once or a running one soon.")
    async def cancel(id: int) -> dict[str, Any]:
        with _tool_errors():
            state = await service.client.cancel(id)
        return {"id": id, "state": state.value}

    @mcp.tool(name="pause", description="Pause new admissions of a task type.")
    async def pause(type: str) -> dict[str, bool]:
        with _tool_errors():
            await service.client.pause(task=type)
        return {"paused": True}

    @mcp.tool(name="resume", description="Resume admissions of a task type.")
    async def resume(type: str) -> dict[str, bool]:
        with _tool_errors():
            await service.client.resume(task=type)
        return {"paused": False}

    @mcp.tool(
        name="requeue",
        description="Start a failed or cancelled task once more, without further retries.",
    )
    async def requeue(id: int) -> dict[str, Any]:
        with _tool_errors():
            await service.client.requeue(id)
        return {"id": id, "state": "queued"}

    @mcp.tool(name="stats", description="Queue counts, oldest due work and subscription backlog.")
    async def stats() -> dict[str, Any]:
        return await service.client.stats()

    return mcp
