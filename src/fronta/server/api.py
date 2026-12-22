"""REST API under `/api/v1`, 1:1 with the MCP tools."""

from __future__ import annotations

import re
from dataclasses import asdict
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from fronta.model import JSON, MAX_PRIORITY, MAX_RETRIES, MIN_PRIORITY, State
from fronta.server.service import Service, parse_run_at


def _digits(value: object) -> object:
    """Pydantic also reads `1_0` as 10 and `1.0` as 1."""
    if isinstance(value, str) and not re.fullmatch(r"-?[0-9]+", value):
        msg = "must be an integer"
        raise ValueError(msg)
    return value


Integer = Annotated[int, BeforeValidator(_digits)]
"""An integer in a path or a query."""


def get_service(request: Request) -> Service:
    service: Service = request.app.state.service
    return service


def known_query(request: Request) -> None:
    """A filter with a wrong name would silently answer another question."""
    known = {param.alias for param in request.scope["route"].dependant.query_params}
    if unknown := sorted(set(request.query_params) - known):
        raise HTTPException(422, f"unknown query parameters: {', '.join(unknown)}")


router = APIRouter(prefix="/api/v1", dependencies=[Depends(known_query)])


class EnqueueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a wrong `limit_key` would start without its limit

    type: str = Field(min_length=1, max_length=255)
    input: dict[str, Any]
    retries: int | None = Field(None, strict=True, ge=0, le=MAX_RETRIES)
    priority: int = Field(0, strict=True, ge=MIN_PRIORITY, le=MAX_PRIORITY)
    run_at: str | None = Field(None, json_schema_extra={"format": "date-time"})
    key: str | None = Field(None, min_length=1, max_length=1024)
    limit_key: str | None = Field(None, min_length=1, max_length=1024)
    metadata: JSON = None


class SetLimitRequest(BaseModel):
    """`Client.set_limit`; `per` is in seconds."""

    model_config = ConfigDict(extra="forbid", strict=True)

    name: str
    rate: float | None = None
    per: float = 1.0
    burst: int | None = None
    running: int | None = None
    running_per_key: int | None = None


class PauseRequest(BaseModel):
    """Exactly one of both."""

    model_config = ConfigDict(extra="forbid", strict=True)

    task: str | None = None
    tag: str | None = None


@router.get("/openapi.json", include_in_schema=False)
async def openapi(request: Request) -> dict[str, Any]:
    description: dict[str, Any] = request.app.openapi()
    return description


@router.get("/task-types")
async def list_task_types(
    service: Annotated[Service, Depends(get_service)],
) -> list[dict[str, Any]]:
    return await service.list_task_types()


@router.post("/tasks", status_code=status.HTTP_201_CREATED)
async def enqueue(
    body: EnqueueRequest, service: Annotated[Service, Depends(get_service)]
) -> dict[str, int]:
    task_id = await service.enqueue(
        body.type,
        body.input,
        retries=body.retries,
        priority=body.priority,
        run_at=parse_run_at(body.run_at),
        key=body.key,
        limit_key=body.limit_key,
        metadata=body.metadata,
    )
    return {"id": task_id}


@router.get("/tasks/{task_id}")
async def get_task(
    task_id: Integer, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    return asdict(await service.client.get_task(task_id))


@router.get("/tasks")
async def list_tasks(  # noqa: PLR0913  # the filters, as specified
    *,
    service: Annotated[Service, Depends(get_service)],
    type: Annotated[str | None, Query(alias="type")] = None,
    state: State | None = None,
    key: str | None = None,
    run_id: Integer | None = None,
    before: Integer | None = None,
    limit: Integer | None = None,
) -> dict[str, Any]:
    return await service.list_tasks(
        type=type, state=state, key=key, run_id=run_id, before=before, limit=limit
    )


@router.get("/runs")
async def list_runs(
    *,
    service: Annotated[Service, Depends(get_service)],
    workflow: str | None = None,
    key: str | None = None,
    before: Integer | None = None,
    limit: Integer | None = None,
) -> dict[str, Any]:
    return await service.list_runs(workflow, key, before, limit)


@router.get("/runs/{run_id}")
async def get_run(
    run_id: Integer, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    return await service.get_run(run_id)


@router.post("/runs/{run_id}/cancel")
async def cancel_run(
    run_id: Integer, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    await service.client.cancel_run(run_id)
    return {"id": run_id, "cancelled": True}


@router.post("/tasks/{task_id}/cancel")
async def cancel(
    task_id: Integer, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    state = await service.client.cancel(task_id)
    return {"id": task_id, "state": state.value}


@router.post("/tasks/{task_id}/requeue")
async def requeue(
    task_id: Integer, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    await service.client.requeue(task_id)
    return {"id": task_id, "state": "queued"}


@router.post("/pause")
async def pause(
    body: PauseRequest, service: Annotated[Service, Depends(get_service)]
) -> dict[str, list[str]]:
    return await service.set_paused(task=body.task, tag=body.tag, paused=True)


@router.post("/resume")
async def resume(
    body: PauseRequest, service: Annotated[Service, Depends(get_service)]
) -> dict[str, list[str]]:
    return await service.set_paused(task=body.task, tag=body.tag, paused=False)


@router.get("/limits")
async def limits(service: Annotated[Service, Depends(get_service)]) -> list[dict[str, Any]]:
    return await service.limits()


@router.post("/limits")
async def set_limit(
    body: SetLimitRequest, service: Annotated[Service, Depends(get_service)]
) -> dict[str, Any]:
    return await service.set_limit(**body.model_dump())


@router.get("/stats")
async def stats(service: Annotated[Service, Depends(get_service)]) -> dict[str, Any]:
    return await service.stats()
