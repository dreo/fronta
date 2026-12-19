"""What REST and MCP add to the client: enqueue by name, checked against the published schema."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator

from fronta import codec
from fronta.client import encode_metadata
from fronta.errors import InvalidInput, PayloadTooLarge, UnknownTaskType
from fronta.model import JSON, NewTask, Policy

_VALIDATOR_CACHE_SIZE = 128
"""Compiled schema validators kept per fingerprint (a republish changes the fingerprint)."""

if TYPE_CHECKING:
    from datetime import datetime

    from fronta.client import Client
    from fronta.model import State, TaskRow, TaskSummary, TaskTypeRow


def task_to_dict(row: TaskRow) -> dict[str, Any]:
    data = asdict(row)
    data["state"] = row.state.value
    data["token"] = None  # never expose the execution token
    return data


def summary_to_dict(row: TaskSummary) -> dict[str, Any]:
    data = asdict(row)
    data["state"] = row.state.value
    return data


def task_type_to_dict(row: TaskTypeRow) -> dict[str, Any]:
    return {
        "name": row.name,
        "executor": row.executor.value,
        "input_schema": row.input_schema,
        "output_schema": row.output_schema,
        "policy": row.policy.to_json(),
        "fingerprint": row.fingerprint,
        "updated_at": row.updated_at,
        "paused": row.paused,
    }


class Service:
    """The control plane shared by REST and MCP. `start()` opens the client, `stop()` closes it."""

    def __init__(self, client: Client) -> None:
        self.client = client
        self.settings = client.settings
        self._validators: dict[str, Draft202012Validator] = {}

    async def start(self) -> None:
        await self.client.open()
        try:
            async with (
                asyncio.timeout(self.settings.connect_timeout_s),
                self.client.store.short() as tx,
            ):
                await self.client.store.check_schema(tx)
        except BaseException:
            await self.client.close()
            raise

    async def stop(self) -> None:
        await self.client.close()

    async def list_task_types(self) -> list[TaskTypeRow]:
        async with self.client.store.short() as tx:
            return await self.client.store.get_task_types(tx)

    async def enqueue(  # noqa: PLR0913  # the operation's parameters, as specified
        self,
        task_type: str,
        input: dict[str, Any],
        *,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        concurrency_key: str | None = None,
        metadata: JSON = None,
    ) -> int:
        try:
            encoded = codec.encode_capped(input, self.settings.payload_cap, "payload")
        except codec.OverCap as exc:
            raise PayloadTooLarge(str(exc)) from exc
        except codec.Unstorable as exc:
            raise InvalidInput(str(exc)) from exc
        new = NewTask(
            type=task_type,
            input_json=encoded,
            policy=Policy(),
            priority=priority,
            run_at=run_at,
            key=key,
            concurrency_key=concurrency_key,
            metadata_json=encode_metadata(metadata, self.settings.progress_cap),
        )
        async with self.client.store.short() as tx:
            row = await self.client.store.get_task_type(tx, task_type)
        if row is None:
            msg = f"unknown task type {task_type!r}"
            raise UnknownTaskType(msg)
        self._validate(row, input)
        return await self.client._enqueue(replace(new, policy=row.policy))

    def _validate(self, row: TaskTypeRow, input: dict[str, Any]) -> None:
        validator = self._validators.get(row.fingerprint)
        if validator is None:
            validator = Draft202012Validator(
                row.input_schema, format_checker=Draft202012Validator.FORMAT_CHECKER
            )
            if len(self._validators) >= _VALIDATOR_CACHE_SIZE:
                self._validators.pop(next(iter(self._validators)))
            self._validators[row.fingerprint] = validator
        try:
            errors = sorted(validator.iter_errors(input), key=lambda e: list(e.path))
        except RecursionError as exc:
            raise InvalidInput("input is too deeply nested to validate") from exc
        if errors:
            details = "; ".join(
                f"{'/'.join(str(p) for p in e.path) or '<root>'}: {e.message}" for e in errors[:5]
            )
            msg = f"input does not match the schema of {row.name!r}: {details}"
            raise InvalidInput(msg)

    async def list_tasks(
        self,
        type: str | None,
        state: State | None,
        key: str | None,
        before: int | None,
        limit: int | None,
    ) -> dict[str, Any]:
        page = self.settings.list_page_size if limit is None else limit
        page = min(max(page, 1), self.settings.list_page_max)
        items = await self.client.list_tasks(
            type=type, state=state, key=key, before=before, limit=page
        )
        return {
            "items": [summary_to_dict(row) for row in items],
            "next": items[-1].id if len(items) == page else None,
        }
