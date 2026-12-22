"""What REST and MCP add to the client: enqueue by name, checked against the published schema."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator

from fronta import codec
from fronta.client import encode_metadata
from fronta.errors import InvalidInput, PayloadTooLarge, UnknownTaskType
from fronta.model import JSON, NewTask, period

UNAVAILABLE = "the database does not answer in time: try again"

_VALIDATOR_CACHE_SIZE = 128
"""Compiled schema validators kept per fingerprint (a republish changes the fingerprint)."""

if TYPE_CHECKING:
    from fronta.client import Client
    from fronta.model import LimitRow, RunRow, State, TaskTypeRow


def _limit_to_dict(row: LimitRow) -> dict[str, Any]:
    return {**asdict(row), "per": row.per.total_seconds()}


def _run_summary(run: RunRow) -> dict[str, Any]:
    """Without the two values that can be large: the state and the traceback."""
    error = run.error and {k: v for k, v in run.error.items() if k != "traceback"}
    row = {**asdict(run), "error": error}
    del row["state"]
    return row


def _listing(items: list[dict[str, Any]], page: int) -> dict[str, Any]:
    return {"items": items, "next": items[-1]["id"] if len(items) == page else None}


def first_line(exc: Exception) -> str:
    """Errors of a database have hints and a position in more lines."""
    return f"{type(exc).__name__}: {str(exc).partition(chr(10))[0]}"


def parse_run_at(value: str | None) -> datetime | None:
    """Only ISO 8601 text: a number could mean seconds or milliseconds."""
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        msg = f"run_at must be an ISO 8601 timestamp, got {value!r}"
        raise InvalidInput(msg) from exc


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

    async def list_task_types(self) -> list[dict[str, Any]]:
        async with self.client.store.short() as tx:
            return [asdict(row) for row in await self.client.store.get_task_types(tx)]

    async def set_paused(
        self, *, task: str | None, tag: str | None, paused: bool
    ) -> dict[str, list[str]]:
        """Answers with all paused types: after a resume, another pause can still hold a type."""
        if (task is None) == (tag is None):
            msg = "give exactly one of `task` and `tag`"
            raise InvalidInput(msg)
        store = self.client.store
        async with store.short() as tx:
            types, pauses = await store.get_task_types(tx), await store.pauses(tx)
        # A wrong name is an error here: nobody reads the warning in the log.
        if not any(task == t.name or tag in t.tags for t in types) and not any(
            (task, tag) == (p.task, p.tag) for p in pauses
        ):
            what = f"task type {task!r}" if tag is None else f"task type with the tag {tag!r}"
            msg = f"no worker has published a {what}"
            raise UnknownTaskType(msg)
        await (self.client.pause if paused else self.client.resume)(task=task, tag=tag)
        async with store.short() as tx:
            types = await store.get_task_types(tx)
        return {"paused_types": [t.name for t in types if t.paused]}

    async def limits(self) -> list[dict[str, Any]]:
        return [_limit_to_dict(row) for row in await self.client.limits()]

    async def set_limit(  # noqa: PLR0913  # the operation's parameters, as specified
        self,
        name: str,
        *,
        rate: float | None = None,
        per: float = 1.0,
        burst: int | None = None,
        running: int | None = None,
        running_per_key: int | None = None,
    ) -> dict[str, Any]:
        """Answers with the limit as it is now, for example with the default burst."""
        await self.client.set_limit(
            name,
            rate=rate,
            per=period(per),
            burst=burst,
            running=running,
            running_per_key=running_per_key,
        )
        return next(row for row in await self.limits() if row["name"] == name)

    async def stats(self) -> dict[str, Any]:
        return asdict(await self.client.stats())

    async def _task_type(self, name: str) -> TaskTypeRow:
        async with self.client.store.short() as tx:
            row = await self.client.store.get_task_type(tx, name)
        if row is None:
            msg = f"unknown task type {name!r}"
            raise UnknownTaskType(msg)
        return row

    async def enqueue(  # noqa: PLR0913  # the operation's parameters, as specified
        self,
        task_type: str,
        input: dict[str, Any],
        *,
        retries: int | None = None,
        priority: int = 0,
        run_at: datetime | None = None,
        key: str | None = None,
        limit_key: str | None = None,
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
            retries=0 if retries is None else retries,
            priority=priority,
            run_at=run_at,
            key=key,
            limit_key=limit_key,
            metadata_json=encode_metadata(metadata, self.settings.progress_cap),
        )
        published = await self._task_type(task_type)
        self._validate(published, input)
        if retries is None:
            new = replace(new, retries=published.retries)
        return await self.client._enqueue(new)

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

    async def list_tasks(  # noqa: PLR0913  # the operation's parameters, as specified
        self,
        *,
        type: str | None,
        state: State | None,
        key: str | None,
        run_id: int | None,
        before: int | None,
        limit: int | None,
    ) -> dict[str, Any]:
        page = self._page(limit)
        items = await self.client.list_tasks(
            type=type, state=state, key=key, run_id=run_id, before=before, limit=page
        )
        return _listing([asdict(row) for row in items], page)

    async def list_runs(
        self, workflow: str | None, key: str | None, before: int | None, limit: int | None
    ) -> dict[str, Any]:
        page = self._page(limit)
        runs = await self.client.list_runs(workflow=workflow, id=key, before=before, limit=page)
        return _listing([_run_summary(run) for run in runs], page)

    async def get_run(self, run_id: int) -> dict[str, Any]:
        detail = await self.client._get_run(run_id)
        return {**asdict(detail.run), "events": detail.events, "tasks": detail.tasks}

    def _page(self, limit: int | None) -> int:
        page = self.settings.list_page_size if limit is None else limit
        return min(max(page, 1), self.settings.list_page_max)
