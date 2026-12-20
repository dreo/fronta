"""`fronta` command line: `db`, `worker`, `server`, and what an operator needs."""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import re
import sys
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING

import click
from pydantic import ValidationError

from fronta.client import Client
from fronta.config import Settings
from fronta.errors import ConfigurationError, FrontaError, InvalidInput
from fronta.model import State, Waiting, period
from fronta.worker import Worker

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence

    from fronta.model import LimitRow, RunRow

log = logging.getLogger(__name__)


def configure_logging() -> None:
    """Our loggers follow `LOG_LEVEL_OURS` (default INFO), libraries `LOG_LEVEL_LIBS` (WARNING)."""
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL_LIBS", "WARNING").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    logging.getLogger("fronta").setLevel(os.environ.get("LOG_LEVEL_OURS", "INFO").upper())


def load_object(target: str, expected: type) -> object:
    """Import `module:attr` (the current directory is importable, as with uvicorn)."""
    module_name, sep, attr = target.partition(":")
    if not sep or not module_name or not attr:
        msg = f"expected module:attr, got {target!r}"
        raise click.BadParameter(msg)
    cwd = str(Path.cwd())
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        msg = f"cannot import {module_name!r}: {exc}"
        raise click.BadParameter(msg) from exc
    try:
        obj = getattr(module, attr)
    except AttributeError as exc:
        msg = f"{module_name!r} has no attribute {attr!r}"
        raise click.BadParameter(msg) from exc
    if not isinstance(obj, expected):
        msg = f"{target} is {type(obj).__name__}, expected {expected.__name__}"
        raise click.BadParameter(msg)
    return obj


def integer(value: str | int) -> int:
    """`int` also reads `1_0` as 10."""
    if not re.fullmatch(r"[-+]?[0-9]+", str(value)):
        msg = f"{value!r} is not an integer"
        raise click.BadParameter(msg)
    return int(value)


def number(value: str | float) -> float:
    """`float` also reads `1_0` as 10."""
    if not re.fullmatch(r"[-+]?[0-9.]+(e[-+]?[0-9]+)?", str(value)):
        msg = f"{value!r} is not a number"
        raise click.BadParameter(msg)
    return float(value)


@click.group()
@click.version_option(package_name="fronta")
def main() -> None:
    """Fronta: a task queue on PostgreSQL or SQLite."""


@main.group()
def db() -> None:
    """Database administration."""


@db.command("init")
@click.option(
    "--dsn", envvar="FRONTA_DSN", required=True, help="Address of the database (or FRONTA_DSN)."
)
@click.option(
    "--timeout",
    default=300.0,
    type=click.FloatRange(min=0.001),
    envvar="FRONTA_STATEMENT_TIMEOUT_S",
    show_default=True,
    help="Seconds allowed for schema initialization, including lock waits.",
)
def db_init(dsn: str, timeout: float) -> None:
    """Create the `fronta` schema (idempotent)."""
    try:
        settings = Settings(dsn=dsn, statement_timeout_s=timeout)  # type: ignore[call-arg]  # Field defaults
    except ValidationError as exc:
        raise click.ClickException(f"invalid settings: {exc}") from exc
    client = Client(settings=settings)
    try:
        asyncio.run(client.init())
    except client.store.ERRORS as exc:
        raise click.ClickException(f"database error: {exc}") from exc
    except ConfigurationError as exc:  # the database belongs to a newer release
        raise click.ClickException(str(exc)) from exc
    click.echo("fronta schema is ready")


@db.command("sql")
def db_sql() -> None:
    """Print the complete, transactional PostgreSQL schema DDL for a database administrator."""
    from fronta.postgres import schema_sql  # noqa: PLC0415  # SQLite needs no PostgreSQL driver

    click.echo("BEGIN;\n" + schema_sql() + "COMMIT;")


@main.command()
@click.argument("target")
def worker(target: str) -> None:
    """Run the worker TARGET (`module:attr`, a `fronta.Worker`) until SIGTERM/SIGINT."""
    configure_logging()
    instance = load_object(target, Worker)
    assert isinstance(instance, Worker)  # noqa: S101  # narrowed by load_object
    try:
        settings = instance.client.settings  # FRONTA_* is read here, not at the import
    except ValidationError as exc:
        raise click.ClickException(f"invalid settings: {exc}") from exc
    log.info("worker target %s, concurrency %d", target, settings.concurrency)
    try:
        sys.exit(asyncio.run(instance.run()))
    except instance.client.store.TEMPORARY_ERRORS as exc:  # could not reach the database at start
        raise click.ClickException(f"database unavailable: {exc}") from exc
    except ConfigurationError as exc:  # e.g. no FRONTA_DSN
        raise click.ClickException(str(exc)) from exc


@main.command()
@click.option(
    "--host", default=None, help="Bind address (default FRONTA_SERVER_HOST or 127.0.0.1)."
)
@click.option(
    "--port", default=None, type=integer, help="Port (default FRONTA_SERVER_PORT or 8000)."
)
def server(host: str | None, port: int | None) -> None:
    """Serve the dashboard, the REST API and, with `fronta[mcp]`, the MCP endpoint."""
    configure_logging()
    try:
        from fronta.server import serve  # noqa: PLC0415  # the extra `server`
    except ModuleNotFoundError:
        raise  # a broken installation
    except ImportError as exc:  # it names the extra
        raise click.ClickException(str(exc)) from exc
    overrides = {
        k: v for k, v in {"server_host": host, "server_port": port}.items() if v is not None
    }
    try:
        settings = Settings()  # type: ignore[call-arg]  # mypy misses pydantic Field defaults
        if overrides:
            settings = Settings(**{**settings.model_dump(), **overrides})  # re-validated
    except ValidationError as exc:
        raise click.ClickException(f"invalid settings: {exc}") from exc
    client = Client(settings=settings)
    unavailable: tuple[type[Exception], ...] = (TimeoutError, *client.store.TEMPORARY_ERRORS)
    try:
        serve(client)
    except unavailable as exc:
        raise click.ClickException(f"database unavailable: {exc}") from exc
    except ConfigurationError as exc:
        raise click.ClickException(str(exc)) from exc


def _operate[T](dsn: str, operation: Callable[[Client], Awaitable[T]]) -> T:
    """Run one operation on the database and report what goes wrong without a traceback."""
    configure_logging()

    async def run() -> T:
        async with client:
            async with client.store.short() as tx:
                await client.store.check_schema(tx)
            return await operation(client)

    try:
        client = Client(dsn)
        unavailable: tuple[type[Exception], ...] = (TimeoutError, *client.store.ERRORS)
    except ValidationError as exc:
        raise click.ClickException(f"invalid settings: {exc}") from exc
    try:
        return asyncio.run(run())
    except InvalidInput as exc:
        raise click.UsageError(str(exc)) from exc
    except unavailable as exc:
        raise click.ClickException(f"database error: {exc}") from exc
    except FrontaError as exc:
        raise click.ClickException(str(exc)) from exc


_dsn = click.option(
    "--dsn", envvar="FRONTA_DSN", required=True, help="Address of the database (or FRONTA_DSN)."
)


def _clean(value: object) -> str:
    """One line for the terminal: names and keys are data, and can hold control characters."""
    return "".join(c if c.isprintable() else "\N{REPLACEMENT CHARACTER}" for c in str(value))


def _table(head: Sequence[str], rows: Iterable[Sequence[object]]) -> None:
    lines = [head, *([_clean("-" if v is None else v) for v in row] for row in rows)]
    widths = [max(map(len, column)) for column in zip(*lines, strict=True)]
    for line in lines:
        click.echo("  ".join(v.ljust(w) for v, w in zip(line, widths, strict=True)).rstrip())


def _describe(limit: LimitRow) -> str:
    if not limit.is_set:
        return "NOT SET, so its tasks wait"
    parts = []
    if limit.rate is not None:
        wait = limit.next_start_s or 0
        start = f"next in {wait:.3g} s" if wait > 0 else "can start now"
        per = f"{limit.per.total_seconds():g} s"
        parts.append(f"{limit.rate:g} starts in {per}, burst {limit.burst} ({start})")
    if limit.running is not None:
        parts.append(f"{limit.running} running (now {limit.running_now})")
    if limit.running_per_key is not None:
        parts.append(
            f"{limit.running_per_key} running for each limit key (now {limit.full_keys} full)"
        )
    return "; ".join(parts) or f"no restriction (now {limit.running_now} running)"


async def _show_limits(client: Client, name: str | None = None) -> None:
    for limit in await client.limits():
        if name in (None, limit.name):
            types = ", ".join(limit.types) or "no task type so far"
            click.echo(_clean(f"{limit.name}: {_describe(limit)}; used by: {types}"))


@main.group()
def limit() -> None:
    """Limits of task types (`limit=` of a task definition)."""


@limit.command("set")
@click.argument("name")
@click.option("--rate", type=number, help="Starts in each period.")
@click.option("--per", type=number, default=1.0, show_default=True, help="The period in seconds.")
@click.option(
    "--burst", type=integer, help="Starts at the same moment.  [default: 0.1 s of the rate]"
)
@click.option("--running", type=integer, help="Tasks that run at once.")
@click.option("--running-per-key", type=integer, help="Tasks that run at once for each limit key.")
@_dsn
def limit_set(  # noqa: PLR0913  # one parameter for each option
    *,
    dsn: str,
    name: str,
    rate: float | None,
    per: float,
    burst: int | None,
    running: int | None,
    running_per_key: int | None,
) -> None:
    """Create the limit NAME or replace all its values. Without options: no restriction."""

    async def operation(client: Client) -> None:
        await client.set_limit(
            name,
            rate=rate,
            per=period(per),
            burst=burst,
            running=running,
            running_per_key=running_per_key,
        )
        await _show_limits(client, name)

    _operate(dsn, operation)


@limit.command("list")
@_dsn
def limit_list(dsn: str) -> None:
    """Show all limits, also those that a task type names and nobody has set."""
    _operate(dsn, _show_limits)


def _pause_command(name: str, text: str) -> None:
    @main.command(name, help=text)
    @click.option("--task", help="Name of one task type.")
    @click.option("--tag", help="All task types with this tag, also types published later.")
    @_dsn
    def command(dsn: str, task: str | None, tag: str | None) -> None:
        if (task is None) == (tag is None):
            msg = "give exactly one of --task and --tag"
            raise click.UsageError(msg)

        async def operation(client: Client) -> None:
            await (client.pause if name == "pause" else client.resume)(task=task, tag=tag)
            types = (await client.stats()).types
            paused = [t.type for t in types if t.waiting is Waiting.PAUSED]
            click.echo(_clean(f"paused task types now: {', '.join(paused) or 'none'}"))

        _operate(dsn, operation)


_pause_command("pause", "Start no more tasks of a type or a tag. Running tasks continue.")
_pause_command("resume", "End one pause of a type or a tag.")


def _age(seconds: float | None) -> str | None:
    return None if seconds is None else f"{seconds:.0f} s"


@main.command()
@_dsn
def stats(dsn: str) -> None:
    """Show what each task type does now, why its tasks wait, pauses, feeds and workflows."""

    async def operation(client: Client) -> None:
        now = await client.stats()
        _table(
            ["type", "running", "due", "scheduled", "oldest due", "waiting", "limit", "tags"],
            [
                (t.type, t.running,
                 f"{t.queued_due} ({t.queued_parked} parked)" if t.queued_parked else t.queued_due,
                 t.queued_scheduled, _age(t.oldest_due_age_s),
                 t.waiting, t.limit, ", ".join(t.tags) or None)
                for t in now.types
            ],
        )  # fmt: skip
        for t in now.types:
            if t.lease_ended_s is not None:
                gone = f"{t.type}: the worker of a running task is gone for {t.lease_ended_s:.0f} s"
                click.echo(_clean(f"{gone}; a worker that runs ends the task soon"))
        if now.last_failures:
            last = now.last_failures[0]
            when = f"{last.finished_at:%Y-%m-%d %H:%M:%S %Z}"
            click.echo(
                _clean(
                    f"failed in the last 15 minutes: {now.recent_failures};"
                    f" the last one: {last.id} {last.type}, {last.reason}, {when}"
                )
            )
        for p in now.pauses:
            what = f"tag {p.tag}" if p.task is None else f"task {p.task}"
            click.echo(_clean(f"paused: {what}, since {p.created_at:%Y-%m-%d %H:%M:%S %Z}"))
        if now.subscriptions:
            click.echo()
            _table(
                ["subscription", "backlog", "oldest event"],
                [(s.name, s.backlog, _age(s.oldest_event_age_s)) for s in now.subscriptions],
            )
        if now.workflows:
            click.echo()
            _table(
                ["workflow", "events", "oldest event", "failing runs", "tasks to decide", "oldest"],
                [
                    (w.workflow, w.events, _age(w.oldest_event_age_s), w.failing_runs,
                     w.queued_due, _age(w.oldest_due_age_s))
                    for w in now.workflows
                ],
            )  # fmt: skip

    _operate(dsn, operation)


@main.group()
def task() -> None:
    """Look at tasks, cancel them, and start them again."""


def _print_fields(fields: Mapping[str, object], prefix: str = "") -> None:
    for name, value in fields.items():
        label = _clean(prefix + name)
        if value is None:
            continue
        if name == "error" and isinstance(value, dict):
            _print_fields(value, "error.")
        elif isinstance(value, dict | list) or "\n" in str(value):
            is_text = isinstance(value, str)
            text = str(value) if is_text else json.dumps(value, indent=2, ensure_ascii=False)
            click.echo(f"{label}:")
            for line in text.splitlines():
                click.echo("  " + _clean(line))
        else:
            click.echo(f"{label}: {_clean(value)}")


_before = click.option("--before", type=integer, help="Only ids below this one: the next page.")
_limit = click.option(
    "--limit",
    type=integer,
    callback=lambda ctx, param, value: click.IntRange(1, 1000).convert(value, param, ctx),
    default=50,
    show_default=True,
    help="At most this many, up to 1000.",
)


@task.command("get")
@click.argument("id", type=integer)
@_dsn
def task_get(dsn: str, id: int) -> None:
    """Show the task ID: its data, why its last attempt ended and why it waits."""

    async def operation(client: Client) -> None:
        _print_fields({**asdict(await client.get_task(id)), "token": None})  # it is a secret

    _operate(dsn, operation)


@task.command("cancel")
@click.argument("id", type=integer)
@_dsn
def task_cancel(dsn: str, id: int) -> None:
    """Cancel the queued task ID at once, or ask the running one to stop."""

    async def operation(client: Client) -> None:
        state = await client.cancel(id)
        is_running = state is State.RUNNING
        click.echo(f"task {id} " + ("is asked to stop" if is_running else "is cancelled"))

    _operate(dsn, operation)


@task.command("requeue")
@click.argument("id", type=integer)
@_dsn
def task_requeue(dsn: str, id: int) -> None:
    """Start the failed or cancelled task ID once more, now and without retries."""

    async def operation(client: Client) -> None:
        await client.requeue(id)
        click.echo(f"task {id} is queued")

    _operate(dsn, operation)


@task.command("list")
@click.option("--type", help="Only this task type.")
@click.option("--state", type=click.Choice([s.value for s in State]), help="Only this state.")
@click.option("--key", help="Only this key.")
@click.option("--run", "run_id", type=integer, help="Only tasks of the run with this id.")
@_before
@_limit
@_dsn
def task_list(  # noqa: PLR0913  # one parameter for each option
    *,
    dsn: str,
    type: str | None,
    state: str | None,
    key: str | None,
    run_id: int | None,
    before: int | None,
    limit: int,
) -> None:
    """List tasks, newest first."""

    async def operation(client: Client) -> None:
        tasks = await client.list_tasks(
            type=type, state=state, key=key, run_id=run_id, before=before, limit=limit
        )
        _table(
            ["id", "type", "state", "reason", "attempt", "key", "limit key", "created"],
            [
                (t.id, t.type, t.state, t.reason, f"{t.attempt}/{t.max_attempts}", t.key,
                 t.limit_key, f"{t.created_at:%Y-%m-%d %H:%M:%S}")
                for t in tasks
            ],
        )  # fmt: skip
        if len(tasks) == limit:
            click.echo(f"more: --before {tasks[-1].id}")

    _operate(dsn, operation)


@main.group()
def run() -> None:
    """Look at the runs of workflows, and cancel them."""


@run.command("get")
@click.argument("id", type=integer)
@_dsn
def run_get(dsn: str, id: int) -> None:
    """Show the run ID (a number, see `run list`): its state, errors, events and tasks."""

    async def operation(client: Client) -> None:
        detail = await client._get_run(id)
        _print_fields({**asdict(detail.run), "events": detail.events, "tasks": detail.tasks})

    _operate(dsn, operation)


@run.command("cancel")
@click.argument("id", type=integer)
@_dsn
def run_cancel(dsn: str, id: int) -> None:
    """Cancel all open tasks of the run ID (a number, see `run list`) and close it for good."""

    async def operation(client: Client) -> None:
        await client.cancel_run(id)
        click.echo(f"run {id} is cancelled")

    _operate(dsn, operation)


@run.command("list")
@click.option("--workflow", help="Only this workflow.")
@click.option("--key", help="Only the run that the application gave this name.")
@_before
@_limit
@_dsn
def run_list(
    dsn: str, workflow: str | None, key: str | None, before: int | None, limit: int
) -> None:
    """List workflow runs, newest first."""

    async def operation(client: Client) -> None:
        runs = await client.list_runs(workflow=workflow, id=key, before=before, limit=limit)
        _table(
            ["id", "workflow", "key", "now", "created", "last change"],
            [
                (r.id, r.workflow, r.key, _run_state(r), f"{r.created_at:%Y-%m-%d %H:%M:%S}",
                 f"{r.updated_at:%Y-%m-%d %H:%M:%S}")
                for r in runs
            ],
        )  # fmt: skip
        if len(runs) == limit:
            click.echo(f"more: --before {runs[-1].id}")

    _operate(dsn, operation)


def _run_state(run: RunRow) -> str:
    if run.error is not None:
        error = f"{run.error.get('type')}: {run.error.get('message')}"
        times = "once" if run.failures == 1 else f"{run.failures} times"
        return f"failed {times}: {error}"[:80]
    return "open" if run.cancelled_at is None else "cancelled"
