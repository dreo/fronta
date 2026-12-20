"""`fronta` command line: `db`, `worker`, `server`, `limit`, `pause`, `resume`."""

from __future__ import annotations

import asyncio
import importlib
import logging
import os
import sys
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import click
from pydantic import ValidationError

from fronta.client import Client
from fronta.config import Settings
from fronta.errors import ConfigurationError, InvalidInput
from fronta.worker import Worker

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from fronta.model import LimitRow

log = logging.getLogger(__name__)

SERVER_EXTRA_MODULES = frozenset({"fastapi", "starlette", "uvicorn", "mcp"})
"""Top-level modules provided by the `server` extra."""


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


@click.group()
@click.version_option(package_name="fronta")
def main() -> None:
    """Fronta: distributed task processing on PostgreSQL."""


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
@click.option("--port", default=None, type=int, help="Port (default FRONTA_SERVER_PORT or 8000).")
def server(host: str | None, port: int | None) -> None:
    """Serve the REST API, the MCP endpoint and the dashboard (needs `fronta[server]`)."""
    configure_logging()
    try:
        from fronta.server import serve  # noqa: PLC0415  # optional dependency, loaded on demand
    except ImportError as exc:
        if (exc.name or "").split(".")[0] not in SERVER_EXTRA_MODULES:
            raise  # a genuine broken import, not a missing extra
        msg = f"the server needs the optional dependencies: pip install 'fronta[server]' ({exc})"
        raise click.ClickException(msg) from exc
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
    except ConfigurationError as exc:
        raise click.ClickException(str(exc)) from exc


_dsn = click.option(
    "--dsn", envvar="FRONTA_DSN", required=True, help="Address of the database (or FRONTA_DSN)."
)


async def _limit_users(client: Client) -> dict[str, list[str]]:
    """Limit -> the task types that name it."""
    users: dict[str, list[str]] = {}
    for task_type in (await client.stats())["types"]:
        if task_type["limit"] is not None:
            users.setdefault(task_type["limit"], []).append(task_type["type"])
    return users


def _describe(limit: LimitRow) -> str:
    parts = []
    if limit.rate is not None:
        per = f"{limit.per.total_seconds():g} s"
        parts.append(f"{limit.rate:g} starts in {per}, burst {limit.burst}")
    if limit.running is not None:
        parts.append(f"{limit.running} running")
    if limit.running_per_key is not None:
        parts.append(f"{limit.running_per_key} running for each limit key")
    return "; ".join(parts) or "no restriction"


async def _show_limits(client: Client, name: str | None = None) -> None:
    users = await _limit_users(client)
    for limit in await client.limits():
        types = ", ".join(users.pop(limit.name, [])) or "no task type so far"
        if name in (None, limit.name):
            click.echo(f"{limit.name}: {_describe(limit)} (used by: {types})")
    if name is None:
        for unset, waiting in users.items():
            click.echo(f"{unset}: NOT SET, these task types wait: {', '.join(waiting)}")


@main.group()
def limit() -> None:
    """Limits of task types (`limit=` of a task definition)."""


@limit.command("set")
@click.argument("name")
@click.option("--rate", type=float, help="Starts in each period.")
@click.option("--per", type=float, default=1.0, show_default=True, help="The period in seconds.")
@click.option("--burst", type=int, help="Starts at the same moment.  [default: 0.1 s of the rate]")
@click.option("--running", type=int, help="Tasks that run at once.")
@click.option("--running-per-key", type=int, help="Tasks that run at once for each limit key.")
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
            per=timedelta(seconds=per),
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
            types = (await client.stats())["types"]
            paused = [t["type"] for t in types if t["waiting"] == "paused"]
            click.echo(f"paused task types now: {', '.join(paused) or 'none'}")

        _operate(dsn, operation)


_pause_command("pause", "Start no more tasks of a type or a tag. Running tasks continue.")
_pause_command("resume", "End one pause of a type or a tag.")
