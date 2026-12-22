"""Definitions: decorators, validation, publishing, fingerprints."""

from __future__ import annotations

import functools
import inspect
import logging
import os
import subprocess
import traceback
from dataclasses import replace
from typing import Any

import pytest
from click.testing import CliRunner
from pydantic import BaseModel, Field, ValidationError

from fronta import (
    Client,
    ConfigurationError,
    InvalidInput,
    Sandbox,
    Settings,
    Worker,
    process_task,
    task,
)
from fronta.cli import main
from fronta.model import Executor
from tests.conftest import fronta_cli
from tests.workers import In, Out, limited_task, sleep_task


def test_task_decorator_builds_a_definition_with_defaults():
    assert sleep_task.name == "sleep"
    assert sleep_task.executor is Executor.ASYNCIO
    assert sleep_task.input_model is In
    assert sleep_task.output_model is Out
    assert (sleep_task.limit, sleep_task.tags) == (None, ())


@pytest.mark.parametrize("name", ["max_attempts", "backoff", "attempt_timeout"])
def test_a_definition_has_only_the_number_of_retries_and_a_time_limit(name):
    with pytest.raises(TypeError, match=name):
        task("t", input=In, **{name: 1})
    with pytest.raises(TypeError, match=name):
        process_task("p", ["/bin/true"], input=In, **{name: 1})


def test_process_task_carries_argv_and_sandbox():
    definition = process_task("p", ["/bin/true"], input=In, sandbox=Sandbox(max_pids=4))
    assert definition.executor is Executor.PROCESS
    assert definition.argv == ("/bin/true",)
    assert definition.sandbox.max_pids == 4
    assert definition.handler is None


@pytest.mark.parametrize("argv", ["/usr/bin/jq .", b"/usr/bin/jq"])
def test_a_command_line_is_no_argv(argv):
    with pytest.raises(InvalidInput, match=r"list with one text for each argument.*jq"):
        process_task("p", argv, input=In)


async def handle(_ctx, job):
    return job


def plain(_ctx, job):
    return job


async def generator(_ctx, job):
    yield job


class Handlers:
    async def method(self, _ctx, job):
        return job

    async def __call__(self, _ctx, job):
        return job

    def plain(self, _ctx, job):
        return job


class Logged:
    """A decorator that is a class. Its call is a plain `def`, but returns the coroutine."""

    def __init__(self, inner):
        self.inner = inner

    def __call__(self, *args):
        return self.inner(*args)


def logged(inner):
    def call(*args):
        return inner(*args)

    return call


@functools.wraps(handle)
def renamed(*args):
    return handle(*args)


def in_a_thread(inner):
    @functools.wraps(inner)
    async def run(*args):
        return inner(*args)

    return run


@pytest.mark.parametrize(
    "handler",
    [
        handle,
        Handlers().method,
        Handlers(),
        functools.partial(handle),
        functools.partial(Handlers().method),
        functools.partial(Handlers()),
        functools.partial(logged(handle)),
        logged(handle),
        logged(logged(handle)),
        renamed,
        in_a_thread(plain),
        Logged(handle),
        inspect.markcoroutinefunction(logged(handle)),
    ],
)
async def test_a_handler_is_whatever_returns_an_awaitable(handler):
    definition = task("t", input=In)(handler)
    assert await definition.handler(None, In(n=1)) == In(n=1)


@pytest.mark.parametrize(
    "handler",
    [
        plain,
        Handlers().plain,
        functools.partial(plain),
        functools.partial(Handlers().plain),
        lambda _ctx, job: job,
        generator,
        sleep_task,
        "sleep",
    ],
)
def test_a_plain_function_is_refused_when_its_module_is_imported(handler):
    with pytest.raises(TypeError, match="handler of 't' must be an `async def`"):
        task("t", input=In)(handler)


@pytest.mark.parametrize("wrong", ["sleep", handle, None, In])
async def test_what_is_no_task_definition_is_named_at_once(wrong, sqlite_dsn):
    message = r"a task is the object that `@fronta\.task` or `fronta\.process_task` returns, got"
    with pytest.raises(TypeError, match=message):
        Worker(Client(), [wrong])
    async with Client(sqlite_dsn) as client:
        async with client.transaction() as tx:
            with pytest.raises(TypeError, match=message):
                await tx.enqueue(wrong, In())
        for enqueue, inputs in ((client.enqueue, In()), (client.enqueue_many, [])):
            with pytest.raises(TypeError, match=message):
                await enqueue(wrong, inputs)


@pytest.mark.parametrize("kwargs", [{"limit": ""}, {"tags": [""]}, {"tags": "web"}])
def test_a_wrong_limit_name_or_tag_is_rejected(kwargs):
    with pytest.raises(ValueError, match=r"limit|tag"):
        task("t", input=In, **kwargs)(sleep_task.handler)


def test_sandbox_rejects_reserved_env_relative_binds_and_non_positive_limits():
    with pytest.raises(ValueError, match="reserved"):
        Sandbox(env={"FRONTA_X": "1"})
    with pytest.raises(ValueError, match="absolute"):
        Sandbox(files=("usr",))
    with pytest.raises(ValueError, match="positive"):
        Sandbox(memory=0)


def test_fingerprint_is_stable_and_changes_with_the_published_fields():
    spec = sleep_task.spec
    assert spec.fingerprint == sleep_task.spec.fingerprint
    assert len(spec.fingerprint) == 64
    for other in (replace(spec, limit_name="service"), replace(spec, retries=1)):
        assert other.fingerprint != spec.fingerprint


@pytest.mark.parametrize(
    "options",
    [{"retries": -1}, {"retries": True}, {"retries": None}, {"timeout_s": 0}, {"timeout_s": -1},
     {"timeout_s": float("nan")}, {"timeout_s": float("inf")}],
)  # fmt: skip
def test_wrong_retries_and_time_limits_are_rejected(options):
    with pytest.raises(ValueError, match=r"retries|timeout_s"):
        task("x", input=In, **options)(_nothing)


async def _nothing(ctx, inp) -> None: ...


async def test_the_retries_of_the_definition_count_unless_a_call_gives_its_own(client):
    steady = task("steady", input=In, retries=4)(_nothing)
    program = process_task("program", ["true"], input=In, retries=2)

    async def starts(*ids: int) -> list[int]:
        return [(await client.get_task(id)).max_attempts for id in ids]

    async with client.transaction() as tx:
        ids = [await tx.enqueue(steady, In()), await tx.enqueue(steady, In(), retries=0)]
        ids += await tx.enqueue_many(steady, [In(), In()])
    assert await starts(*ids) == [5, 1, 5, 5]
    ids = [await client.enqueue(program, In()), await client.enqueue(steady, In(), retries=9)]
    ids += await client.enqueue_many(steady, [In()], retries=1)
    async with client.run(Flow(), "one") as run:
        ids += [await run.enqueue(steady, In()), *await run.enqueue_many(program, [In()])]
    assert await starts(*ids) == [3, 10, 2, 5, 3]


class Flow:
    async def on_events(self, run, events) -> None: ...


def test_input_schema_is_the_pydantic_validation_schema():
    schema = sleep_task.spec.input_schema
    assert schema["type"] == "object"
    assert set(schema["properties"]) == {"n", "sleep_s", "key"}


def test_worker_rejects_empty_and_duplicate_definitions():
    with pytest.raises(ConfigurationError, match="at least one"):
        Worker(Client(), [])
    with pytest.raises(ConfigurationError, match="duplicate"):
        Worker(Client(), [sleep_task, sleep_task])


def test_building_a_client_and_a_worker_needs_no_environment(monkeypatch):
    monkeypatch.setenv("FRONTA_CONCURRENCY", "none of your business")
    worker = Worker(Client(), [sleep_task])  # a task module imports anywhere, e.g. under mypy
    monkeypatch.setenv("FRONTA_CONCURRENCY", "3")
    assert worker.settings.concurrency == 3  # FRONTA_* is read when the worker starts ...


async def test_a_worker_without_a_dsn_fails_at_start_with_a_clear_error(monkeypatch):
    monkeypatch.delenv("FRONTA_DSN", raising=False)
    with pytest.raises(ConfigurationError, match="FRONTA_DSN"):
        await Worker(Client(), [sleep_task]).run()  # ... and only a DSN is missing


@pytest.mark.postgres  # SQLite stores this schema
async def test_definitions_are_published_atomically(client, conn):
    """A failed publish leaves no partial definition set behind."""

    class Refused(BaseModel):
        n: int = Field(0, description="\x00")  # `jsonb` does not take the schema

    @task("refused", input=Refused)
    async def refused(ctx, inp):
        del ctx, inp

    with pytest.raises(client.store.ERRORS, match="Unicode"):
        await Worker(client, [sleep_task, refused]).run()
    assert await client.store.get_task_types(conn) == []


async def test_worker_start_publishes_schemas_and_limits(client, conn, run_worker):
    async with run_worker(Worker(client, [sleep_task, limited_task])):
        rows = {row.name: row for row in await client.store.get_task_types(conn)}
    assert set(rows) == {"sleep", "limited"}
    assert rows["sleep"].executor is Executor.ASYNCIO
    assert rows["sleep"].input_schema == sleep_task.spec.input_schema
    assert rows["sleep"].output_schema == sleep_task.spec.output_schema
    assert rows["sleep"].fingerprint == sleep_task.spec.fingerprint
    assert rows["limited"].limit_name == "service"
    steady = task("sleep", input=In, retries=4)(_nothing)
    async with run_worker(Worker(client, [steady])):
        row = await client.store.get_task_type(conn, "sleep")
    assert row is not None
    assert (rows["sleep"].retries, row.retries) == (0, 4)


async def test_same_name_different_fingerprint_last_writer_wins_with_a_warning(
    client, conn, run_worker, caplog
):
    class Other(BaseModel):
        x: str

    @task("sleep", input=Other, limit="other")
    async def other(ctx: Any, inp: Other) -> None:
        del ctx, inp

    async with run_worker(Worker(client, [sleep_task])):
        pass
    with caplog.at_level(logging.WARNING, logger="fronta.worker"):
        async with run_worker(Worker(client, [other])):
            pass
    row = await client.store.get_task_type(conn, "sleep")
    assert row is not None
    assert row.fingerprint == other.spec.fingerprint
    assert row.limit_name == "other"
    assert any("last writer wins" in record.message for record in caplog.records)


async def test_republishing_the_same_definition_is_silent(client, run_worker, caplog):
    async with run_worker(Worker(client, [sleep_task])):
        pass
    with caplog.at_level(logging.WARNING, logger="fronta.worker"):
        async with run_worker(Worker(client, [sleep_task])):
            pass
    assert not [r for r in caplog.records if "last writer wins" in r.message]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"server_token": ""},
        {"error_cap": 1},
        {"payload_cap": 10},
        {"progress_cap": 1},
        {"heartbeat_s": 30, "lease_s": 30},
        {"heartbeat_s": 20, "lease_s": 30},  # no room for a retried renewal
        {"heartbeat_s": 0.03, "lease_s": 0.06},  # no time to start a task
        {"lease_s": float("inf")},
        {"grace_s": float("nan")},
        {"statement_timeout_s": float("inf")},
        {"connect_timeout_s": 0.2},
        {"server_port": 70000},
        {"attempt_timeout_s": 0},
        {"attempt_timeout_s": float("inf")},
        {"backoff_s": -1},
        {"backoff_s": 3601},
    ],
)
def test_settings_reject_unsafe_values(kwargs):
    with pytest.raises(ValidationError):
        Settings(dsn="postgresql://x", **kwargs)


def test_a_settings_error_does_not_show_the_password():
    with pytest.raises(ValidationError) as error:
        Settings(dsn="postgresql://u:secret@h/db", lease_s=1, heartbeat_s=9)
    assert "heartbeat_s" in str(error.value)
    assert "postgresql" not in str(error.value)


def test_the_text_of_settings_does_not_show_a_secret():
    settings = Settings(dsn="postgresql://u:secret@h/db", server_token="secret")  # noqa: S106
    assert "secret" not in f"{settings} {settings!r} {Client(settings=settings)!r}"
    assert settings.dsn == "postgresql://u:secret@h/db"


@pytest.mark.parametrize(
    "address",
    [
        "postgrsql://u:secret@h/db",
        "postgresql://u:secret%zz@h/db",
        "postgresql://u:secret@[::1/db",
        "host=h password='secret",
        "postgresql://u:secret@h/db?sslmod=require",
    ],
)
async def test_an_invalid_address_fails_at_once_and_is_not_shown(address, caplog):
    client = Client(address)
    for connect in (client.open, client.init):
        with pytest.raises(ConfigurationError, match="FRONTA_DSN is no valid address") as error:
            await connect()
        assert "secret" not in "".join(traceback.format_exception(error.value)) + caplog.text


def test_server_cli_validates_its_overrides():
    result = CliRunner().invoke(
        main, ["server", "--port", "70000"], env={"FRONTA_DSN": "postgresql://x"}
    )
    assert result.exit_code != 0
    assert "invalid settings" in result.output


def test_worker_cli_reports_an_unreachable_database_cleanly():
    env = {
        **os.environ,
        "FRONTA_DSN": "postgresql://nobody@127.0.0.1:1/none",
        "FRONTA_CONNECT_TIMEOUT_S": "1",
    }
    result = subprocess.run(  # noqa: S603  # our own CLI with fixed arguments
        [fronta_cli(), "worker", "tests.cliworkers:worker"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 1
    assert "database unavailable" in result.stderr
    assert "Traceback" not in result.stderr
