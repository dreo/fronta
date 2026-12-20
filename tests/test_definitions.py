"""Definitions: decorators, validation, publishing, fingerprints."""

from __future__ import annotations

import logging
import os
import subprocess
from dataclasses import replace
from typing import Any

import pytest
from click.testing import CliRunner
from pydantic import BaseModel, Field, ValidationError

from fronta import (
    Client,
    ConfigurationError,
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
    assert sleep_task.max_concurrency is sleep_task.max_concurrency_per_key is None


@pytest.mark.parametrize("name", ["retries", "max_attempts", "attempt_timeout", "backoff"])
def test_a_definition_takes_no_retry_rules(name):
    """The place that enqueues knows what a repetition costs; the task only names final errors."""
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


@pytest.mark.parametrize("kwargs", [{"max_concurrency": 0}, {"max_concurrency_per_key": -1}])
def test_invalid_limits_are_rejected(kwargs):
    with pytest.raises(ValueError, match="must be"):
        task("t", input=In, **kwargs)(sleep_task.handler)


def test_sandbox_rejects_reserved_env_relative_binds_and_non_positive_limits():
    with pytest.raises(ValueError, match="reserved"):
        Sandbox(env={"FRONTA_X": "1"})
    with pytest.raises(ValueError, match="absolute"):
        Sandbox(ro_binds=("usr",))
    with pytest.raises(ValueError, match="positive"):
        Sandbox(memory_bytes=0)


def test_fingerprint_is_stable_and_changes_with_the_published_fields():
    spec = sleep_task.spec
    assert spec.fingerprint == sleep_task.spec.fingerprint
    assert len(spec.fingerprint) == 64
    other = replace(spec, max_concurrency=1)
    assert other.fingerprint != spec.fingerprint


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
    assert rows["limited"].max_concurrency == 2
    assert rows["limited"].max_concurrency_per_key == 1


async def test_same_name_different_fingerprint_last_writer_wins_with_a_warning(
    client, conn, run_worker, caplog
):
    class Other(BaseModel):
        x: str

    @task("sleep", input=Other, max_concurrency=9)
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
    assert row.max_concurrency == 9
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
