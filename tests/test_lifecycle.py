"""Lifecycle: results, failures, retries, timeouts, progress, heartbeats, context."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
from datetime import UTC, datetime
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from pydantic import BaseModel, Field, field_serializer

from fronta import Client, ProgressTooLarge, Reason, Settings, State, Waiting, Worker, task
from fronta import worker as worker_module
from fronta.model import NewTask
from tests.conftest import FAST, wait_until
from tests.workers import (
    In,
    Out,
    fail_task,
    fanout_task,
    final_task,
    lifespan,
    progress_task,
    sleep_task,
    state_task,
)


async def settled(client, task_id, *states):
    async def check():
        return (await client.get_task(task_id)).state in states

    await wait_until(check, timeout=20)
    return await client.get_task(task_id)


@pytest.mark.parametrize("value", [{"k": [1, 2]}, [1, "two"], "text", 42, 1.5, True, None])
async def test_success_stores_every_json_value_kind(client, run_worker, value):
    @task("any", input=In)
    async def any_task(ctx: Any, inp: In) -> Any:
        del ctx, inp
        return value

    async with run_worker(Worker(client, [any_task])):
        task_id = await client.enqueue(any_task, In())
        row = await settled(client, task_id, State.SUCCEEDED)
    assert row.result == value
    assert row.error is row.reason is None
    assert row.finished_at is not None
    assert row.lease_until is None


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (math.nan, "Out of range"),
        (math.inf, "Out of range"),
        (object(), "not JSON serializable"),
        ("x" * (1024 * 1024 + 1), "cap"),
        ("nul\x00byte", "NUL"),
    ],
    ids=("nan", "infinity", "object", "over-cap", "nul"),
)
async def test_unstorable_results_fail_without_retry(client, run_worker, value, message):
    @task("untyped", input=In)
    async def untyped(ctx: Any, inp: In) -> Any:
        del ctx, inp
        return value

    async with run_worker(Worker(client, [untyped])):
        task_id = await client.enqueue(untyped, In(), retries=2)
        row = await settled(client, task_id, State.FAILED)
    assert (row.attempt, row.reason) == (1, Reason.INVALID_RESULT)
    assert row.error["type"] == "ResultSerializationError"
    assert message in row.error["message"]


async def test_result_violating_the_output_model_fails_without_retry(client, run_worker):
    @task("typed", input=In, output=Out)
    async def typed(ctx: Any, inp: In) -> Any:
        del ctx, inp
        return {"wrong": "shape"}

    async with run_worker(Worker(client, [typed])):
        task_id = await client.enqueue(typed, In(), retries=2)
        row = await settled(client, task_id, State.FAILED)
    assert (row.attempt, row.reason) == (1, Reason.INVALID_RESULT)
    assert row.error["type"] == "ResultSerializationError"
    assert "validation error" in row.error["message"]


async def test_aliased_results_match_the_published_output_schema(client, conn, run_worker):
    class Child(BaseModel):
        job_id: int = Field(alias="jobId")

    class Output(BaseModel):
        child: Child = Field(alias="childResult")

    @task("aliased_result", input=In, output=Output)
    async def aliased_result(ctx, inp):
        del ctx
        return Output(childResult=Child(jobId=inp.n))

    async with run_worker(Worker(client, [aliased_result])):
        task_id = await client.enqueue(aliased_result, In(n=7))
        row = await settled(client, task_id, State.SUCCEEDED)
    assert row.result == {"childResult": {"jobId": 7}}
    spec = await client.store.get_task_type(conn, aliased_result.name)
    Draft202012Validator(spec.output_schema).validate(row.result)


@pytest.mark.parametrize("invalid", ["oops", -1])
async def test_mutated_output_models_fail_without_retry(client, run_worker, invalid):
    class Output(BaseModel):
        n: int = Field(ge=0)

    @task("mutated_result", input=In, output=Output)
    async def mutated_result(ctx, inp):
        del ctx, inp
        value = Output(n=1)
        value.n = invalid
        return value

    async with run_worker(Worker(client, [mutated_result])):
        task_id = await client.enqueue(mutated_result, In(), retries=2)
        row = await settled(client, task_id, State.FAILED)
    assert (row.attempt, row.reason) == (1, Reason.INVALID_RESULT)
    assert row.result is None
    assert row.error["type"] == "ResultSerializationError"


async def test_result_validation_preserves_custom_serialization(client, run_worker):
    class Output(BaseModel):
        n: int = Field(validation_alias="source", serialization_alias="rendered")

        @field_serializer("n")
        def serialize_n(self, value: int) -> str:
            return f"v:{value}"

    @task("custom_result", input=In, output=Output)
    async def custom_result(ctx, inp):
        del ctx
        return Output(source=inp.n)

    async with run_worker(Worker(client, [custom_result])):
        task_id = await client.enqueue(custom_result, In(n=3))
        row = await settled(client, task_id, State.SUCCEEDED)
    assert row.result == {"rendered": "v:3"}


async def test_exception_retries_with_backoff_then_fails_after_the_budget(client, dsn, run_worker):
    slow = Client(settings=settings_with(dsn, backoff_s=1.0))
    async with run_worker(Worker(slow, [fail_task])):
        task_id = await client.enqueue(fail_task, In(n=7), retries=2)
        await wait_until(lambda: _waits_for_retry(client, task_id, 1))
        first_retry = await client.get_task(task_id)
        assert first_retry.reason is Reason.ERROR
        assert first_retry.max_attempts == 3
        assert first_retry.error["type"] == "RuntimeError"
        assert "failing on purpose (7)" in first_retry.error["message"]
        assert "raise RuntimeError" in first_retry.error["traceback"]
        delay = (first_retry.run_at - first_retry.started_at).total_seconds()
        assert 0.5 <= delay <= 1.0 + 0.5  # jittered in [d/2, d] plus the duration of the attempt
        final = await settled(client, task_id, State.FAILED)
    assert (final.attempt, final.reason) == (3, Reason.ERROR)
    assert final.finished_at is not None


async def test_exception_messages_with_nul_bytes_are_stored_sanitized(client, run_worker):
    @task("nul_error", input=In)
    async def nul_error(ctx: Any, inp: In) -> None:
        del ctx, inp
        raise RuntimeError("bad\x00byte")

    async with run_worker(Worker(client, [nul_error])):
        task_id = await client.enqueue(nul_error, In())
        row = await settled(client, task_id, State.FAILED)
    assert row.error["type"] == "RuntimeError"
    assert row.error["message"] == "bad\ufffdbyte"


async def test_non_retryable_error_fails_at_once(client, run_worker):
    async with run_worker(Worker(client, [final_task])):
        task_id = await client.enqueue(final_task, In(), retries=2)
        row = await settled(client, task_id, State.FAILED)
    assert (row.attempt, row.reason) == (1, Reason.NON_RETRYABLE)
    assert row.error["type"] == "NonRetryableError"
    assert row.error["message"] == "do not retry"


async def test_input_that_does_not_match_the_model_fails_at_once(client, conn, run_worker):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.store.enqueue(conn, NewTask("sleep", '{"n": "nope"}', retries=2))
    async with run_worker(Worker(client, [sleep_task])):
        row = await settled(client, task_id, State.FAILED)
    assert (row.attempt, row.reason) == (1, Reason.INVALID_INPUT)
    assert row.error["type"] == "InputValidationError"
    assert "n" in row.error["message"]


async def test_error_metadata_is_truncated_to_the_cap(client, conn, dsn, run_worker):
    small = settings_with(dsn, error_cap=2048)

    @task("huge_error", input=In)
    async def huge(ctx: Any, inp: In) -> None:
        del ctx, inp
        raise RuntimeError("x" * 10000)

    async with run_worker(Worker(Client(settings=small), [huge])):
        task_id = await client.enqueue(huge, In())
        row = await settled(client, task_id, State.FAILED)
    assert row.error["truncated"] is True
    assert row.error["type"] == "RuntimeError"
    assert len(row.error["message"]) < 10000
    cur = await conn.execute(
        "SELECT octet_length(error::text) FROM fronta.tasks WHERE id = %s", (task_id,)
    )
    assert (await cur.fetchone())[0] <= 2048 + 64  # jsonb text adds spaces after colons


async def test_progress_is_stored_and_over_cap_progress_raises_in_the_handler(
    client, dsn, run_worker
):
    tiny = settings_with(dsn, progress_cap=64)
    seen: list[BaseException | None] = []

    @task("big_progress", input=In)
    async def big(ctx: Any, inp: In) -> str:
        del inp
        await ctx.progress({"ok": True})
        try:
            await ctx.progress({"pad": "x" * 100})
        except ProgressTooLarge as exc:
            seen.append(exc)
        return "done"

    async with run_worker(Worker(Client(settings=tiny), [progress_task, big])):
        task_id = await client.enqueue(progress_task, In(n=5))
        row = await settled(client, task_id, State.SUCCEEDED)
        assert row.progress == {"step": 2, "n": 5}
        big_id = await client.enqueue(big, In())
        big_row = await settled(client, big_id, State.SUCCEEDED)
    assert big_row.progress == {"ok": True}
    assert len(seen) == 1


async def test_attempt_timeout_cancels_the_handler_and_retries(client, dsn, run_worker):
    impatient = Client(settings=settings_with(dsn, attempt_timeout_s=0.5, backoff_s=1.0))
    async with run_worker(Worker(impatient, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=60), retries=1)
        await wait_until(lambda: _waits_for_retry(client, task_id, 1))
        row = await client.get_task(task_id)
        assert row.reason is Reason.TIMEOUT
        assert row.error == {"message": "attempt exceeded 0.5 s"}
        final = await settled(client, task_id, State.FAILED)
    assert (final.attempt, final.reason) == (2, Reason.TIMEOUT)


async def test_the_time_limit_of_a_definition_replaces_the_one_of_the_worker(
    client, dsn, run_worker
):
    async def wait(_ctx, inp) -> None:
        await asyncio.sleep(inp.sleep_s)

    short = task("short", input=In, timeout_s=0.3)(wait)
    long = task("long", input=In, timeout_s=30)(wait)
    impatient = Client(settings=settings_with(dsn, attempt_timeout_s=0.5))
    async with run_worker(Worker(impatient, [short, long])):
        cut, whole = [await client.enqueue(one, In(sleep_s=1.5)) for one in (short, long)]
        await settled(client, whole, State.SUCCEEDED)
        row = await settled(client, cut, State.FAILED)
    assert (row.reason, row.error) == (Reason.TIMEOUT, {"message": "attempt exceeded 0.3 s"})


async def test_heartbeats_extend_the_lease_while_the_handler_runs(client, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(sleep_s=2.5))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        leases = []
        for _ in range(8):
            await asyncio.sleep(0.25)
            row = await client.get_task(task_id)
            if row.state is State.RUNNING:
                assert row.lease_until > datetime.now(UTC)  # never expired
                leases.append(row.lease_until)
        row = await settled(client, task_id, State.SUCCEEDED)
    assert len(leases) >= 3
    assert leases[-1] > leases[0]
    assert row.result["n"] == 0


async def test_heartbeats_continue_through_the_grace_period(client, dsn, run_worker):
    """A handler that delays its cancellation past the lease must not be reaped meanwhile."""
    slow_grace = settings_with(dsn, grace_s=3.0, attempt_timeout_s=0.5)

    @task("lingering", input=In)
    async def lingering(ctx: Any, inp: In) -> None:
        del ctx, inp
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(2.0)  # linger inside the grace period, longer than the lease
            raise

    async with run_worker(Worker(Client(settings=slow_grace), [lingering])):
        task_id = await client.enqueue(lingering, In())
        row = await settled(client, task_id, State.FAILED)
    assert row.reason is Reason.TIMEOUT  # decided by the worker, not by the reaper
    assert row.attempt == 1


@pytest.mark.postgres
async def test_the_final_transition_survives_a_database_disconnect(
    client, conn, run_worker, caplog
):
    async with run_worker(Worker(client, [sleep_task])) as worker:
        task_id = await client.enqueue(sleep_task, In(sleep_s=1.5))
        await wait_until(lambda: _state(client, task_id, State.RUNNING))
        with caplog.at_level(logging.WARNING, logger="fronta.worker"):
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )

            async def succeeded():  # the connections of the client are gone, `conn` is not
                return (await client.store.get_task(conn, task_id)).state is State.SUCCEEDED

            await wait_until(succeeded, timeout=20)
        assert worker.started.is_set()
    row = await client.store.get_task(conn, task_id)
    assert row.attempt == 1


async def test_ctx_enqueue_is_immediate_and_independent_of_the_outcome(client, conn, run_worker):
    async with run_worker(Worker(client, [fanout_task, sleep_task])):
        parent = await client.enqueue(fanout_task, In(n=1), retries=1)
        row = await settled(client, parent, State.SUCCEEDED)
        assert row.attempt == 2  # first attempt failed after enqueueing the child
        assert row.reason is None  # a success has no reason, but the last error stays readable
        assert row.error["type"] == "RuntimeError"
        cur = await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE type = 'sleep' AND key = %s",
            (f"child-of-{parent}",),
        )
        assert (await cur.fetchone())[0] == 1  # the retry's enqueue deduped on the key
        cur = await conn.execute("SELECT id FROM fronta.tasks WHERE type = 'sleep'")
        child = (await cur.fetchone())[0]
        await settled(client, child, State.SUCCEEDED)


async def test_context_exposes_lifespan_state_log_and_correlation(client, run_worker, caplog):
    async with run_worker(Worker(client, [state_task], lifespan=lifespan)):
        with caplog.at_level(logging.INFO, logger="fronta.worker"):
            task_id = await client.enqueue(state_task, In())
            row = await settled(client, task_id, State.SUCCEEDED)
    assert row.result == {"resource": "ready", "cancelled": False}
    line = next(r for r in caplog.records if "using lifespan state" in r.message)
    assert f"task={task_id}" in line.message
    assert "attempt=1" in line.message
    assert line.task_id == task_id  # type: ignore[attr-defined]  # LoggerAdapter extra


async def test_a_worker_that_fails_in_its_lifespan_publishes_nothing(client, run_worker):
    """A deployment that never got ready must not change the live types: here, a pause by tag."""

    @contextlib.asynccontextmanager
    async def broken(_worker):
        raise ConnectionError
        yield

    tagged = task("sleep", input=In, output=Out, tags=["external"])(sleep_task.handler)
    async with run_worker(Worker(client, [tagged])):
        await client.pause(tag="external")
        task_id = await client.enqueue(tagged, In())
        with pytest.raises(ConnectionError):
            await Worker(client, [sleep_task], lifespan=broken).run()
        await asyncio.sleep(0.3)
        row = await client.get_task(task_id)
    assert (row.state, row.waiting) == (State.QUEUED, Waiting.PAUSED)


async def test_handler_raising_cancelled_error_itself_is_a_retryable_failure(client, run_worker):
    @task("self_cancel", input=In)
    async def self_cancel(ctx: Any, inp: In) -> None:
        del ctx, inp
        raise asyncio.CancelledError

    async with run_worker(Worker(client, [self_cancel])):
        task_id = await client.enqueue(self_cancel, In())
        row = await settled(client, task_id, State.FAILED)
    assert row.reason is Reason.ERROR
    assert row.error["type"] == "CancelledError"


def settings_with(dsn, **overrides):
    return Settings(dsn=dsn, **{**FAST, **overrides})


async def _state(client, task_id, state):
    return (await client.get_task(task_id)).state is state


async def _waits_for_retry(client, task_id, attempt):
    row = await client.get_task(task_id)
    return row.state is State.QUEUED and row.attempt == attempt


async def test_the_final_transition_retries_through_a_database_outage(
    client, run_worker, monkeypatch
):
    """Success is never lost to an outage: the transition retries until the database answers."""
    original = client.store.complete
    failures = {"left": 4}

    async def flaky(*args, **kwargs):
        if failures["left"] > 0:
            failures["left"] -= 1
            msg = "simulated outage"
            raise client.store.TEMPORARY_ERRORS[0](msg)
        return await original(*args, **kwargs)

    monkeypatch.setattr(client.store, "complete", flaky)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_S", 0.2)
    monkeypatch.setattr(worker_module, "_TRANSITION_RETRY_MAX_S", 0.2)
    async with run_worker(Worker(client, [sleep_task])):
        task_id = await client.enqueue(sleep_task, In(n=4))
        row = await settled(client, task_id, State.SUCCEEDED)
    assert failures["left"] == 0
    assert row.attempt == 1  # heartbeats kept the lease alive through the retries
    assert row.result["n"] == 4


async def test_literal_backslash_u0000_in_a_result_is_stored_as_is(client, run_worker):
    text = "\\u0000 literal"

    @task("literal", input=In)
    async def literal(ctx: Any, inp: In) -> str:
        del ctx, inp
        return text

    async with run_worker(Worker(client, [literal])):
        task_id = await client.enqueue(literal, In())
        row = await settled(client, task_id, State.SUCCEEDED)
    assert row.result == text


async def test_non_string_keys_fail_without_retry_and_tuples_become_arrays(client, run_worker):
    @task("intkeys", input=In)
    async def intkeys(ctx: Any, inp: In) -> Any:
        del ctx, inp
        return {1: "x"}

    @task("tuples", input=In)
    async def tuples(ctx: Any, inp: In) -> Any:
        del ctx, inp
        return (1, "two")

    async with run_worker(Worker(client, [intkeys, tuples])):
        bad = await client.enqueue(intkeys, In())
        good = await client.enqueue(tuples, In())
        bad_row = await settled(client, bad, State.FAILED)
        good_row = await settled(client, good, State.SUCCEEDED)
    assert bad_row.attempt == 1
    assert bad_row.error["type"] == "ResultSerializationError"
    assert "keys must be strings" in bad_row.error["message"]
    assert good_row.result == [1, "two"]


async def test_cyclic_and_too_deep_results_fail_without_retry(client, run_worker):
    @task("cyclic", input=In)
    async def cyclic(ctx: Any, inp: In) -> Any:
        del ctx, inp
        loop: dict[str, Any] = {}
        loop["me"] = loop
        return loop

    @task("deep", input=In)
    async def deep(ctx: Any, inp: In) -> Any:
        del ctx, inp
        value: Any = []
        for _ in range(5000):
            value = [value]
        return value

    async with run_worker(Worker(client, [cyclic, deep])):
        cyclic_id = await client.enqueue(cyclic, In(), retries=2)
        deep_id = await client.enqueue(deep, In(), retries=2)
        rows = [
            await settled(client, cyclic_id, State.FAILED),
            await settled(client, deep_id, State.FAILED),
        ]
    for row in rows:
        assert row.attempt == 1  # deterministic bad results never retry
        assert row.reason is Reason.INVALID_RESULT
        assert row.error["type"] == "ResultSerializationError"
    assert "circular" in rows[0].error["message"]
    assert "deeper" in rows[1].error["message"]


async def test_unencodable_exception_text_keeps_the_normal_failure_path(client, run_worker, caplog):
    class Broken(Exception):
        def __str__(self) -> str:
            msg = "no str for you"
            raise ValueError(msg)

    @task("surrogate", input=In)
    async def surrogate(ctx: Any, inp: In) -> None:
        del ctx, inp
        msg = "bad \udcff byte"
        raise RuntimeError(msg)

    @task("broken_str", input=In)
    async def broken_str(ctx: Any, inp: In) -> None:
        del ctx, inp
        raise Broken

    with caplog.at_level(logging.ERROR, logger="fronta.worker"):
        async with run_worker(Worker(client, [surrogate, broken_str, sleep_task])):
            surrogate_id = await client.enqueue(surrogate, In(), retries=1)
            broken_id = await client.enqueue(broken_str, In())
            surrogate_row = await settled(client, surrogate_id, State.FAILED)
            broken_row = await settled(client, broken_id, State.FAILED)
            after = await client.enqueue(sleep_task, In(n=8))  # the worker keeps processing
            after_row = await settled(client, after, State.SUCCEEDED)
    assert surrogate_row.attempt == 2  # retried once, like any RuntimeError
    assert surrogate_row.error["type"] == "RuntimeError"
    assert surrogate_row.error["message"] == "bad \ufffd byte"
    assert broken_row.error["type"].endswith("Broken")  # the qualified name
    assert "str() raised" in broken_row.error["message"]
    assert after_row.result["n"] == 8
    assert not [r for r in caplog.records if "controller crashed" in r.message]


def test_a_worker_object_can_run_again_on_another_event_loop(settings):
    """As `client` and `worker` of a module do in the tests of an application."""
    worker = Worker(Client(settings=settings), [sleep_task])

    async def run(*, stopped=False):
        async with worker.client as client, asyncio.timeout(30):
            # It needs the renewals of its lease.
            task_id = await client.enqueue(sleep_task, In(sleep_s=settings.lease_s + 1))
            if stopped:
                worker.request_shutdown()
                assert await worker.run() == 0
                assert (await client.get_task(task_id)).state is State.QUEUED
            assert await worker.run(until_idle=True) == 0
            row = await client.get_task(task_id)
            assert (row.state, row.attempt) == (State.SUCCEEDED, 1)

    asyncio.run(run())
    asyncio.run(run(stopped=True))
