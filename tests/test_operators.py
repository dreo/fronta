"""Pauses, limits by the CLI, requeue, stats and task metadata."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from click.testing import CliRunner

from fronta import (
    Client,
    NotRequeueable,
    PayloadTooLarge,
    Reason,
    State,
    TaskNotFound,
    Waiting,
    Worker,
    task,
)
from fronta.cli import main
from tests.conftest import running_all, settle, wait_until
from tests.workers import In, fail_task, sleep_task


async def test_pause_survives_publish_and_other_types_drain(client, conn, run_worker):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.pause(task="sleep")
    sleeper = await client.enqueue(sleep_task, In())
    failed = await client.enqueue(fail_task, In())
    async with run_worker(Worker(client, [sleep_task, fail_task])):

        async def other_started():
            return (await client.get_task(failed)).attempt > 0

        await wait_until(other_started)
        assert (await client.get_task(sleeper)).state is State.QUEUED
        assert (await client.store.get_task_type(conn, "sleep")).paused
        await client.resume(task="sleep")

        async def succeeded():
            return (await client.get_task(sleeper)).state is State.SUCCEEDED

        await wait_until(succeeded, timeout=2)


@pytest.mark.parametrize("what", [{"task": "web"}, {"tag": "external"}])
async def test_nothing_starts_after_a_pause_has_returned(client, conn, settings, what):
    @task("web", input=In, tags=["external", "slow"])
    async def web(ctx, inp):
        del ctx, inp

    @task("local", input=In)
    async def local(ctx, inp):
        del ctx, inp

    definitions = [web, local]
    await client.store.publish_types(conn, [d.spec for d in definitions])
    for d in definitions:
        await conn.execute(
            "INSERT INTO fronta.tasks (type, state, input, max_attempts)"
            " SELECT %s, 'queued', '{}', 1 FROM generate_series(1, 3000)",
            (d.name,),
        )

    async def started(name):
        cur = await conn.execute(
            "SELECT count(*) FROM fronta.tasks WHERE type = %s AND state <> 'queued'", (name,)
        )
        return (await cur.fetchone())[0]

    fleet = [Worker(Client(settings=settings), definitions) for _ in range(4)]
    async with running_all(fleet):
        for _ in range(5):
            await client.pause(**what)
            before, others = await started("web"), await started("local")
            await asyncio.sleep(0.15)
            assert await started("web") == before < 3000
            assert await started("local") > others
            await client.resume(**what)

            async def continues(before=before):
                return await started("web") > before

            await wait_until(continues, timeout=2)


async def test_a_paused_tag_holds_a_type_that_a_worker_publishes_later(client, run_worker, caplog):
    @task("new", input=In, tags=["external"])
    async def new(ctx, inp):
        del ctx, inp

    await client.pause(tag="external")
    assert any("'external'" in r.message for r in caplog.records)  # perhaps a wrong name
    async with run_worker(Worker(client, [new, sleep_task])):
        held = await client.enqueue(new, In())
        free = await client.enqueue(sleep_task, In())

        async def succeeded(task_id):
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(lambda: succeeded(free))
        assert (await client.get_task(held)).waiting is Waiting.PAUSED
        # Two pauses hold the type now; each needs its own end.
        await client.pause(task="new")
        await client.resume(tag="external")
        assert (await client.get_task(held)).waiting is Waiting.PAUSED
        await client.resume(task="new")
        await wait_until(lambda: succeeded(held), timeout=2)


@pytest.mark.postgres
async def test_a_pause_waits_for_a_claim_that_has_begun(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.enqueue(sleep_task, In())
    async with await psycopg.AsyncConnection.connect(dsn) as claiming:
        claim = await client.store.claim(claiming, ["sleep"], "w", 30, 1)
        assert len(claim.tasks) == 1
        pausing = asyncio.create_task(client.pause(task="sleep"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(pausing), 0.1)
        await claiming.commit()
        await asyncio.wait_for(pausing, 5)


@pytest.mark.postgres
async def test_a_pause_finds_a_type_that_is_just_being_published(client, conn, dsn):
    spec = replace(sleep_task.spec, tags=("external",))
    async with await psycopg.AsyncConnection.connect(dsn) as publishing:
        await client.store.publish_types(publishing, [spec])
        pausing = asyncio.create_task(client.pause(tag="external"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(pausing), 0.1)
        await publishing.commit()
        await asyncio.wait_for(pausing, 5)
    assert (await client.store.get_task_type(conn, "sleep")).paused


@pytest.mark.postgres
async def test_a_resume_respects_a_pause_of_the_same_moment(client, conn, dsn):
    await client.store.publish_types(conn, [replace(sleep_task.spec, tags=("external",))])
    await client.pause(tag="external")
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        await other.execute("SELECT 1")  # begins the transaction
        await client.store.set_paused(other, "task", "sleep", paused=True)
        resuming = asyncio.create_task(client.resume(tag="external"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(resuming), 0.1)
        await other.commit()
        await asyncio.wait_for(resuming, 5)
    assert (await client.store.get_task_type(conn, "sleep")).paused


@pytest.mark.parametrize("what", [{}, {"task": "a", "tag": "b"}])
async def test_a_pause_names_one_task_type_or_one_tag(client, what):
    with pytest.raises(TypeError, match="exactly one"):
        await client.pause(**what)
    with pytest.raises(TypeError, match="exactly one"):
        await client.resume(**what)


async def test_an_operator_sets_limits_and_pauses_with_the_cli(client, conn, dsn):
    @task("call", input=In, limit="website", tags=["external"])
    async def call(ctx, inp):
        del ctx, inp

    async def fronta(*args):
        result = await asyncio.to_thread(
            CliRunner().invoke, main, args, env={"FRONTA_DSN": dsn}, prog_name="fronta"
        )
        return result.exit_code, result.output

    await client.store.publish_types(conn, [call.spec])
    assert await fronta("limit", "set", "webiste", "--rate", "50", "--running-per-key", "3") == (
        0,
        "webiste: 50 starts in 1 s, burst 5; 3 running for each limit key"
        " (used by: no task type so far)\n",
    )
    code, text = await fronta("limit", "list")
    assert code == 0
    assert "website: NOT SET, these task types wait: call" in text
    assert await fronta("limit", "set", "website", "--rate", "600", "--per", "60") == (
        0,
        "website: 600 starts in 60 s, burst 1 (used by: call)\n",
    )
    [_, website] = await client.limits()
    assert (website.rate, website.per) == (600, timedelta(seconds=60))
    assert await fronta("pause", "--tag", "external") == (0, "paused task types now: call\n")
    assert await fronta("resume", "--tag", "external") == (0, "paused task types now: none\n")
    for wrong in (
        ["pause"],
        ["resume", "--tag", "a", "--task", "b"],
        ["limit", "set", "x", "--rate", "-1"],
        ["limit", "set", "x", "--burst", "1"],
    ):
        code, text = await fronta(*wrong)
        assert (code, "Error: " in text) == (2, True), text


@pytest.mark.postgres
@pytest.mark.parametrize("terminal", [State.FAILED, State.CANCELLED])
async def test_requeue_starts_once_more_and_emits_a_new_transition(
    client, conn, run_worker, terminal
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(), metadata={"trace": "abc"})
    rows = (
        await client.store.claim(conn, types=["sleep"], worker="operator", lease_s=30, count=1)
    ).tasks
    if terminal is State.CANCELLED:
        await client.store.request_cancel(conn, task_id)
    assert await settle(client, conn, rows[0], Reason.ERROR, '{"message":"test"}') is terminal
    async with client.subscribe("requeue", states=[State.QUEUED]) as feed:
        await client.requeue(task_id)
        batch = await asyncio.wait_for(anext(feed), 2)
        assert [(e.id, e.attempt, e.reason) for e in batch.events] == [(task_id, 1, None)]
        await batch.ack()
    row = await client.get_task(task_id)
    assert (row.attempt, row.max_attempts, row.reason) == (1, 2, None)
    assert row.error == {"message": "test"}
    assert row.cancel_requested_at is None
    assert row.metadata == {"trace": "abc"}
    async with run_worker(Worker(client, [sleep_task])):

        async def succeeded():
            return (await client.get_task(task_id)).state is State.SUCCEEDED

        await wait_until(succeeded)
    assert (await client.get_task(task_id)).attempt == 2
    with pytest.raises(NotRequeueable):
        await client.requeue(task_id)
    with pytest.raises(TaskNotFound):
        await client.requeue(999999)


async def test_requeue_refuses_active_tasks_and_dedupe_conflicts(client, conn):
    first = await client.enqueue(sleep_task, In(), key="key")
    with pytest.raises(NotRequeueable):
        await client.requeue(first)
    await client.store.request_cancel(conn, first)
    await client.enqueue(sleep_task, In(), key="key")
    with pytest.raises(NotRequeueable, match="active duplicate"):
        await client.requeue(first)
    assert (await client.get_task(first)).state is State.CANCELLED


async def test_requeue_refuses_a_running_task(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    rows = (await client.store.claim(conn, types=["sleep"], worker="w", lease_s=30, count=1)).tasks
    with pytest.raises(NotRequeueable, match="running"):
        await client.requeue(task_id)
    row = await client.get_task(task_id)
    assert row.state is State.RUNNING
    assert row.token == rows[0].token


@pytest.mark.postgres
async def test_stats_match_seeded_tasks_and_subscription_backlog(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with client.subscribe("stats", states=[State.QUEUED]):
        for _ in range(4):
            await client.enqueue(sleep_task, In())
        await client.enqueue(sleep_task, In(), run_at=datetime.now(UTC) + timedelta(hours=1))
        await client.store.claim(conn, types=["sleep"], worker="stats", lease_s=30, count=2)
        result = await client.stats()
    assert result["types"][0] | {"oldest_due_age_s": 0} == {
        "type": "sleep",
        "queued_due": 2,
        "queued_scheduled": 1,
        "running": 2,
        "oldest_due_age_s": 0,
        "tags": [],
        "limit": None,
        "waiting": None,
        "queued_parked": 0,
    }
    assert result["types"][0]["oldest_due_age_s"] >= 0
    assert result["subscriptions"][0]["backlog"] == 5
    assert result["subscriptions"][0]["oldest_event_age_s"] >= 0


async def test_metadata_reaches_context_and_is_not_propagated(client, settings, run_worker):
    seen = []

    @task("metadata", input=In)
    async def handler(ctx, inp):
        seen.append(ctx.metadata)
        if inp.n == 0:
            await ctx.client.enqueue(handler, In(n=1))

    async with run_worker(Worker(client, [handler])):
        task_id = await client.enqueue(handler, In(n=0), metadata={"trace": "value"})

        async def done():
            return len(seen) == 2

        await wait_until(done)
    assert seen == [{"trace": "value"}, None]
    assert (await client.get_task(task_id)).metadata == {"trace": "value"}
    with pytest.raises(PayloadTooLarge, match="metadata"):
        await client.enqueue(handler, In(), metadata={"value": "x" * settings.progress_cap})
