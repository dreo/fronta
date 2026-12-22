"""Pauses, limits by the CLI, requeue, stats and task metadata."""

import asyncio
import re
import secrets
import sys
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from click.testing import CliRunner
from psycopg import sql

from fronta import (
    Client,
    NotRequeueable,
    PayloadTooLarge,
    Reason,
    Settings,
    State,
    TaskNotFound,
    TypeStats,
    Waiting,
    Worker,
    codec,
    task,
)
from fronta.cli import main
from fronta.model import NewTask
from tests.conftest import CLAIM_TOKEN, FAST, request_cancel, running_all, settle, wait_until
from tests.workers import In, fail_task, limited_task, sleep_task


async def publish(client, spec):
    async with client.store.short() as tx:
        return await client.store.publish_types(tx, [spec])


async def run_cli(dsn, *args):
    result = await asyncio.to_thread(
        CliRunner().invoke, main, args, env={"FRONTA_DSN": dsn}, prog_name="fronta"
    )
    return result.exit_code, result.output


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
            " SELECT %s, 'queued', '{}', 1 FROM generate_series(1, 20000)",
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

            async def others_start(others=others):
                return await started("local") > others

            await asyncio.sleep(0.15)
            await wait_until(others_start)
            assert await started("web") == before < 20000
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
@pytest.mark.parametrize("change", ["pause", "resume", "set_limit", "deployment"])
async def test_no_claim_overtakes_a_change_that_waits(client, conn, dsn, change):
    """Claims of 16 busy workers overlap: a pause waited for 30 s and failed."""
    await client.set_limit("service")  # without numbers: a claim locks no limit
    spec = limited_task.spec
    await client.store.publish_types(conn, [spec])
    await client.enqueue_many(limited_task, [In()] * 2)
    async with await psycopg.AsyncConnection.connect(dsn) as claiming:
        assert len((await client.store.claim(claiming, ["limited"], "w", 30, 1)).tasks) == 1
        changing = asyncio.create_task(
            {
                "pause": lambda: client.pause(task="limited"),
                "resume": lambda: client.resume(task="limited"),
                "set_limit": lambda: client.set_limit("service", running=9),
                "deployment": lambda: publish(client, replace(spec, tags=("new",))),
            }[change]()
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(changing), 0.1)
        next_claim = asyncio.create_task(client.store.claim(conn, ["limited"], "w", 30, 1))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(next_claim), 0.1)
        await claiming.commit()
        await asyncio.wait_for(changing, 5)
        assert len((await next_claim).tasks) == (0 if change == "pause" else 1)


@pytest.mark.postgres
async def test_a_claim_ends_also_if_its_worker_does_not_read(client, conn, dsn):
    """A handler that blocked the event loop kept the claim of a large task open, and any pause."""
    data = secrets.token_hex(12 * 2**20)  # more than all buffers on the way take
    async with conn.transaction():
        await client.store.publish_types(conn, [sleep_task.spec])
        await client.store.enqueue(conn, NewTask("sleep", codec.encode({"data": data})))
    claiming = asyncio.create_task(client.store.claim(conn, ["sleep"], "w", 30, 5))
    for _ in range(20):
        await asyncio.sleep(0)  # it sends the claim
    with psycopg.connect(dsn, autocommit=True) as other:  # blocks the event loop
        other.execute("SET statement_timeout = '2s'")
        until = time.monotonic() + 2
        while not (other.execute("SELECT 1 FROM fronta.tasks WHERE state = 'running'").fetchone()):
            assert time.monotonic() < until
            time.sleep(0.01)  # as a bad handler
        other.execute("SELECT fronta.set_paused('task', 'sleep', true)")
    ((row,), _) = await asyncio.wait_for(claiming, 5)
    assert row.input == {"data": data}


def _answers(trace: str) -> list[tuple[str, int]]:
    """What libpq sent and the bytes that came back, for each round trip."""
    found = []
    for part in re.split(r"\tReadyForQuery\t.*", trace)[:-1]:
        found.append((part, sum(map(int, re.findall(r"^[-\d]+ [:.\d]+\tB\t(\d+)\t", part, re.M)))))
    return found


@pytest.mark.skipif(sys.platform != "linux", reason="psycopg can trace only on Linux")
@pytest.mark.postgres
async def test_no_answer_with_the_lock_of_all_claims_can_grow(client, conn, tmp_path):
    """The lock lasts until the server has sent the answer. If that is more than the buffers of a
    connection take and nobody reads it, a pause and all claims would wait."""
    store, trace = client.store, tmp_path / "trace"
    many = [replace(sleep_task.spec, name=f"{n:0250}", tags=("many",)) for n in range(1000)]
    await store.publish_types(conn, [sleep_task.spec])
    keys = [f"{n:01024}" for n in range(256)]
    ids = await client.enqueue_many(sleep_task, [In()] * 256, key=keys, limit_key="k" * 1024)
    cur = await conn.execute(
        "INSERT INTO fronta.tasks (type, state, input, max_attempts, token, lease_until)"
        " SELECT 'job', 'running', '{}', 1, %s, now() + interval '1 min'"
        " FROM generate_series(1, 20000) RETURNING id",
        (CLAIM_TOKEN,),
    )
    leases = [(id, CLAIM_TOKEN) for (id,) in await cur.fetchall()]
    with trace.open("w") as file:
        conn.pgconn.trace(file.fileno())
        found = await store.publish_types(conn, many)
        paused = await store.set_paused(conn, "tag", "many", paused=True)
        claim = await store.claim(conn, ["sleep"], "w", 30, 256)
        started = await store.mark_started(conn, leases, 30)
        conn.pgconn.untrace()
    sizes = _answers(trace.read_text())
    with_lock = {
        function: max(size for sent, size in sizes if f"fronta.{function}(" in sent)
        for function in ("publish_types", "set_paused", "claim", "mark_started")
    }
    assert {function: size for function, size in with_lock.items() if size > 100_000} == {}
    assert max(size for _, size in sizes) > 200_000  # the rest came without the lock
    assert [p.name for p in found] == [s.name for s in many]
    assert paused == {s.name: True for s in many}
    assert [(row.id, row.key, row.limit_key) for row in claim.tasks] == [
        (id, key, "k" * 1024) for id, key in zip(ids, keys, strict=True)
    ]
    assert len(started) == 20_000


@pytest.mark.postgres
async def test_plans_that_the_server_logs_for_its_clients_do_not_come_to_fronta(dsn, conn):
    """Nobody reads them: they could fill the socket of a claim that holds the lock of claims."""
    database = sql.Identifier(conn.info.dbname)
    logged = {"client_min_messages": "log", "debug_print_plan": "on"}
    for name, value in logged.items():
        change = sql.SQL("ALTER DATABASE {} SET {} = {}")
        await conn.execute(change.format(database, sql.Identifier(name), sql.Literal(value)))
    fronta, yours = [], []
    try:
        async with Client(settings=Settings(dsn=dsn, **FAST)) as client:
            async with client.store.short() as tx:
                tx.add_notice_handler(fronta.append)
                await client.store.claim(tx, ["sleep"], "w", 30, 1)
            async with client.transaction() as tx:
                tx.conn.add_notice_handler(yours.append)
                await tx.conn.execute("SELECT 1")
    finally:
        for name in logged:
            reset = sql.SQL("ALTER DATABASE {} RESET {}").format(database, sql.Identifier(name))
            await conn.execute(reset)
    assert fronta == []
    assert yours != []


@pytest.mark.postgres
async def test_two_deployments_at_once_do_not_mix(client, conn, dsn):
    """Each one saw the types as they were before the other, and wrote only its own difference."""
    one, two = (replace(sleep_task.spec, name=name) for name in ("one", "two"))
    tagged = [replace(spec, tags=("hold",)) for spec in (one, two)]
    for spec in (one, two):
        await publish(client, spec)
    await client.pause(tag="hold")

    async def deploy(specs):
        async with client.store.short() as tx:
            return await client.store.publish_types(tx, specs)

    async with await psycopg.AsyncConnection.connect(dsn) as claiming:
        await claiming.execute(
            "SELECT pg_advisory_xact_lock_shared(hashtextextended('fronta.claim', 0))"
        )
        deployments = []
        for specs in ([tagged[0], two], [one, tagged[1]]):
            deployments.append(asyncio.create_task(deploy(specs)))
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(deployments[-1]), 0.2)
    first, second = await asyncio.wait_for(asyncio.gather(*deployments), 5)
    assert [p.replaced for p in first] == [one.fingerprint, two.fingerprint]
    assert [p.replaced for p in second] == [tagged[0].fingerprint, two.fingerprint]
    types = await client.store.get_task_types(conn)
    assert [(t.name, t.tags, t.paused) for t in types] == [
        ("one", [], False),
        ("two", ["hold"], True),
    ]


@pytest.mark.postgres
async def test_a_limit_in_use_by_an_open_transaction_stops_no_other_task(client, conn, dsn):
    """Then `set_limit` waits. It must not hold the lock of all claims meanwhile."""
    await client.set_limit("service", running=5)
    await publish(client, sleep_task.spec)
    await client.enqueue(sleep_task, In())
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        await other.execute("SELECT 1 FROM fronta.limits FOR UPDATE")  # as the end of an attempt
        changing = asyncio.create_task(client.set_limit("service", running=6))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(changing), 0.1)
        claim = await asyncio.wait_for(client.store.claim(conn, ["sleep"], "w", 30, 1), 2)
        assert len(claim.tasks) == 1
        await other.commit()
        await asyncio.wait_for(changing, 5)


@pytest.mark.postgres
async def test_a_worker_that_starts_again_waits_for_no_claim(client, dsn):
    await publish(client, sleep_task.spec)
    await client.enqueue(sleep_task, In())
    async with await psycopg.AsyncConnection.connect(dsn) as claiming:
        assert len((await client.store.claim(claiming, ["sleep"], "w", 30, 1)).tasks) == 1
        await asyncio.wait_for(publish(client, sleep_task.spec), 1)


async def test_the_last_change_of_a_type_is_no_restart_of_a_worker(client, conn):
    await publish(client, sleep_task.spec)
    first = await client.store.get_task_type(conn, "sleep")
    await publish(client, sleep_task.spec)
    assert await client.store.get_task_type(conn, "sleep") == first
    await publish(client, replace(sleep_task.spec, tags=("new",)))
    assert (await client.store.get_task_type(conn, "sleep")).updated_at > first.updated_at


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
        return await run_cli(dsn, *args)

    await client.store.publish_types(conn, [call.spec])
    assert await fronta("limit", "set", "webiste", "--rate", "50", "--running-per-key", "3") == (
        0,
        "webiste: 50 starts in 1 s, burst 5 (can start now); 3 running for each limit key"
        " (now 0 full); used by: no task type so far\n",
    )
    code, text = await fronta("limit", "list")
    assert code == 0
    assert "website: NOT SET, so its tasks wait; used by: call\n" in text
    assert await fronta("limit", "set", "website", "--rate", "600", "--per", "60") == (
        0,
        "website: 600 starts in 60 s, burst 1 (can start now); used by: call\n",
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
        ["limit", "set", "x", "--rate", "1_0"],
        ["limit", "set", "x", "--running", "1_0"],
    ):
        code, text = await fronta(*wrong)
        assert (code, "Error: " in text) == (2, True), text


async def test_an_operator_finds_out_with_the_cli_what_happens(client, conn, dsn, run_worker):
    await client.store.publish_types(conn, [replace(sleep_task.spec, tags=("external",))])
    await client.pause(tag="external")
    waits = await client.enqueue(sleep_task, In(), key="a\x1b[2Jb\nc")
    async with run_worker(Worker(client, [fail_task])):
        failed = await client.enqueue(fail_task, In(n=7))
        await wait_until(lambda: _is(client, failed, State.FAILED))

    code, text = await run_cli(dsn, "stats")
    assert code == 0
    [fail, sleep] = [line.split() for line in text.splitlines()[1:3]]
    assert fail == ["fail", "0", "0", "0", "-", "-", "-", "-"]
    assert sleep[:4] == ["sleep", "0", "1", "0"]
    assert sleep[-3:] == ["paused", "-", "external"]
    assert "paused: tag external, since " in text

    code, text = await run_cli(dsn, "task", "get", str(failed))
    assert code == 0
    assert "reason: error\n" in text
    assert "error.message: failing on purpose (7)\n" in text
    assert "error.traceback:\n  Traceback (most recent call last):\n" in text
    code, text = await run_cli(dsn, "task", "get", str(waits))
    assert "waiting: paused\n" in text
    assert "key:\n  a\N{REPLACEMENT CHARACTER}[2Jb\n  c\n" in text  # it cannot look like a field

    code, text = await run_cli(dsn, "task", "list", "--limit", "1")
    [_, row, more] = text.splitlines()
    assert row.split()[:5] == [str(failed), "fail", "failed", "error", "1/1"]
    assert more == f"more: --before {failed}"
    code, text = await run_cli(dsn, "task", "list", "--before", str(failed), "--state", "queued")
    assert [line.split()[0] for line in text.splitlines()] == ["id", str(waits)]
    assert "\x1b" not in text
    assert await run_cli(dsn, "task", "get", "999999") == (1, "Error: no task 999999\n")
    for wrong in (
        ["list", "--state", "wrong"],
        ["get", f"0_{waits}"],  # Python reads all of these as numbers
        ["get", f" {waits}"],
        ["list", "--before", "1_0"],
        ["list", "--limit", "1_0"],
        ["list", "--limit", "1001"],
    ):
        code, text = await run_cli(dsn, "task", *wrong)
        assert code == 2, text


async def test_an_operator_cancels_a_task_and_starts_it_again_with_the_cli(client, dsn, run_worker):
    task_id = await client.enqueue(sleep_task, In(sleep_s=60))
    assert await run_cli(dsn, "task", "cancel", f"{task_id}") == (
        0,
        f"task {task_id} is cancelled\n",
    )
    assert await run_cli(dsn, "task", "requeue", f"{task_id}") == (0, f"task {task_id} is queued\n")
    async with run_worker(Worker(client, [sleep_task])):
        await wait_until(lambda: _is(client, task_id, State.RUNNING))
        code, text = await run_cli(dsn, "task", "cancel", f"{task_id}")
        assert (code, text) == (0, f"task {task_id} is asked to stop\n")
        await wait_until(lambda: _is(client, task_id, State.CANCELLED))
    code, text = await run_cli(dsn, "task", "cancel", f"{task_id}")
    assert (code, text) == (1, f"Error: task {task_id} is cancelled\n")
    await run_cli(dsn, "task", "requeue", f"{task_id}")
    code, text = await run_cli(dsn, "task", "requeue", f"{task_id}")
    assert (code, "is queued; only failed or cancelled tasks" in text) == (1, True)
    for action in ("cancel", "requeue"):
        assert await run_cli(dsn, "task", action, "999999") == (1, "Error: no task 999999\n")
        assert (await run_cli(dsn, "task", action, "1_0"))[0] == 2


async def test_task_get_does_not_print_the_token_of_the_attempt(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    await client.store.claim(conn, ["sleep"], "w", 30, 1, token=CLAIM_TOKEN)
    _, text = await run_cli(dsn, "task", "get", str(task_id))
    assert "state: running" in text
    assert str(CLAIM_TOKEN) not in text
    assert "token" not in text


async def _is(client, task_id, state):
    return (await client.get_task(task_id)).state is state


@pytest.mark.parametrize("terminal", [State.FAILED, State.CANCELLED])
async def test_requeue_starts_once_more_and_emits_a_new_transition(
    client, conn, run_worker, terminal
):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In(), metadata={"trace": "abc"})
    rows = (
        await client.store.claim(
            conn, types=["sleep"], worker="operator", lease_s=30, count=1, token=CLAIM_TOKEN
        )
    ).tasks
    if terminal is State.CANCELLED:
        await request_cancel(client, conn, task_id)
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
    await request_cancel(client, conn, first)
    await client.enqueue(sleep_task, In(), key="key")
    with pytest.raises(NotRequeueable, match="active duplicate"):
        await client.requeue(first)
    assert (await client.get_task(first)).state is State.CANCELLED


async def test_requeue_refuses_a_running_task(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    task_id = await client.enqueue(sleep_task, In())
    await client.store.claim(
        conn, types=["sleep"], worker="w", lease_s=30, count=1, token=CLAIM_TOKEN
    )
    with pytest.raises(NotRequeueable, match="running"):
        await client.requeue(task_id)
    row = await client.get_task(task_id)
    assert row.state is State.RUNNING
    assert await settle(client, conn, row, "succeed", "null") is State.SUCCEEDED


async def test_stats_match_seeded_tasks_and_subscription_backlog(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with client.subscribe("stats", states=[State.QUEUED]):
        for _ in range(4):
            await client.enqueue(sleep_task, In())
        await client.enqueue(sleep_task, In(), run_at=datetime.now(UTC) + timedelta(hours=1))
        await client.store.claim(conn, types=["sleep"], worker="stats", lease_s=30, count=2)
        result = await client.stats()
    [sleep] = result.types
    assert replace(sleep, oldest_due_age_s=0) == TypeStats(
        type="sleep",
        tags=[],
        limit=None,
        waiting=None,
        workflow=None,
        queued_due=2,
        queued_scheduled=1,
        queued_parked=0,
        running=2,
        oldest_due_age_s=0,
        lease_ended_s=None,
    )
    assert sleep.oldest_due_age_s >= 0
    assert result.pauses == []
    assert result.subscriptions[0].backlog == 5
    assert result.subscriptions[0].oldest_event_age_s >= 0


async def test_stats_tells_that_the_worker_of_a_running_task_is_gone(client, conn, dsn):
    await client.store.publish_types(conn, [sleep_task.spec])
    await client.enqueue(sleep_task, In())
    await client.store.claim(conn, types=["sleep"], worker="gone", lease_s=0.2, count=1)
    await asyncio.sleep(0.5)
    [sleep] = (await client.stats()).types
    assert 0.1 < sleep.lease_ended_s < 60
    _, text = await run_cli(dsn, "stats")
    assert "sleep: the worker of a running task is gone for " in text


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
