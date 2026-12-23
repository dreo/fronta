"""`ctx.stream` and `client.stream`: live text for watching, also a lot of it, on both stores."""

from __future__ import annotations

import asyncio
import contextlib
import time
from uuid import uuid4

import pytest

from fronta import Client, InvalidInput, State, TaskNotFound, Worker, stream, task
from fronta.config import Settings
from fronta.model import StreamPart, StreamPlace
from tests.conftest import CLAIM_TOKEN, FAST
from tests.workers import In, sleep_task


async def read(client, task_id, **options):
    return [chunk async for chunk in client.stream(task_id, **options)]


def text_of(chunks):
    return "".join(chunk.text for chunk in chunks)


@contextlib.asynccontextmanager
async def at_work(client, run_worker, handler, **options):
    """One running task with this handler: its id, and an event that lets the handler go on."""
    started, go = asyncio.Event(), asyncio.Event()

    async def run(ctx, _inp):
        started.set()
        return await handler(ctx, go)

    job = task("job", input=In, **options)(run)
    async with run_worker(Worker(client, [job])):
        task_id = await client.enqueue(job, In())
        await asyncio.wait_for(started.wait(), 10)
        yield task_id, go


# ---------------------------------------------------------------------------- reading


async def test_readers_get_all_text_live_and_end_with_the_task(client, run_worker):
    async def handler(ctx, go):
        await ctx.stream("one ")
        await ctx.stream("")
        await ctx.stream("dvě\n")
        await go.wait()
        await ctx.stream("three")

    async with at_work(client, run_worker, handler) as (task_id, go):
        first, text = client.stream(task_id), ""
        while text != "one dvě\n":
            chunk = await asyncio.wait_for(anext(first), 5)
            assert (chunk.restarted, chunk.skipped) == (False, 0)
            text += chunk.text
        others = [asyncio.create_task(read(client, task_id)) for _ in range(3)]
        await asyncio.sleep(0.5)
        go.set()
        assert text_of([c async for c in first]) == "three"
        for other in others:
            assert text_of(await asyncio.wait_for(other, 5)) == "one dvě\nthree"
        assert text_of(await read(client, task_id)) == "one dvě\nthree"  # after the end too


async def test_a_reader_continues_after_a_lost_connection(client, run_worker):
    async def handler(ctx, go):
        await ctx.stream("žluťoučký ")
        await go.wait()
        await ctx.stream("kůň")

    async with at_work(client, run_worker, handler) as (task_id, go):
        first = client.stream(task_id)
        position = (await anext(first)).position
        await first.aclose()
        go.set()
        assert text_of(await read(client, task_id, after=position)) == "kůň"
        (last,) = await read(client, task_id, after=position)
        assert await read(client, task_id, after=last.position) == []


async def test_a_reader_waits_for_the_start_and_hears_of_a_new_attempt(client, run_worker):
    async def handler(ctx, go):
        await ctx.stream(f"attempt {ctx.attempt} ")
        if ctx.attempt == 1:
            await go.wait()
            msg = "once more"
            raise RuntimeError(msg)
        await ctx.stream("done")

    async with at_work(client, run_worker, handler, retries=1) as (task_id, go):
        chunks = client.stream(task_id)
        old = await anext(chunks)
        go.set()
        new = [chunk async for chunk in chunks]
        assert (old.text, old.restarted) == ("attempt 1 ", False)
        assert (text_of(new), new[0].restarted) == ("attempt 2 done", True)
        assert [chunk.restarted for chunk in new[1:]] == [False] * len(new[1:])
        after = await read(client, task_id, after=old.position)
        assert (text_of(after), after[0].restarted) == ("attempt 2 done", True)
        fresh = await read(client, task_id)
        assert (text_of(fresh), fresh[0].restarted) == ("attempt 2 done", False)


async def test_a_shutdown_gives_the_attempt_back_but_its_text_is_a_new_one(client, run_worker):
    """Both starts are attempt 1, so the number does not tell them apart."""

    async def write(ctx, _inp):
        await ctx.stream(f"start {len(starts)}: {'x' * (100 - 50 * len(starts))}")
        starts.append(ctx.attempt)
        if len(starts) == 1:
            await asyncio.sleep(60)

    starts = []
    job = task("job", input=In)(write)
    worker = Worker(client, [job])
    async with run_worker(worker):
        task_id = await client.enqueue(job, In())
        old = await asyncio.wait_for(anext(client.stream(task_id)), 5)
        worker.request_shutdown()
        worker.request_shutdown()
    reader = asyncio.create_task(read(client, task_id, after=old.position))
    async with run_worker(Worker(client, [job])):
        new = await asyncio.wait_for(reader, 10)
    assert starts == [1, 1]
    assert old.text == "start 0: " + "x" * 100
    assert (text_of(new), new[0].restarted) == ("start 1: " + "x" * 50, True)


async def test_a_new_attempt_without_text_ends_the_old_text(client, run_worker):
    async def handler(ctx, go):
        if ctx.attempt == 1:
            await ctx.stream("provisional")
            await go.wait()
            msg = "once more"
            raise RuntimeError(msg)

    async with at_work(client, run_worker, handler, retries=1) as (task_id, go):
        chunks = client.stream(task_id)
        old = await anext(chunks)
        go.set()
        new = [chunk async for chunk in chunks]
        assert [(chunk.text, chunk.restarted) for chunk in new] == [("", True)]
        assert await read(client, task_id, after=new[0].position) == []
        after = await read(client, task_id, after=old.position)
        assert [(chunk.text, chunk.restarted) for chunk in after] == [("", True)]
        assert await read(client, task_id) == []


async def test_a_task_without_text_and_one_that_is_not_there(client, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        assert await read(client, await client.enqueue(sleep_task, In())) == []
    with pytest.raises(TaskNotFound, match="no task 999"):
        await read(client, 999)
    for wrong in ("x", "1", "-1-2", "1-2-3", "1-2 "):
        with pytest.raises(InvalidInput, match="`position` of a chunk"):
            await read(client, 1, after=wrong)
    cancelled = await client.enqueue(sleep_task, In())
    await client.cancel(cancelled)
    assert await read(client, cancelled) == []


async def test_a_closed_client_ends_its_readers(dsn):
    async with Client(settings=Settings(dsn=dsn, **FAST)) as client:
        waiting = asyncio.create_task(read(client, await client.enqueue(sleep_task, In())))
        await asyncio.sleep(0.3)
        assert not waiting.done()
    with pytest.raises(RuntimeError, match="the client was closed"):
        await asyncio.wait_for(waiting, 5)
    with pytest.raises(RuntimeError, match="not open"):
        await read(client, 1)


async def test_many_readers_cost_one_query(client, monkeypatch):
    original, asked = client.store.read_streams, []

    async def read_streams(tx, places):
        asked.append(len(places))
        return await original(tx, places)

    monkeypatch.setattr(client.store, "read_streams", read_streams)
    ids = await client.enqueue_many(sleep_task, [In() for _ in range(40)])
    readers = [asyncio.create_task(read(client, id)) for id in ids]
    await asyncio.sleep(1.1)
    assert max(asked) == 32
    assert len(asked) <= 2 * 7
    for reader in readers:
        reader.cancel()
    await asyncio.wait(readers)
    count = len(asked)
    await asyncio.sleep(0.5)
    assert len(asked) <= count + 1  # nobody reads, so nobody asks


# ---------------------------------------------------------------------------- a lot of text


async def test_a_flood_keeps_its_newest_text(client, run_worker):
    async def handler(ctx, _go):
        for number in range(300_000):
            await ctx.stream(f"line {number:07}\n")
        await ctx.stream("THE END")

    async with at_work(client, run_worker, handler) as (task_id, _):
        chunks = await asyncio.wait_for(read(client, task_id), 60)
    text, size = text_of(chunks), 300_000 * 13 + 7
    assert text.endswith("line 0299999\nTHE END")
    assert sum(chunk.skipped for chunk in chunks) + len(text) == size
    for chunk in chunks:  # what is left are whole lines
        assert chunk.text.startswith("line ")
    assert chunks[-1].position.endswith(f"-{size}")
    late = await read(client, task_id)
    assert text_of(late).endswith("THE END")
    assert len(text_of(late)) <= client.settings.stream_cap
    assert sum(chunk.skipped for chunk in late) > 0


async def test_only_the_newest_text_stays(dsn, run_worker):
    settings = Settings(dsn=dsn, **FAST, stream_cap=64 * 1024)

    async def handler(ctx, _go):
        for number in range(12):
            await ctx.stream(chr(97 + number) * 20_000)
            await asyncio.sleep(0.25)

    async with Client(settings=settings) as client:
        async with at_work(client, run_worker, handler) as (task_id, _):
            assert text_of(await read(client, task_id)) == "".join(
                chr(97 + number) * 20_000 for number in range(12)
            )
        (late,) = await read(client, task_id)
    assert (late.text, late.skipped) == ("j" * 20_000 + "k" * 20_000 + "l" * 20_000, 180_000)


async def test_a_flood_does_not_hold_up_other_tasks(client, run_worker):
    """The loud ones and the quiet one share the worker; the quiet one loses nothing."""

    @task("loud", input=In)
    async def loud(ctx, inp):
        ends = time.monotonic() + inp.sleep_s
        while time.monotonic() < ends:
            await ctx.stream("x" * 50_000)

    @task("quiet", input=In)
    async def quiet(ctx, _inp):
        for number in range(20):
            await ctx.stream(f"{number} {time.time()}\n")
            await asyncio.sleep(0.1)

    async with run_worker(Worker(client, [loud, quiet])):
        await client.enqueue_many(loud, [In(sleep_s=3) for _ in range(3)])
        task_id = await client.enqueue(quiet, In())
        delays, lines = [], []
        async for chunk in client.stream(task_id):
            assert chunk.skipped == 0
            lines += chunk.text.splitlines()
            delays.append(time.time() - float(chunk.text.splitlines()[-1].split()[1]))
    assert [int(line.split()[0]) for line in lines] == list(range(20))
    assert sorted(delays)[len(delays) // 2] < 1


async def test_short_tasks_do_not_make_more_writes(client, run_worker, monkeypatch):
    """The end of a task waits for the next write and does not make its own."""
    write_stream, writes = client.store.write_stream, []

    async def counted(tx, parts):
        writes.append(len(parts))
        await write_stream(tx, parts)

    @task("short", input=In)
    async def short(ctx, _inp):
        await ctx.stream("abc")

    monkeypatch.setattr(client.store, "write_stream", counted)
    async with run_worker(Worker(client, [short])):
        started = time.monotonic()
        ids = await client.enqueue_many(short, [In() for _ in range(30)])
        texts = [text_of(await asyncio.wait_for(read(client, id), 20)) for id in ids]
        took = time.monotonic() - started
    assert texts == ["abc"] * 30
    assert len(writes) <= took / stream.WRITE_S + 1


async def test_any_text_can_be_stored(client, run_worker):
    async def handler(ctx, _go):
        await ctx.stream("a\0b\ud800c😀")

    async with at_work(client, run_worker, handler) as (task_id, _):
        assert text_of(await read(client, task_id)) == "a\ufffdb\ufffdc😀"


# ---------------------------------------------------------------------------- trouble


async def test_an_outage_delays_the_text_but_not_the_task(client, run_worker, monkeypatch):
    """The same parts come again, also those that the database has stored without an answer."""
    original, down = client.store.write_stream, []

    async def write_stream(tx, parts):
        if down:
            await original(tx, parts)
            raise client.store.TEMPORARY_ERRORS[0]("simulated outage")
        await original(tx, parts)

    async def handler(ctx, _go):
        for number in range(20):
            await ctx.stream(f"{number} ")
            if number in (5, 12):
                down.append(1) if number == 5 else down.clear()
            await asyncio.sleep(0.1)

    monkeypatch.setattr(client.store, "write_stream", write_stream)
    async with at_work(client, run_worker, handler) as (task_id, _):
        chunks = await asyncio.wait_for(read(client, task_id), 20)
    assert text_of(chunks) == "".join(f"{n} " for n in range(20))
    assert (await client.get_task(task_id)).state is State.SUCCEEDED


async def test_a_database_that_never_takes_the_text_only_delays_the_end(
    client, run_worker, monkeypatch, caplog
):
    async def write_stream(_tx, _parts):
        raise client.store.TEMPORARY_ERRORS[0]("simulated outage")

    async def handler(ctx, _go):
        await ctx.stream("lost")

    monkeypatch.setattr(client.store, "write_stream", write_stream)
    began = time.monotonic()
    async with at_work(client, run_worker, handler) as (task_id, _):
        assert await asyncio.wait_for(read(client, task_id), 20) == []
    assert (await client.get_task(task_id)).state is State.SUCCEEDED
    assert time.monotonic() - began < 10
    assert "the last text of task" in caplog.text


async def test_no_error_of_the_stream_reaches_the_tasks(client, run_worker, monkeypatch, caplog):
    async def write_stream(_tx, _parts):
        raise ValueError("a bug")

    async def handler(ctx, go):
        await ctx.stream("lost")
        await go.wait()
        await ctx.stream("too")
        return "done"

    monkeypatch.setattr(client.store, "write_stream", write_stream)
    async with at_work(client, run_worker, handler) as (task_id, go):
        await asyncio.sleep(0.5)
        go.set()
        assert await asyncio.wait_for(read(client, task_id), 10) == []
    row = await client.get_task(task_id)
    assert (row.state, row.result) == (State.SUCCEEDED, "done")
    assert "cannot be stored" in caplog.text


async def test_a_reader_survives_a_short_outage_and_hears_of_a_long_one(client, monkeypatch):
    original, down = client.store.read_streams, [1]

    async def read_streams(tx, places):
        if down:
            raise client.store.TEMPORARY_ERRORS[0]("simulated outage")
        return await original(tx, places)

    monkeypatch.setattr(client.store, "read_streams", read_streams)
    task_id = await client.enqueue(sleep_task, In())
    waiting = asyncio.create_task(read(client, task_id))
    await asyncio.sleep(0.5)
    down.clear()
    await client.cancel(task_id)
    assert await asyncio.wait_for(waiting, 5) == []
    down.append(1)
    monkeypatch.setattr(stream, "_OUTAGE_S", 0.3)
    with pytest.raises(client.store.TEMPORARY_ERRORS[0], match="simulated outage"):
        await asyncio.wait_for(read(client, task_id), 5)


async def test_an_attempt_that_lost_its_lease_writes_nothing(client, conn):
    store = client.store
    task_id = await client.enqueue(sleep_task, In())
    await store.publish_types(conn, [sleep_task.spec])
    await store.claim(conn, ["sleep"], "w", 60, 1, token=CLAIM_TOKEN)
    part = StreamPart(task_id, CLAIM_TOKEN, 0, "mine", 0)
    await store.write_stream(conn, [part, part._replace(token=uuid4(), start=4)])
    await store.write_stream(conn, [part])
    (news,) = await store.read_streams(conn, [StreamPlace(task_id, 0, 0)])
    assert (news.known, news.ended, [p[1:] for p in news.parts]) == (True, False, [(0, "mine")])


async def test_old_text_is_deleted(client, conn, run_worker):
    async def handler(ctx, _go):
        await ctx.stream("x")

    async with at_work(client, run_worker, handler) as (task_id, _):
        await read(client, task_id)
    assert await client.store.purge_streams(conn, 3600) == 0
    assert text_of(await read(client, task_id)) == "x"
    assert await client.store.purge_streams(conn, 0) == 1
    assert await client.store.purge_streams(conn, 0) == 0
    assert await read(client, task_id) == []
