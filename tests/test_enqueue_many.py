"""`enqueue_many`: one commit, ids in the order of the inputs, no duplicates and no deadlocks."""

from __future__ import annotations

import asyncio
import contextlib
import math

import psycopg
import pytest
from psycopg.rows import dict_row, namedtuple_row, scalar_row

from fronta import InvalidInput, PayloadTooLarge, State, Worker, transactions
from tests.conftest import wait_until
from tests.workers import In, sleep_task

STATEMENTS = 2500  # tasks that need more than one statement


async def rows(conn, query):
    return await (await conn.execute(query)).fetchall()


async def stored(conn):
    return (await rows(conn, "SELECT count(*) FROM fronta.tasks"))[0][0]


async def blocked(conn, count):
    """Wait until so many connections wait for a lock."""

    async def check():
        cur = await conn.execute(
            "SELECT count(*) FROM pg_stat_activity"
            " WHERE datname = current_database() AND wait_event_type = 'Lock'"
        )
        return (await cur.fetchone())[0] == count

    await wait_until(check)


def caller_with_hook(dsn, after_insert):
    """A connection of an application; it awaits `after_insert(inputs)` after each insert."""

    class Cursor(psycopg.AsyncCursor):
        async def execute(self, query, params=None, **options):
            await super().execute(query, params, **options)
            if params and "inputs" in params:
                await after_insert(params["inputs"])
            return self

    return psycopg.AsyncConnection.connect(dsn, cursor_factory=Cursor)


async def test_each_input_becomes_a_task_with_the_options_of_enqueue(client):
    ids = await client.enqueue_many(
        sleep_task,
        [In(n=1), {"n": 2}, In(n=3)],
        retries=2,
        priority=5,
        key=["a", None, "c"],
        limit_key=["x", "y", None],
        metadata={"run": 7},
    )
    added = [await client.get_task(id) for id in ids]
    assert [row.input["n"] for row in added] == [1, 2, 3]
    assert [row.key for row in added] == ["a", None, "c"]
    assert [row.limit_key for row in added] == ["x", "y", None]
    for row in added:
        assert (row.state, row.max_attempts, row.priority) == (State.QUEUED, 3, 5)
        assert row.metadata == {"run": 7}
    assert await client.enqueue_many(sleep_task, []) == []


async def test_one_text_is_the_limit_key_of_all_tasks_and_one_key_makes_one_task(client, conn):
    await client.enqueue_many(sleep_task, [In(), In()], limit_key="site")
    assert await rows(conn, "SELECT limit_key FROM fronta.tasks") == [("site",), ("site",)]
    assert len(set(await client.enqueue_many(sleep_task, [In(), In()], key="same"))) == 1


@pytest.mark.parametrize("count", [10, STATEMENTS])
async def test_tasks_start_in_the_order_of_the_inputs_whatever_their_keys(client, conn, count):
    await client.store.publish_types(conn, [sleep_task.spec])
    keys = [f"{n:05}"[::-1] for n in range(count)]
    ids = await client.enqueue_many(sleep_task, [In(n=n) for n in range(count)], key=keys)
    claim = await client.store.claim(conn, ["sleep"], "w", 30, 200)
    assert [row.input["n"] for row in claim.tasks] == list(range(min(count, 200)))
    assert dict(await rows(conn, "SELECT id, key FROM fronta.tasks")) == dict(
        zip(ids, keys, strict=True)
    )


async def test_a_taken_key_gives_the_id_of_its_task(client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    running = await client.enqueue(sleep_task, In(), key="running")
    await client.store.claim(conn, ["sleep"], "w", 30, 1)
    queued = await client.enqueue(sleep_task, In(n=1), key="queued")
    ended = await client.enqueue(sleep_task, In(), key="ended")
    await client.cancel(ended)

    new = [f"new{n}" for n in range(STATEMENTS)]
    keys = ["twice", "queued", "running", *new, "ended", "twice"]
    inputs = [In(n=n + 100) for n in range(len(keys))]
    ids = await client.enqueue_many(sleep_task, inputs, key=keys)
    assert ids[1:3] == [queued, running]
    assert ids[0] == ids[-1]
    assert (await client.get_task(ids[0])).input["n"] == 100  # the first input wins
    assert ids[-2] != ended
    assert (await client.get_task(queued)).input["n"] == 1  # the old task stays as it is
    assert await stored(conn) == 3 + len(new) + 2
    assert await client.enqueue_many(sleep_task, [In()] * len(keys), key=keys) == ids


@pytest.mark.postgres
async def test_a_key_that_another_transaction_is_adding_waits_for_its_end(client, conn, dsn):
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        committed = await client.bind(other).enqueue(sleep_task, In(), key="b")
        call = asyncio.create_task(
            client.enqueue_many(sleep_task, [In(), In(), In()], key=["a", "b", "c"])
        )
        await blocked(conn, 1)
        await other.commit()
        ids = await asyncio.wait_for(call, 10)
    assert ids[1] == committed
    assert len(set(ids)) == 3


@pytest.mark.postgres
@pytest.mark.parametrize("replaced", [False, True])
async def test_a_key_that_becomes_free_during_the_call_gives_its_active_task(
    client, conn, dsn, replaced
):
    old = await client.enqueue(sleep_task, In(), key="b")
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        await client.bind(other).enqueue(sleep_task, In(), key="a")
        inputs = [In(n=n) for n in range(3)]
        call = asyncio.create_task(client.enqueue_many(sleep_task, inputs, key=["a", "b", "b"]))
        await blocked(conn, 1)  # at key `a`: the statement has its snapshot
        await client.cancel(old)
        if replaced:
            await client.enqueue(sleep_task, In(), key="b")
        await other.rollback()
        ids = await asyncio.wait_for(call, 10)
    active = dict(await rows(conn, "SELECT key, id FROM fronta.tasks WHERE state = 'queued'"))
    assert ids == [active["a"], active["b"], active["b"]]


@pytest.mark.postgres
async def test_a_key_at_the_border_of_two_statements_gives_one_id(client, dsn):
    old = await client.enqueue(sleep_task, In(), key="b")
    keys = [*(f"a{n:03}" for n in range(999)), "b", "b"]

    async def end_the_owner(_):
        await client.cancel(old)

    async with await caller_with_hook(dsn, end_the_owner) as caller:
        ids = await client.bind(caller).enqueue_many(sleep_task, [In()] * len(keys), key=keys)
    assert ids[-2:] == [old, old]


@pytest.mark.postgres
@pytest.mark.parametrize("deleted", [False, True])
async def test_a_task_that_ends_after_the_insert_met_its_key(client, conn, dsn, deleted):
    old = await client.enqueue(sleep_task, In(), key="a")
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        await client.bind(other).enqueue(sleep_task, In(), key="b")
        call = asyncio.create_task(
            client.enqueue_many(sleep_task, [In(), In(), In()], key=["a", "b", None])
        )
        await blocked(conn, 1)  # at key `b`: the insert has passed key `a`
        await client.cancel(old)
        if deleted:
            await conn.execute("DELETE FROM fronta.tasks")
        await other.rollback()
        if deleted:  # the search for the task fails, and takes the insert with it
            with pytest.raises(psycopg.errors.NoDataFound):
                await asyncio.wait_for(call, 10)
            assert await stored(conn) == 0
        else:
            assert (await asyncio.wait_for(call, 10))[0] == old
            assert await stored(conn) == 3


@pytest.mark.postgres
async def test_calls_with_the_same_keys_in_opposite_order_do_not_deadlock(client, conn, dsn):
    keys = [f"{n:05}" for n in range(STATEMENTS)]
    async with await psycopg.AsyncConnection.connect(dsn) as other:
        # Both calls meet this key in their middle, so each holds the keys that it added before.
        await client.bind(other).enqueue(sleep_task, In(), key=keys[STATEMENTS // 2])
        calls = [
            asyncio.create_task(client.enqueue_many(sleep_task, [In()] * len(keys), key=order))
            for order in (keys, keys[::-1])
        ]
        await blocked(conn, 2)
        await other.rollback()
        ids, reverse = await asyncio.wait_for(asyncio.gather(*calls), 30)
    assert ids == reverse[::-1]
    assert await stored(conn) == len(keys)


async def test_a_wrong_input_adds_nothing_and_the_error_names_it(client, conn):
    good = [In(n=n) for n in range(3)]
    for wrong, options, error, message in [
        ({"n": "x"}, {}, InvalidInput, r"inputs\[3\]: 1 validation error"),
        (In(key="a\x00"), {}, InvalidInput, r"inputs\[3\]: .*NUL"),
        (In(key="x" * 2**20), {}, PayloadTooLarge, r"inputs\[3\]: payload is"),
        (In(), {"key": ["a", "b", "c", ""]}, InvalidInput, r"inputs\[3\]: key must be"),
        (In(), {"limit_key": ["a", "b", "c", "\udcff"]}, InvalidInput, r"inputs\[3\]: limit_key"),
        (In(), {"key": ["a", "b", "c"]}, InvalidInput, "key has 3 values for 4 inputs"),
        (In(), {"retries": -1}, InvalidInput, "^retries"),
    ]:
        with pytest.raises(error, match=message):
            await client.enqueue_many(sleep_task, [*good, wrong], **options)
        async with client.transaction() as tx:
            with pytest.raises(error, match=message):
                await tx.enqueue_many(sleep_task, [*good, wrong], **options)
    assert await stored(conn) == 0


@pytest.mark.parametrize(("char", "refused"), [("x", 3), ("例", 1)])  # 1 byte and 3 bytes
async def test_one_call_has_a_limit_for_all_its_inputs(client, conn, monkeypatch, char, refused):
    monkeypatch.setattr("fronta.client._MAX_CALL_BYTES", 2**20)
    large = [In(key=char * 2**18)] * refused
    message = rf"inputs\[{refused}\]: one call takes at most 1 MiB"
    with pytest.raises(PayloadTooLarge, match=message):
        await client.enqueue_many(sleep_task, [*large, *large])
    async with client.transaction() as tx:
        ids = [*await tx.enqueue_many(sleep_task, large), *await tx.enqueue_many(sleep_task, large)]
    assert await stored(conn) == len(set(ids)) == 2 * refused


@pytest.mark.postgres
async def test_the_limit_of_a_statement_counts_bytes(client, dsn):
    sizes = []

    async def measure(inputs):
        sizes.append(len(inputs.encode()))

    async with await caller_with_hook(dsn, measure) as caller:
        await client.bind(caller).enqueue_many(sleep_task, [In(key="例" * 2**16)] * 50)
    assert len(sizes) == 3
    assert max(sizes) <= 4 * 2**20


@pytest.mark.postgres
async def test_a_call_that_stops_in_its_middle_leaves_the_transaction_as_it_was(client, conn, dsn):
    keys = [f"{n:05}" for n in range(STATEMENTS)]
    async with (
        await psycopg.AsyncConnection.connect(dsn) as other,
        await psycopg.AsyncConnection.connect(dsn) as caller,
    ):
        await client.bind(other).enqueue(sleep_task, In(), key=keys[-1])
        before = await client.bind(caller).enqueue(sleep_task, In())
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                client.bind(caller).enqueue_many(sleep_task, [In()] * len(keys), key=keys), 2
            )
        await caller.commit()
        await other.rollback()
    assert await rows(conn, "SELECT id FROM fronta.tasks") == [(before,)]


@pytest.mark.postgres
@pytest.mark.parametrize("count", [3, STATEMENTS])
@pytest.mark.parametrize(
    "options",
    [
        {"row_factory": factory, "autocommit": autocommit}
        for factory in (dict_row, namedtuple_row, scalar_row)
        for autocommit in (True, False)
    ],
)
async def test_bind_takes_any_connection_and_never_commits(client, conn, dsn, options, count):
    inputs, keys = [In()] * count, [str(n) for n in range(count)]
    async with await psycopg.AsyncConnection.connect(dsn, **options) as caller:
        with contextlib.suppress(ZeroDivisionError):
            async with caller.transaction():
                await client.bind(caller).enqueue_many(sleep_task, inputs, key=keys)
                raise ZeroDivisionError
        assert await stored(conn) == 0
        ids = await client.bind(caller).enqueue_many(sleep_task, inputs, key=keys)
        assert await stored(conn) == (count if options["autocommit"] else 0)
        assert await client.bind(caller).enqueue_many(sleep_task, inputs, key=keys) == ids
    assert await stored(conn) == count


@pytest.mark.postgres
async def test_one_call_wakes_the_workers_once_after_the_commit(client, dsn, monkeypatch):
    # Otherwise a commit that takes longer than this gets a second hint, also on a slow disk.
    monkeypatch.setattr(transactions, "_WAKE_ANYWAY_S", math.inf)
    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as listener,
        await psycopg.AsyncConnection.connect(dsn) as caller,
    ):
        await listener.execute("LISTEN fronta_wake")
        await client.enqueue_many(sleep_task, [In()] * STATEMENTS)
        assert [n.payload async for n in listener.notifies(timeout=1)] == ["task:sleep"]
        await client.bind(caller).enqueue_many(sleep_task, [In()] * STATEMENTS)
        await caller.commit()
        assert [n.payload async for n in listener.notifies(timeout=1)] == ["task:sleep"]


async def test_texts_and_the_largest_inputs_arrive_unchanged(client):
    texts = [
        '"',
        "\\",
        "\\\\\"'",
        "{a,NULL}",
        "NULL",
        "null",
        "%s %(n)s",
        "a\n\t\r\x01\x7f",
        "é 😀 \u2028",
    ]
    ids = await client.enqueue_many(
        sleep_task, [In(key=t) for t in texts], key=texts, limit_key=texts, metadata=texts
    )
    for id, text in zip(ids, texts, strict=True):
        row = await client.get_task(id)
        assert (row.input["key"], row.key, row.limit_key) == (text, text, text)
        assert row.metadata == texts
    room = client.settings.payload_cap - len(sleep_task.encode_input(In(key=""), 2**20))
    large = [In(n=n, key=chr(97 + n) * room) for n in range(6)]
    ids = await client.enqueue_many(sleep_task, large)
    for id, input in zip(ids, large, strict=True):
        assert (await client.get_task(id)).input == input.model_dump()


async def test_a_batch_of_a_feed_adds_many_tasks_and_the_feed_sees_each_new_one(client):
    async with client.subscribe("queued", states=["queued"]) as feed:
        await client.enqueue(sleep_task, In(), key="1")
        async for batch in feed:
            ids = await batch.enqueue_many(sleep_task, [In()] * 3, key=["1", "2", "3"])
            assert len(await client.list_tasks()) == 1
            await batch.ack()
            break
        assert ids[0] == batch.events[0].id
        async for batch in feed:
            assert sorted(event.id for event in batch.events) == ids[1:]
            break


async def test_other_coroutines_run_while_many_inputs_are_checked(client):
    ticks = 0

    async def tick():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    ticker = asyncio.create_task(tick())
    with pytest.raises(InvalidInput):  # before the first statement, so only the check has waited
        await client.enqueue_many(sleep_task, [*([In()] * 5000), {"n": "x"}])
    ticker.cancel()
    assert ticks > 3


async def test_workers_run_each_of_many_tasks_once(client, conn, run_worker):
    async with run_worker(Worker(client, [sleep_task])):
        ids = await client.enqueue_many(sleep_task, [In(n=n) for n in range(300)])

        async def done():
            left = "SELECT count(*) FROM fronta.tasks WHERE state <> 'succeeded'"
            return await rows(conn, left) == [(0,)]

        await wait_until(done, timeout=30)
    runs = await rows(conn, "SELECT id, (input->>'n')::int, attempt FROM fronta.tasks")
    assert sorted(runs) == [(id, n, 1) for n, id in enumerate(ids)]
