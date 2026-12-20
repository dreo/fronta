"""What an operator sees of a workflow run: Python, REST, MCP and the CLI."""

from __future__ import annotations

import pytest
import pytest_asyncio

from fronta import RunNotFound, State
from fronta.model import Completion, Reason
from tests.test_operators import run_cli
from tests.test_server import api, mcp_session, server  # noqa: F401  # fixtures
from tests.workers import In, progress_task, sleep_task

pytestmark = pytest.mark.postgres  # SQLite has no workflow runs yet
HOSTILE = "a/b?c=<b>&\x1b[31m\u202e%00"


class Orders:
    async def on_events(self, run, events) -> None: ...


@pytest_asyncio.fixture
async def order(client, conn) -> int:
    """The number of the run `order-999`: one task of each kind, and an error in `on_events`."""
    store = client.store
    await store.publish_types(conn, [sleep_task.spec, progress_task.spec])
    async with client.run(Orders(), "order-999") as run:
        run.state["customer"] = "ACME"
        await run.enqueue_many(sleep_task, [In(n=n) for n in range(3)])
        await run.enqueue(progress_task, In(), key="p")
    async with client.run(Orders(), HOSTILE) as run:
        run.state[HOSTILE] = HOSTILE
    await client.enqueue(sleep_task, In())
    first, second = (await store.claim(conn, ["sleep"], "w", 600, 2)).tasks
    await store.complete(conn, [Completion(first.id, first.token, "succeed", data="1")])
    await store.complete(conn, [Completion(second.id, second.token, "fail", Reason.ERROR)])
    (row,) = await client.list_runs(id="order-999")
    error = '{"type": "KeyError", "message": "total", "traceback": "line 7"}'
    assert await store.fail_run(conn, row, [], error) == 0.5
    return row.id


async def test_the_tasks_of_a_run_are_a_filter(client, order):
    async def numbers(**filters) -> list[tuple[str, str]]:
        return [(t.type, t.state.value) for t in await client.list_tasks(run_id=order, **filters)]

    everything = [
        ("progress", "queued"),
        ("sleep", "queued"),
        ("sleep", "failed"),
        ("sleep", "succeeded"),
    ]
    assert await numbers() == everything  # newest first, and not the task without a run
    assert await numbers(state=State.FAILED) == [("sleep", "failed")]
    assert await numbers(type="sleep", state="queued") == [("sleep", "queued")]
    assert await numbers(key="p") == [("progress", "queued")]
    page = await client.list_tasks(run_id=order, limit=3)
    assert await numbers(before=page[-1].id) == everything[3:]


async def test_rest_mcp_and_the_cli_show_a_run(client, dsn, order, api, server):  # noqa: F811
    async with mcp_session(server) as session:

        async def tool(name: str, **arguments):
            return (await session.call_tool(name, arguments)).structured_content

        async def rest(path: str, **params):
            return (await api.get(path, params=params)).json()

        for listed in (
            await rest("/runs", workflow="Orders", key="order-999"),
            await tool("list_runs", workflow="Orders", key="order-999"),
        ):
            (item,) = listed["items"]
            assert (item["id"], item["key"], item["failures"]) == (order, "order-999", 1)
            assert item["error"] == {"type": "KeyError", "message": "total"}
            assert "state" not in item  # it can be large
        for run in (await rest(f"/runs/{order}"), await tool("get_run", id=order)):
            assert run["state"] == {"customer": "ACME"}
            assert run["tasks"] == {"queued": 2, "succeeded": 1, "failed": 1}
            assert (run["events"], run["error"]["traceback"]) == (2, "line 7")
        for tasks in (
            await rest("/tasks", run_id=order, state="failed"),
            await tool("list_tasks", run_id=order, state="failed"),
        ):
            assert [t["state"] for t in tasks["items"]] == ["failed"]
        assert (await session.call_tool("get_run", {"id": 999999})).is_error
        (hostile,) = (await rest("/runs", key=HOSTILE))["items"]
        assert (await rest(f"/runs/{hostile['id']}"))["state"] == {HOSTILE: HOSTILE}
        pages = [await rest("/runs", limit=1), await rest("/runs", limit=1, before=hostile["id"])]
        assert [p["items"][0]["id"] for p in pages] == [hostile["id"], order]
    for absent in (999999, 10**30):
        assert (await api.get(f"/runs/{absent}")).status_code == 404
        assert (await api.get("/tasks", params={"run_id": absent})).json()["items"] == []
    for wrong in ({"id": "order-999"}, {"key": "a\x00"}, {"before": "x"}):
        assert (await api.get("/runs", params=wrong)).status_code == 422, wrong
    assert (await client.stats()).workflows[0].last_error["run_id"] == order

    _, text = await run_cli(dsn, "run", "list", "--key", "order-999")
    assert "failed once: KeyError: total" in text
    _, text = await run_cli(dsn, "run", "get", str(order))
    for part in ('"customer": "ACME"', "error.traceback: line 7", '"failed": 1', "events: 2"):
        assert part in text
    _, text = await run_cli(dsn, "task", "list", "--run", str(order), "--state", "failed")
    assert text.count("sleep") == 1
    _, text = await run_cli(dsn, "run", "list")
    assert "\x1b" not in text
    code, text = await run_cli(dsn, "run", "get", "999999")
    assert (code, text) == (1, "Error: no run 999999\n")


async def test_looking_at_a_run_neither_waits_for_it_nor_creates_one(client, order):
    async with client.run(Orders(), "order-999") as run:
        run.state["customer"] = "new"
        assert (await client._get_run(order)).run.state == {"customer": "ACME"}
    assert await client.list_runs(id="absent") == []
    assert len(await client.list_runs()) == 2
    with pytest.raises(RunNotFound):
        await client._get_run(order + 100)


@pytest.mark.parametrize(
    "call",
    [
        "SELECT * FROM fronta.cancel_run('Orders', (SELECT min(id) FROM fronta.runs))",
        "SELECT * FROM fronta.purge_runs(60, 60, 10)",
    ],
)
async def test_the_open_tasks_of_a_run_are_found_among_many_others(conn, order, call):
    """The last ANALYZE saw few open tasks, so the index of all open tasks looks cheap. The run also
    has many finished ones."""
    add = (
        "INSERT INTO fronta.tasks (type, state, input, max_attempts, finished_at, run_id, workflow)"
        " SELECT 'sleep', %s, '{}', 1, now(), %s, 'Orders' FROM generate_series(1, %s)"
    )
    await conn.execute(add, ("succeeded", order, 50000))
    await conn.execute("ANALYZE fronta.tasks")
    await conn.execute(add, ("queued", order + 100, 15000))
    await conn.execute("DELETE FROM fronta.run_events")
    await conn.execute("UPDATE fronta.runs SET created_at = now() - interval '1 day'")
    await conn.execute("UPDATE fronta.runs SET updated_at = created_at")
    for _ in range(3):  # the first calls of a connection also read the catalog
        async with conn.transaction(force_rollback=True):
            cur = await conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + call)
            plan = (await cur.fetchone())[0][0]["Plan"]
    assert plan["Shared Hit Blocks"] + plan["Shared Read Blocks"] < 150
