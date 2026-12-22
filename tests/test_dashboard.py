"""The dashboard in a real browser: sign in, what blocks, limits, pauses, list, detail, cancel,
enqueue; untrusted text; request hygiene (nothing without a token, stale responses discarded, one
request per submit, polling scoped to the selection); keyboard operability and a 375px viewport.

Needs Playwright with a Chromium build (`uv run playwright install chromium`); skipped otherwise.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
import pytest
import pytest_asyncio
import uvicorn

from fronta import Client, Reason, Settings, Worker, task
from fronta.model import Completion
from fronta.server import create_app
from tests.conftest import CLAIM_TOKEN, FAST, free_port, wait_until
from tests.workers import In, progress_task, sleep_task

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

playwright = pytest.importorskip("playwright.async_api")

TOKEN = "dash-token"  # noqa: S105  # test fixture value
TASKS = "[data-testid=tasks] tbody tr"
TYPES = "[data-testid=task-types] tbody tr"
DETAIL = "[data-testid=task-detail]"
VERDICT = "[data-testid=verdict] h2"
FINDINGS = "[data-testid=findings] li"
ENQUEUE = "button:text-is('Enqueue')"


@dataclass
class Dash:
    api: httpx.AsyncClient
    base: str
    browser: Any

    async def page(self, width: int = 1280, height: int = 900) -> Any:
        return await self.browser.new_page(viewport={"width": width, "height": height})

    async def enqueue(self, task_type: str, payload: dict[str, Any], **extra: Any) -> int:
        body = {"type": task_type, "input": payload, **extra}
        response = await self.api.post("/api/v1/tasks", json=body)
        assert response.status_code == 201, response.text
        return int(response.json()["id"])

    async def state(self, task_id: int) -> str:
        return str((await self.api.get(f"/api/v1/tasks/{task_id}")).json()["state"])


@pytest_asyncio.fixture
async def dash(dsn, run_worker) -> AsyncIterator[Dash]:
    port = free_port()
    settings = Settings(dsn=dsn, **{**FAST, "server_token": TOKEN, "server_port": port})
    app = create_app(Client(settings=settings))
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    serving = asyncio.create_task(server.serve())
    base = f"http://127.0.0.1:{port}"
    headers = {"Authorization": f"Bearer {TOKEN}"}
    try:
        async with httpx.AsyncClient(base_url=base, headers=headers) as api:
            await wait_until(lambda: _up(api), timeout=10)
            # The start of a browser can hold up this process for longer than the lease of `FAST`.
            calm = Client(settings=Settings(dsn=dsn, **{**FAST, "lease_s": 20.0}))
            async with run_worker(Worker(calm, [sleep_task, progress_task])):
                await wait_until(lambda: _types(api, 2), timeout=10)
                async with playwright.async_playwright() as p:
                    try:
                        browser = await p.chromium.launch(headless=True)
                    except Exception as exc:  # any launch failure: no browser here
                        pytest.skip(f"no Chromium for Playwright: {exc}")
                    try:
                        yield Dash(api, base, browser)
                    finally:
                        await browser.close()
    finally:
        server.should_exit = True
        await asyncio.wait_for(serving, 20)


async def test_dashboard_workflow_in_a_browser(dash):
    done = await dash.enqueue("progress", {"n": 9})
    running = await dash.enqueue("sleep", {"sleep_s": 60})
    await wait_until(lambda: _state(dash, done, "succeeded"), timeout=15)
    await wait_until(lambda: _state(dash, running, "running"), timeout=15)
    page = await dash.page()
    await _sign_in(page, dash.base)
    await page.wait_for_function(f"document.querySelectorAll('{TYPES}').length === 2")
    assert await page.inner_text(VERDICT) == "Healthy"
    await _inspect(page, done)
    await _cancel(page, running)
    await page.go_back()  # the address holds the view, so Back works
    await _detail_of(page, done)
    await _enqueue_from_the_form(page)
    listing = (await dash.api.get("/api/v1/tasks", params={"state": "cancelled"})).json()
    assert [t["id"] for t in listing["items"]] == [running]
    newest = (await dash.api.get("/api/v1/tasks", params={"type": "sleep"})).json()
    form_task = newest["items"][0]["id"]
    assert newest["items"][0]["max_attempts"] == 3
    assert form_task > running  # the task enqueued from the form
    await wait_until(lambda: _state(dash, form_task, "succeeded"), timeout=15)


async def test_the_first_view_says_what_blocks_and_an_operator_ends_it(dash, client, conn):
    @task("call", input=In, limit="website", tags=["external"])
    async def call(ctx, inp):
        del ctx, inp

    await client.store.publish_types(conn, [call.spec])
    waiting = await dash.enqueue("call", {})
    await client.pause(tag="external")
    page = await dash.page()
    await _sign_in(page, dash.base)
    findings = page.locator("[data-testid=findings] li:visible")
    await _text(page, VERDICT, "1 problem blocks tasks")
    texts = await findings.all_inner_texts()
    assert "Limit website is not set. Until somebody sets it, the tasks of call wait" in texts[0]
    assert "The tag external is paused. It holds call: 1 task is due." in texts[1]
    await page.goto(f"{dash.base}/#/tasks?task={waiting}")
    await _text(page, "[data-testid=task-why]", "It waits: its task type or one of its tags")
    await page.click("nav >> text=Overview")
    await findings.get_by_role("button", name="Resume").click()
    await _text(page, "[role=status]", "No task type is paused now.")
    await page.goto(f"{dash.base}/#/tasks?task={waiting}")
    await _text(page, "[data-testid=task-why]", "nobody has set its limit (limit website)")

    await page.click("nav >> text=Overview")
    await page.click("text=Set the limit")
    await page.wait_for_function("document.querySelector('#limit-name').value === 'website'")
    await page.fill("#limit-rate", "60")
    await page.fill("#limit-per", "60")
    await page.fill("#limit-running", "2")
    await page.keyboard.press("Enter")
    await _text(page, "[role=status]", "Limit website: 60 starts in 1 min, 1 at the same moment")
    await _text(page, "[data-testid=limits] tbody tr", "0 of 2 running")
    [limit] = await client.limits()
    assert (limit.rate, limit.per.total_seconds(), limit.burst, limit.running) == (60, 60, 1, 2)

    await page.select_option("#pause-what", label="tag external")
    await page.click("[data-testid=pauses] form button")
    await _text(page, "[data-testid=pauses] li", "tag external")
    assert [p.tag for p in (await client.stats()).pauses] == ["external"]
    await page.get_by_role("button", name="Resume external").click()
    await _text(page, "[data-testid=pauses]", "Nothing is paused.")
    # A value that the server refuses: the operator sees why, and the limit stays.
    await page.get_by_role("button", name="Change website").click()
    assert await page.input_value("#limit-running") == "2"
    await page.fill("#limit-rate", "")
    await page.fill("#limit-burst", "5")
    await page.click("text=Set the limit")
    await _text(page, "[role=alert]", "burst")
    assert (await client.limits())[0].rate == 60


def _type(name: str, limit: str | None = None) -> Any:
    async def handler(ctx, inp):
        del ctx, inp

    return task(name, input=In, limit=limit)(handler)


class Gate:
    async def on_events(self, run, events) -> None: ...

    async def decide_start(self, run, task) -> None: ...


async def test_the_first_view_names_each_type_that_does_not_start(dash, client, conn):
    """`busy` and `shared` have one limit with a free place, and `slow` starts, but late."""
    late = {name: _type(name) for name in ("lonely", "slow", "gated")}
    late |= {name: _type(name, "site") for name in ("shared", "busy")}
    await client.store.publish_types(conn, [t.spec for t in late.values()])
    await client.set_limit("site", running=2)
    for name in ("lonely", "slow", "slow", "shared", "busy"):
        await client.enqueue(late[name], In())
    await client.enqueue(_type("absent"), In())
    async with client.run(Gate(), "a") as run:
        await run.enqueue(late["gated"], In())
    for name in ("slow", "busy"):
        assert len((await client.store.claim(conn, [name], "w", 600, 1)).tasks) == 1
    await conn.execute("UPDATE fronta.tasks SET run_at = now() - interval '5 minutes'")
    page = await dash.page()
    await _sign_in(page, dash.base)
    none = "has started in the last minute. 1 task is due, the oldest for 5 min, and 0 run."
    for text in (
        "No worker has published absent. 1 task is due, the oldest for 5 min. Start a worker",
        f"No task of lonely {none} No limit and no pause holds them.",
        f"No task of shared {none} No limit and no pause holds them.",
        "Tasks of slow start late. 1 task is due, the oldest for 5 min, and 1 run. Start more",
        "No worker decides for the workflow Gate. 1 task is due, the oldest for 5 min, and none",
    ):
        await _text(page, FINDINGS, text)
    assert await page.locator(FINDINGS).count() == 5  # `busy` runs
    await _text(page, VERDICT, "4 problems block tasks")

    async def lost(route: Any) -> None:  # the worker of this test would end a really lost task
        answer = await (await route.fetch()).json()
        busy = next(t for t in answer["types"] if t["type"] == "busy")
        busy["lease_ended_s"] = 300.0
        await route.fulfill(json=answer)

    await page.route("**/api/v1/stats", lost)
    gone = "No worker runs. The worker of busy is gone for 5 min"
    await _text(page, FINDINGS, gone)


@pytest.mark.postgres
async def test_the_headline_follows_the_worst_state(dash, client, conn):
    """Each step adds a state that is worse than those before."""
    page = await dash.page()
    await _sign_in(page, dash.base)
    await _text(page, VERDICT, "Healthy")
    await conn.execute("INSERT INTO fronta.subscriptions VALUES ('mail', '{queued}')")
    done = await client.enqueue(sleep_task, In())
    await wait_until(lambda: _state(dash, done, "succeeded"))
    await conn.execute("UPDATE fronta.events SET created_at = now() - interval '2 hours'")
    await _text(page, VERDICT, "Nothing blocks, but events wait")
    text = "Events of the subscription mail wait. 1 event, the oldest for 2 h. Its consumer is slow"
    await _text(page, FINDINGS, text)

    await conn.execute("UPDATE fronta.tasks SET state = 'failed', reason = 'error'")
    await _text(page, VERDICT, "Nothing blocks, but tasks fail")
    await _text(page, "[data-testid=failures] tbody tr", str(done))

    waiting = await client.enqueue(_type("absent"), In())
    await _text(page, VERDICT, "1 problem blocks tasks")
    await conn.execute("DELETE FROM fronta.task_types")  # as on the first day
    await _text(page, FINDINGS, "No worker has published absent.")
    await _text(page, VERDICT, "1 problem blocks tasks")
    await client.cancel(waiting)
    await _text(page, VERDICT, "No worker has published a task type so far")


async def test_a_missing_workflow_class_is_named_with_its_events(dash, client, conn):
    async with client.run(Gate(), "a") as run:
        child = await run.enqueue(sleep_task, In())
    (row,) = (
        await client.store.claim(conn, ["sleep"], "w", 60, 1, workflows=["Gate"], token=CLAIM_TOKEN)
    ).tasks
    await client.store.complete(conn, [Completion(row.id, CLAIM_TOKEN, "stop", Reason.STOPPED)])
    await conn.execute(
        "UPDATE fronta.tasks SET finished_at = now() - interval '5 minutes' WHERE id = %s", (child,)
    )
    page = await dash.page()
    await _sign_in(page, dash.base)
    text = "Events of the workflow Gate wait. 1 event, the oldest for 5 min. Its code is slow"
    await _text(page, FINDINGS, text)


@pytest.mark.postgres
async def test_the_way_from_a_failing_workflow_to_its_run_and_tasks(dash, client, conn):
    """Also for names, a state and an error that are code for a browser or turn the text."""
    attack = "<img src=x onerror=window.hacked=1>\u202egnp.exe"
    shown = attack.replace("\u202e", "\\u202e")
    async with client.run(Gate(), attack) as run:
        run.state[attack] = attack
        await run.enqueue(sleep_task, In())
    (row,) = (
        await client.store.claim(conn, ["sleep"], "w", 60, 1, workflows=["Gate"], token=CLAIM_TOKEN)
    ).tasks
    await client.store.complete(conn, [Completion(row.id, CLAIM_TOKEN, "stop", Reason.STOPPED)])
    await conn.execute("UPDATE fronta.tasks SET finished_at = now() - interval '5 minutes'")
    (stored,) = await client.list_runs()
    error = {"type": "KeyError", "message": attack, "traceback": attack}
    await client.store.fail_run(conn, stored, [], json.dumps(error))
    async with client.run(Gate(), "healthy") as run:
        await run.enqueue(sleep_task, In())

    page = await dash.page(width=375, height=800)
    await _sign_in(page, dash.base)
    await _text(page, VERDICT, "1 problem blocks tasks")
    await _text(
        page, FINDINGS, "The code of the workflow Gate fails. 1 run stands still, the oldest"
    )
    await _text(page, FINDINGS, f"event waits for 5 min. The last error: KeyError: {shown}")
    await page.click("text=Show this run")
    await _text(page, "#run-title", f"Run {shown}")
    await _text(page, "[data-testid=run-why]", "Its code failed once. The next try is ")
    await _text(page, "[data-testid=run-error]", f"KeyError: {shown}")
    assert json.dumps({attack: attack}, indent=2, ensure_ascii=False).replace(
        "\u202e", "\\u202e"
    ) == await page.inner_text("[data-testid=run-state]")
    assert await _page_width(page) <= 375
    await page.click("text=1 cancelled")
    await page.wait_for_selector(TASKS)
    assert await page.locator(TASKS).count() == 1  # not the one of the other run
    await _open(page, row.id)
    await _text(page, "[data-testid=task-run]", "Only the workflow can start it again")
    await page.click("[data-testid=task-run] a")
    await _text(page, "#run-title", f"Run {shown}")

    await page.click("nav >> text=Runs")
    runs = "[data-testid=runs] tbody tr"
    await page.wait_for_function(f"document.querySelectorAll('{runs}').length === 2")
    await page.fill("#filter-run", "healthy")
    await page.keyboard.press("Enter")
    await page.wait_for_function(f"document.querySelectorAll('{runs}').length === 1")
    await page.click(f"{runs} a")
    await _text(page, "[data-testid=run-why]", "It waits for 1 task.")
    assert await page.evaluate("window.hacked") is None


@pytest.mark.postgres
async def test_an_operator_cancels_a_run_after_a_question(dash, client):
    async with client.run(Gate(), "a\u202eb") as run:
        await run.enqueue_many(progress_task, [In(), In()])  # no worker has the class `Gate`
    (row,) = await client.list_runs()
    pages = [await dash.page(), await dash.page()]
    why, button = "[data-testid=run-why]", "button:text-is('Cancel run')"
    for page in pages:
        await _sign_in(page, dash.base, f"#/runs?run={row.id}")
        await page.wait_for_selector(button)

    questions = []

    async def refuse(dialog):
        questions.append(dialog.message)
        await dialog.dismiss()

    async def agree(dialog):
        await dialog.accept()

    pages[0].once("dialog", refuse)
    await pages[0].click(button)
    assert questions[0].startswith("Cancel the run a\\u202eb? All its open tasks stop")
    assert (await client.list_runs())[0].cancelled_at is None
    for page in pages:  # two people click at the same time
        page.on("dialog", agree)
    await asyncio.gather(*(page.click(button) for page in pages))
    for page in pages:
        await _text(page, why, "It was cancelled")
        await _text(page, "[data-testid=run-tasks]", "2 cancelled")
        assert not await page.is_visible(button)
        assert not await page.is_visible("[role=alert]")


async def test_an_operator_starts_a_task_again(dash, client):
    tomorrow = datetime.now(UTC) + timedelta(days=1)
    task_id = await client.enqueue(sleep_task, In(), run_at=tomorrow)
    async with client.run(Gate(), "a") as run:
        of_a_run = await run.enqueue(sleep_task, In())
    for id in (task_id, of_a_run):
        await client.cancel(id)
    pages = [await dash.page(), await dash.page()]
    state, button = "[data-testid=task-state]", "button:text-is('Start again')"
    for page in pages:
        await _sign_in(page, dash.base, f"#/tasks?task={task_id}")
        await page.wait_for_selector(button)
    await pages[0].click(button)
    await _text(pages[0], state, "succeeded")  # it follows the task
    await pages[0].locator(button).wait_for(state="hidden", timeout=10000)  # one frame later
    await pages[1].click(button)  # the page is old: the server decides
    await _text(pages[1], "[role=alert]", "only failed or cancelled tasks can be requeued")
    assert (await client.get_task(task_id)).attempt == 1
    await pages[0].goto(f"{dash.base}/#/tasks?task={of_a_run}")
    await _text(pages[0], "[data-testid=task-run]", "Only the workflow can start it again")
    await pages[0].locator(button).wait_for(state="hidden", timeout=10000)  # one frame later


async def test_a_refresh_of_the_list_shows_why_its_tasks_wait_now(dash, client, conn):
    await client.store.publish_types(conn, [_type("lonely").spec])
    await client.enqueue(_type("lonely"), In())
    page = await dash.page()
    await _sign_in(page, dash.base, "#/tasks")
    await page.wait_for_selector(TASKS)
    assert "paused" not in await page.inner_text(TASKS)
    await client.pause(task="lonely")
    await page.click("button:text-is('Refresh')")
    await _text(page, TASKS, "paused")
    await client.resume(task="lonely")
    await page.click("button:text-is('Refresh')")
    await page.locator(TASKS).filter(has_not_text="paused").wait_for(timeout=10000)


async def test_a_name_cannot_turn_the_order_of_a_sentence(dash, client):
    await client.enqueue(_type("a\u202egnp.exe"), In())
    page = await dash.page()
    await _sign_in(page, dash.base)
    await _text(page, FINDINGS, "No worker has published a\\u202egnp.exe.")


async def test_a_task_of_a_run_says_what_its_workflow_does(dash, client, conn):
    await client.store.publish_types(conn, [sleep_task.spec])
    async with client.run(Gate(), "a") as run:
        ids = await run.enqueue_many(sleep_task, [In(), In()])
    page = await dash.page()
    await _sign_in(page, dash.base)
    await page.goto(f"{dash.base}/#/tasks?task={ids[0]}")
    await _text(page, DETAIL, "its workflow must permit the start")
    store = client.store
    claim = await store.claim(conn, ["sleep"], "w", 600, 1, workflows=["Gate"], token=CLAIM_TOKEN)
    assert [row.id for row in claim.tasks] == ids[:1]
    await page.reload()
    await _text(page, DETAIL, "Its workflow decides now if it may start.")
    (row,) = claim.tasks
    await store.complete(conn, [Completion(row.id, CLAIM_TOKEN, "stop", Reason.STOPPED)])
    await page.reload()
    await _text(page, DETAIL, "Its workflow decided that it must not start.")


async def test_the_text_of_a_task_is_shown_and_never_interpreted(dash, client, conn):
    attack = "<img src=x onerror=window.hacked=1>"

    @task("hostile", input=In, tags=[attack], limit=attack)
    async def hostile(ctx, inp):
        del ctx, inp

    await client.store.publish_types(conn, [hostile.spec])
    queued = await dash.enqueue("hostile", {"key": attack}, key=attack, metadata={attack: attack})
    failed = await dash.enqueue("hostile", {})
    await conn.execute(
        "UPDATE fronta.tasks SET state = 'failed', reason = 'error', finished_at = now(),"
        " attempt = 1, error = %s WHERE id = %s",
        (json.dumps({"type": attack, "message": attack, "traceback": attack, attack: 1}), failed),
    )
    page = await dash.page()
    await _sign_in(page, dash.base)
    await _text(page, "[data-testid=findings]", f"Limit {attack} is not set.")
    await page.click("nav >> text=Limits and pauses")
    await _text(page, "[data-testid=limits]", attack)
    for task_id in (queued, failed):
        await page.goto(f"{dash.base}/#/tasks?task={task_id}")
        await _text(page, DETAIL, attack)
    assert await page.inner_text("[data-testid=task-error]") == f"{attack}: {attack}"
    assert await page.evaluate("window.hacked") is None


async def test_the_page_says_that_its_data_is_old(dash):
    page = await dash.page()
    await _sign_in(page, dash.base)
    await page.route("**/api/v1/**", lambda route: route.abort())
    await _text(page, VERDICT, "No answer since ", timeout=20000)
    await page.unroute("**/api/v1/**")
    await _text(page, VERDICT, "Healthy", timeout=20000)


async def test_no_request_without_a_token_and_no_stale_list_responses(dash):
    first = await dash.enqueue("progress", {"n": 1})
    second = await dash.enqueue("progress", {"n": 2})
    await wait_until(lambda: _state(dash, second, "succeeded"), timeout=15)
    page = await dash.page()
    requests: list[str] = []
    page.on("request", lambda request: requests.append(request.url))
    await page.goto(dash.base + "/#/tasks")
    await page.wait_for_selector("#token")
    await asyncio.sleep(0.5)
    assert not [url for url in requests if "/api/" in url]
    assert await page.locator("nav a:visible").count() == 0
    await page.fill("#token", "wrong")
    await page.keyboard.press("Enter")
    await _text(page, "[role=alert]", "does not accept this token")
    assert await page.locator("#token").is_visible()

    requests.clear()
    await _sign_in(page, dash.base, "#/tasks")
    await page.wait_for_function(f"document.querySelectorAll('{TASKS}').length === 2")
    await asyncio.sleep(0.5)  # a duplicated init would have fired its second round by now
    assert sum("/api/v1/tasks?" in url or url.endswith("/tasks") for url in requests) <= 2

    async def delay_failed_filter(route: Any) -> None:
        if "state=failed" in route.request.url:
            await asyncio.sleep(0.8)  # this response arrives after the one requested later
        await route.continue_()

    await page.route("**/api/v1/tasks**", delay_failed_filter)
    await page.select_option("#filter-state", "failed")
    await page.select_option("#filter-state", "")
    await asyncio.sleep(1.5)
    rows = await page.locator(TASKS).count()
    assert rows == 2, "the stale 'failed' response (no rows) must not overwrite the current list"
    assert await page.input_value("#filter-state") == ""
    assert first in [int(text) for text in await page.locator(f"{TASKS} a").all_inner_texts()]
    await page.select_option("#filter-state", "failed")
    await _text(page, "main", "No task matches these filters.")
    await page.select_option("#filter-state", "succeeded")
    await page.wait_for_function(f"document.querySelectorAll('{TASKS}').length === 2")


async def test_one_request_per_submit_and_polling_scoped_to_the_selection(dash):
    done = await dash.enqueue("progress", {"n": 3})
    running = await dash.enqueue("sleep", {"sleep_s": 60})
    await wait_until(lambda: _state(dash, done, "succeeded"), timeout=15)
    await wait_until(lambda: _state(dash, running, "running"), timeout=15)
    page = await dash.page()
    await _sign_in(page, dash.base)
    posts: list[str] = []
    page.on(
        "request",
        lambda request: (
            posts.append(request.url)
            if request.method == "POST" and request.url.endswith("/api/v1/tasks")
            else None
        ),
    )

    async def slow_enqueue(route: Any) -> None:
        if route.request.method == "POST":
            await asyncio.sleep(0.6)
        await route.continue_()

    await page.route("**/api/v1/tasks", slow_enqueue)
    await page.click("nav >> text=Enqueue")
    await page.select_option("[data-testid=enqueue-type]", "sleep")
    await page.fill("[data-testid=enqueue-input]", '{"n": 1}')
    await page.dblclick(ENQUEUE)
    await page.wait_for_function("document.body.innerText.includes('enqueued task')")
    await asyncio.sleep(0.8)
    assert len(posts) == 1
    await page.unroute("**/api/v1/tasks")

    # Cancel the running task, then select another task while the cancel is still followed.
    await page.click("nav >> text=Tasks")
    await page.wait_for_function(f"document.querySelectorAll('{TASKS}').length >= 3")
    await _open(page, running)
    await page.click(f"{DETAIL} button.danger")
    await _open(page, done)
    await wait_until(lambda: _state(dash, running, "cancelled"), timeout=15)
    await asyncio.sleep(1.5)  # any polling of the cancelled task would have reopened it by now
    assert await page.inner_text("#task-title") == f"Task {done}"
    # Recovery after an error: an invalid submit, then a valid one.
    await page.click("nav >> text=Enqueue")
    await page.fill("[data-testid=enqueue-input]", "{not json")
    await page.click(ENQUEUE)
    await _text(page, "[role=alert]", "not valid JSON")
    await page.fill("[data-testid=enqueue-input]", '{"n": 2}')
    await page.click(ENQUEUE)
    await page.wait_for_function("document.body.innerText.includes('enqueued task')")


async def test_keyboard_only_workflow_and_a_small_viewport(dash):
    done = await dash.enqueue("progress", {"n": 4}, key="k-" + "x" * 200)
    running = await dash.enqueue("sleep", {"sleep_s": 60})
    await wait_until(lambda: _state(dash, done, "succeeded"), timeout=15)
    await wait_until(lambda: _state(dash, running, "running"), timeout=15)
    page = await dash.page(width=375, height=667)
    await page.goto(dash.base + "/#/tasks")
    await page.wait_for_selector("#token")
    assert await _page_width(page) <= 375
    # Sign in with the keyboard alone.
    await page.focus("#token")
    await page.keyboard.type(TOKEN)
    await page.keyboard.press("Enter")
    await page.wait_for_function(f"document.querySelectorAll('{TASKS}').length >= 2")
    assert await _page_width(page) <= 375  # a long key and a table do not widen the page
    # Every control has an accessible name.
    for role, name in (("combobox", "Type"), ("combobox", "State"), ("textbox", "Key")):
        assert await page.get_by_role(role, name=name, exact=True).count() == 1, name
    # Open a task from its link, cancel it from the detail, all by keyboard.
    await page.get_by_role("link", name=f"open task {running}").focus()
    await page.keyboard.press("Enter")
    await _detail_of(page, running)
    await page.get_by_role("button", name="Cancel task").focus()
    await page.keyboard.press("Enter")
    await _text(page, "[data-testid=task-state]", "cancelled")
    await _text(page, "[data-testid=task-why]", "Somebody cancelled it.")
    # A small screen shows one thing at a time.
    assert await page.locator(TASKS).first.is_hidden()
    await page.get_by_role("link", name="Back to the list").focus()
    await page.keyboard.press("Enter")
    await page.wait_for_function(f"!document.querySelector('{DETAIL}')")
    assert await page.locator(TASKS).first.is_visible()
    # Enqueue from the form by keyboard: nav, type, input, submit.
    await page.locator("nav >> text=Enqueue").focus()
    await page.keyboard.press("Enter")
    labels = ("Priority", "Retries", "Key (against duplicates)", "Limit key")
    for label in (*labels, "Input (JSON object)"):
        assert await page.get_by_label(label, exact=True).count() == 1, label
    await page.get_by_role("combobox", name="Task type", exact=True).select_option("sleep")
    await page.get_by_label("Input (JSON object)", exact=True).fill('{"n": 42}')
    await page.locator(ENQUEUE).focus()
    await page.keyboard.press("Enter")
    await page.wait_for_function("document.body.innerText.includes('enqueued task')")
    for view in ("overview", "limits", "enqueue"):
        await page.goto(f"{dash.base}/#/{view}")
        await asyncio.sleep(0.3)
        assert await _page_width(page) <= 375, view


async def _page_width(page) -> int:
    return int(await page.evaluate("document.documentElement.scrollWidth"))


async def _sign_in(page, base, view="#/"):
    await page.goto(base + "/" + view)
    await page.fill("[data-testid=token-input]", TOKEN)
    await page.click("text=Sign in")
    await page.wait_for_selector("nav a")


async def _text(page, selector, text, timeout=10000):  # of Playwright, in ms
    await page.locator(selector).filter(has_text=text, visible=True).first.wait_for(timeout=timeout)


async def _open(page, task_id):
    await page.get_by_role("link", name=f"open task {task_id}", exact=True).click()
    return await _detail_of(page, task_id)


async def _detail_of(page, task_id):
    await _text(page, "#task-title", f"Task {task_id}")
    return page.locator(DETAIL)


async def _inspect(page, done):
    await page.click("nav >> text=Tasks")
    detail = await _open(page, done)
    assert await detail.locator("[data-testid=task-state]").inner_text() == "succeeded"
    assert '"done": true' in await detail.locator("[data-testid=task-result]").inner_text()
    assert '"step": 2' in await detail.locator("[data-testid=task-progress]").inner_text()


async def _cancel(page, running):
    await _open(page, running)
    await page.click(f"{DETAIL} button.danger")
    await _text(page, "[data-testid=task-state]", "cancelled")


async def _enqueue_from_the_form(page):
    await page.click("nav >> text=Enqueue")
    await page.select_option("[data-testid=enqueue-type]", "sleep")
    await page.wait_for_function(
        "document.querySelector('[data-testid=enqueue-input]').value.includes('\"n\"')"
    )
    await page.fill("[data-testid=enqueue-input]", '{"n": 42}')
    await page.fill("#enqueue-retries", "2")
    await page.click(ENQUEUE)
    await page.wait_for_function("document.body.innerText.includes('enqueued task')")
    await page.fill("[data-testid=enqueue-input]", "{not json")
    await page.click(ENQUEUE)
    await _text(page, "[role=alert]", "not valid JSON")


async def _up(api):
    try:
        return (await api.get("/")).status_code == 200
    except httpx.HTTPError:
        return False


async def _types(api, count):
    return len((await api.get("/api/v1/task-types")).json()) >= count


async def _state(dash: Dash, task_id: int, state: str) -> bool:
    return await dash.state(task_id) == state
