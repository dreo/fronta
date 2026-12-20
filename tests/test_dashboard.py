"""The dashboard in a real browser: sign in, what blocks, limits, pauses, list, detail, cancel,
enqueue; untrusted text; request hygiene (nothing without a token, stale responses discarded, one
request per submit, polling scoped to the selection); keyboard operability and a 375px viewport.

Needs Playwright with a Chromium build (`uv run playwright install chromium`); skipped otherwise.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx
import pytest
import pytest_asyncio
import uvicorn

from fronta import Client, Reason, Settings, Worker, task
from fronta.model import Completion
from fronta.server import create_app
from tests.conftest import FAST, free_port, wait_until
from tests.workers import In, progress_task, sleep_task

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

playwright = pytest.importorskip("playwright.async_api")

TOKEN = "dash-token"  # noqa: S105  # test fixture value
TASKS = "[data-testid=tasks] tbody tr"
TYPES = "[data-testid=task-types] tbody tr"
DETAIL = "[data-testid=task-detail]"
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
    assert await page.inner_text("[data-testid=verdict] h2") == "Healthy"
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
    await _text(page, "[data-testid=verdict] h2", "1 problem blocks tasks")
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
    assert await page.input_value("#limit-name") == "website"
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


async def test_the_first_view_says_that_no_worker_takes_the_tasks(dash, client, conn):
    def published(name: str, limit: str | None = None) -> Any:
        async def handler(ctx, inp):
            del ctx, inp

        return task(name, input=In, limit=limit)(handler)

    types = [published("lonely"), published("shared", "site"), published("busy", "site")]
    await client.store.publish_types(conn, [t.spec for t in types])
    await client.set_limit("site", running=2)
    for name in ("lonely", "shared", "busy"):
        await dash.enqueue(name, {})
    assert len((await client.store.claim(conn, ["busy"], "w", 600, 1)).tasks) == 1
    await conn.execute("UPDATE fronta.tasks SET run_at = now() - interval '5 minutes'")
    page = await dash.page()
    await _sign_in(page, dash.base)
    findings = page.locator("[data-testid=findings]")
    await _text(page, "[data-testid=findings]", "No worker takes lonely.")
    assert "1 task is due, the oldest for 5 min" in await findings.inner_text()
    assert "shared" not in await findings.inner_text()  # `busy` can use its limit at this moment

    async def lost(route: Any) -> None:  # the worker of this test would end a really lost task
        answer = await (await route.fetch()).json()
        answer["types"][0]["lease_ended_s"] = 300.0
        await route.fulfill(json=answer)

    await page.route("**/api/v1/stats", lost)
    await _text(
        page, "[data-testid=findings]", "No worker runs. The worker of busy is gone for 5 min"
    )


async def test_a_task_of_a_run_says_what_its_workflow_does(dash, client, conn):
    class Gate:
        async def on_events(self, run, events) -> None: ...

        async def decide_start(self, run, task) -> None: ...

    await client.store.publish_types(conn, [sleep_task.spec])
    async with client.run(Gate(), "a") as run:
        ids = await run.enqueue_many(sleep_task, [In(), In()])
    page = await dash.page()
    await _sign_in(page, dash.base)
    await page.goto(f"{dash.base}/#/tasks?task={ids[0]}")
    await _text(page, DETAIL, "its workflow must permit the start")
    store = client.store
    claim = await store.claim(conn, ["sleep"], "w", 600, 1, workflows=["Gate"])
    assert [row.id for row in claim.tasks] == ids[:1]
    await page.reload()
    await _text(page, DETAIL, "Its workflow decides now if it may start.")
    (row,) = claim.tasks
    await store.complete(conn, [Completion(row.id, row.token, "stop", Reason.STOPPED)])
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
        " attempt = 1, error = jsonb_build_object('type', %(x)s::text, 'message', %(x)s::text,"
        " 'traceback', %(x)s::text, %(x)s::text, 1) WHERE id = %(id)s",
        {"x": attack, "id": failed},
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
    await _text(page, "[data-testid=verdict] h2", "No answer since ", timeout=20000)
    await page.unroute("**/api/v1/**")
    await _text(page, "[data-testid=verdict] h2", "Healthy", timeout=20000)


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
