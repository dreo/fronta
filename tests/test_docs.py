"""The examples in README.md and REFERENCE.md run as they are written, and the links work."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import os
import re
import subprocess
import sys
from functools import partial
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from fronta import Worker
from tests.conftest import REPO, fronta_cli, needs_gvisor, wait_until

README, REFERENCE = ((REPO / name).read_text() for name in ("README.md", "REFERENCE.md"))

# What a reader knows, or what the text says in words.
IMPORTS = """
import asyncio, contextlib, json, multiprocessing, tempfile
from collections.abc import AsyncIterator
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime, timedelta
import fronta, psycopg
from pydantic import BaseModel
from words import Text, word_count
"""
AROUND_THE_README = """
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from tasks import Document, summarize

class Question(BaseModel):
    text: str

class Message(BaseModel):
    chat_id: str
    text: str

async def ask_model(text):
    for word in "one", " two":
        yield word

AGENT_SANDBOX = fronta.Sandbox()
"""
MY_APP = """
async def load_text(id: int) -> str:
    return "a long story"

async def ask_the_model(text: str) -> str:
    return "a story"

async def save_summary(id: int, summary: str) -> None: ...
"""
EARLIER = """
class Mail(BaseModel):
    to: str

class Page(BaseModel):
    url: str

class Turn(BaseModel):
    chat: str

@fronta.task("send_mail", input=Mail)
async def send_mail(ctx, mail): ...

@fronta.task("fetch", input=Page, limit="website")
async def fetch(ctx, page):
    if ctx.attempt == 1:
        raise OSError("no answer")

@fronta.task("uppercase", input=Text)
async def uppercase(ctx, job):
    return {"stdout": job.text.upper()}

BUDGET, MOST = 10, 1
"""


class Base(DeclarativeBase):
    pass


class Document(Base):
    __tablename__ = "documents"
    body: Mapped[str] = mapped_column(primary_key=True)


class OtherBase(DeclarativeBase):
    pass


class UploadedDocument(OtherBase):
    __tablename__ = "documents"
    id: Mapped[int] = mapped_column(primary_key=True)
    text: Mapped[str]


def blocks(text: str) -> list[str]:
    return re.findall(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)


def named(text: str) -> dict[str, str]:
    """The examples that are a file: their first line is its name."""
    return {name[1]: code for code in blocks(text) if (name := re.match(r"# (\w+\.py)", code))}


def write_files(folder) -> None:
    for name, code in (named(README) | named(REFERENCE) | {"my_app.py": MY_APP}).items():
        (folder / name).write_text(code)


def _for_the_store(client, codes: list[str]) -> list[str]:
    """On SQLite with `?` for `%s`, as the text says, and without the errors of psycopg."""
    if not client.settings.dsn.startswith("sqlite:"):
        return codes
    codes = [code for code in codes if "psycopg.errors" not in code]
    return [re.sub(r"\(%s(, %s)*\)", lambda m: m[0].replace("%s", "?"), code) for code in codes]


def _engine(dsn: str) -> AsyncEngine:
    if dsn.startswith("sqlite:"):
        return create_async_engine(dsn.replace("sqlite:", "sqlite+aiosqlite:"))
    connect = partial(psycopg.AsyncConnection.connect, dsn)
    return create_async_engine("postgresql+psycopg://", async_creator=connect)


async def execute(code: str, names: dict[str, Any]) -> None:
    """Run it with `await` outside of a function, like `python -m asyncio`."""
    code = re.sub("(?m)^asyncio.run\\((.*)\\)$", r"await \1", code)  # a loop runs already
    compiled = compile(code, "<example>", "exec", ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    result = eval(compiled, names)  # noqa: S307  # our own documents
    if inspect.isawaitable(result):
        await asyncio.wait_for(result, 30)


@contextlib.asynccontextmanager
async def consuming(code: str, names: dict[str, Any], client):
    """The example reads a feed, so it goes on until the end of this block."""
    consumer = asyncio.create_task(execute(code, names))
    name = re.search(r'subscribe\("(\w+)"', code)[1]

    async def subscribed():
        return name in [s.name for s in (await client.stats()).subscriptions]

    async def read():
        assert not consumer.done(), consumer.exception()
        (feed,) = [s for s in (await client.stats()).subscriptions if s.name == name]
        return feed.backlog == 0

    await wait_until(subscribed)
    yield
    await wait_until(read)
    consumer.cancel()
    await asyncio.wait({consumer})


@pytest.fixture
async def names(tmp_path, monkeypatch, dsn, conn):
    """What the examples have around them: their files and the tables of the application."""
    write_files(tmp_path)
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setenv("FRONTA_DSN", dsn)
    for table in ("documents (body text)", "customers (mail text UNIQUE)"):
        await conn.execute(f"DROP TABLE IF EXISTS {table.split()[0]}")
        await conn.execute(f"CREATE TABLE {table}")
    names: dict[str, Any] = {"__name__": "example", "AsyncSession": AsyncSession}
    await execute(IMPORTS, names)
    yield names
    for module in ("words", "tasks", "my_app"):
        sys.modules.pop(module, None)


async def _output(folder, *command: str, **env: str) -> list[str]:
    process = await asyncio.create_subprocess_exec(
        *command, cwd=folder, env={**os.environ, **env}, stdout=asyncio.subprocess.PIPE
    )
    output, _ = await asyncio.wait_for(process.communicate(), 30)
    assert process.returncode == 0
    return output.decode().splitlines()


async def test_the_first_program_shows_that_nobody_waits_for_the_big_customer(tmp_path):
    (tmp_path / "demo.py").write_text(named(README)["demo.py"])
    lines = await _output(tmp_path, sys.executable, "demo.py")
    order = [re.sub(r"^\d+ s  | is ready$", "", line) for line in lines]
    assert set(order[:4]) == {"big: 1.pdf", "big: 2.pdf", "big: 3.pdf", "small: cv.pdf"}
    assert len(order) == 10


async def test_the_commands_of_the_readme(names, tmp_path, dsn, client):
    shell = re.findall(r"(?m)^fronta ((?:db|limit|worker) .*?) +#", README)
    init, limit, worker = (line.split() for line in shell)
    for arguments in (init, limit):
        await _output(tmp_path, fronta_cli(), *arguments, FRONTA_DSN=dsn)
    (ai,) = await client.limits()
    assert (ai.rate, ai.running_per_key) == (50, 3)
    await execute("from tasks import Document, summarize", names)
    task_id = await client.enqueue(names["summarize"], names["Document"](id=1))
    env = {**os.environ, "FRONTA_DSN": dsn}
    process = await asyncio.create_subprocess_exec(fronta_cli(), *worker, cwd=tmp_path, env=env)

    async def done():
        return (await client.get_task(task_id)).state == "succeeded"

    try:
        await wait_until(done, timeout=30)
    finally:
        process.terminate()
        await asyncio.wait_for(process.wait(), 30)


async def test_readme(names, dsn, client, conn):
    number = "INTEGER" if dsn.startswith("sqlite:") else "serial"
    await conn.execute("DROP TABLE documents")
    await conn.execute(f"CREATE TABLE documents (id {number} PRIMARY KEY, text text)")
    names |= {"client": client, "UploadedDocument": UploadedDocument}
    await execute(AROUND_THE_README, names)
    files = named(README).values()
    for code in _for_the_store(client, [c for c in blocks(README) if c not in files]):
        await execute(code, names)
    await client.set_limit("ai", rate=50, running_per_key=3)
    assert await names["upload"]("ada", "a short story") == {"id": 1}
    engine = _engine(dsn)
    async with AsyncSession(engine) as session:
        await names["save"](session, "ada", "a long story")
    await engine.dispose()
    documents = [names["Document"](id=n) for n in (3, 4, 5)]
    for _ in "12":  # a second call changes nothing
        await names["start_report"]("customer-42", documents)

    (cleanup,) = await client.list_tasks(type="cleanup")
    assert cleanup.run_at.astimezone(ZoneInfo("Europe/Prague")).hour == 3
    await client.remove_schedule("nightly-cleanup")
    tasks = [names["summarize"], names["send_report"]]
    await Worker(client, tasks, workflows=[names["Report"]()]).run(until_idle=True)
    done = [(t.type, (await client.get_task(t.id)).input) for t in await client.list_tasks()]
    assert sorted(done, key=str) == [
        ("cleanup", {"older_than_days": 30}),
        ("send_report", {"id": "customer-42"}),
        *(("summarize", {"id": n}) for n in (1, 2, 3, 4, 5)),
    ]
    assert {t.state for t in await client.list_tasks()} == {"succeeded", "cancelled"}
    rows = await (await conn.execute("SELECT * FROM documents ORDER BY id")).fetchall()
    assert rows == [(1, "a short story"), (2, "a long story")]

    question = await client.enqueue(names["answer"], names["Question"](text="?"))
    await Worker(client, [names["answer"]]).run(until_idle=True)
    response = await names["live"](question)
    assert "".join([text async for text in response.body_iterator]) == "one two"

    test: dict[str, Any] = {"__name__": "test_tasks"}
    await execute(named(README)["test_tasks.py"], test)
    await test["test_a_document_gets_its_summary"]()


@needs_gvisor
async def test_the_code_of_a_stranger_in_the_readme(client):
    (code,) = (code for code in blocks(README) if "run_python" in code)
    names: dict[str, Any] = {"__name__": "example"}
    await execute(IMPORTS.replace("from words import Text, word_count", ""), names)
    await execute(code, names)
    good, bad = await client.enqueue_many(
        names["run_python"],
        [names["Script"](code=c) for c in ("print(6 * 7)", "print(open('/etc/shadow').read())")],
    )
    await Worker(client, [names["run_python"]]).run(until_idle=True)
    assert (await client.get_task(good)).result == "42\n"
    assert "FileNotFoundError" in (await client.get_task(bad)).error["message"]


async def test_reference(names, dsn, client):
    engine = _engine(dsn)
    names |= {"client": client, "engine": engine}
    names["Document"] = Document
    await execute(EARLIER, names)
    files = named(REFERENCE).values()
    for code in _for_the_store(client, [c for c in blocks(REFERENCE) if c not in files]):
        if "subscribe(" in code:
            async with consuming(code, names, client):
                for n in "123":
                    text = names["Text"](text="one two")
                    await client.enqueue(names["uppercase"], text, metadata={"report": n})
                await Worker(client, [names["uppercase"]]).run(until_idle=True)
            continue
        await execute(code, names)
        if "ON CONFLICT" in code:  # the second click
            await execute(code, names)
        if test := names.pop("test_page_is_fetched_again", None):
            await test()
    await engine.dispose()

    text = names["Text"](text="one two")
    live, size = [await client.enqueue(names[name], text) for name in ("tell", "count")]
    await Worker(client, [names["tell"]]).run(until_idle=True)
    await Worker(client, [names["count"]], lifespan=names["processes"]).run(until_idle=True)
    messages = [message async for message in names["send_to_browser"](live)]
    assert re.findall("data: (.*)", "".join(messages)) == ['"one two "']
    assert (await client.get_task(size)).result == 7

    order = names["Order"](id="7")
    await names["ask"](order)
    assert [await names["answer"](order, text) for text in ("yes", "no")] == [True, False]
    # It does not wait for the time limit of 3 days.
    tasks, workflows = (
        [names["word_count"], names["deadline"]],
        [names["Report"](), names["Approval"]()],
    )
    await Worker(client, tasks, workflows=workflows).run(until_idle=True)
    assert [run.state["answer"] for run in await client.list_runs(workflow="Approval")] == ["yes"]
    words = {run.key: run.state["words"] for run in await client.list_runs(workflow="Report")}
    assert words == {"monday": 2, "1": 2, "2": 2, "3": 2}
    mails = [(await client.get_task(t.id)).input for t in await client.list_tasks(type="send_mail")]
    assert mails.count({"to": "b@example.com"}) == 1


async def test_the_examples_pass_a_strict_type_check(tmp_path):
    write_files(tmp_path)
    command = [sys.executable, "-m", "mypy", "--strict", "--config-file=", tmp_path, "examples"]
    process = await asyncio.create_subprocess_exec(*command, cwd=REPO, stdout=subprocess.PIPE)
    output, _ = await process.communicate()
    assert process.returncode == 0, output.decode()


def test_links():
    def anchors(text: str) -> set[str]:
        headings = re.findall("(?m)^#+ (.*)$", re.sub("(?ms)^```.*?^```$", "", text))
        return {re.sub(r"[^\w -]", "", h).lower().replace(" ", "-") for h in headings}

    texts = {"README.md": README, "REFERENCE.md": REFERENCE}
    for name, text in texts.items():
        # PyPI also shows the README, so its links to other files are complete addresses.
        ours = r"https://github\.com/dreo/fronta/(?:blob|tree)/main/"
        local = re.sub(rf"(?m)^\[\w+\]: {ours}(\S+)$", r"[](\1)", text)
        for file, anchor in re.findall(r"\]\(([\w./]*)(?:#([\w-]+))?\)", local):
            assert (REPO / file).exists(), file
            if anchor:
                assert anchor in anchors(texts[file or name]), f"{file}#{anchor} in {name}"
