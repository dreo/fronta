"""The examples in README.md and REFERENCE.md run as they are written, and the links work."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import os
import re
import shutil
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
from tests.conftest import REPO, fronta_cli, wait_until

README, REFERENCE = ((REPO / name).read_text() for name in ("README.md", "REFERENCE.md"))

# What a reader knows, or what the text says in words.
IMPORTS = """
import asyncio, contextlib, tempfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
import fronta, psycopg
from pydantic import BaseModel
from words import Text, word_count
"""
AROUND_THE_README = """
class Receipt(BaseModel):
    email: str
    item: str

@fronta.task("send_receipt", input=Receipt)
async def send_receipt(ctx, receipt): ...

async def ask_the_model(document_id):
    return "short"

from tasks import Welcome, send_welcome
"""
EARLIER = """
class Mail(BaseModel):
    to: str

class Page(BaseModel):
    url: str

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


class User(Base):
    __tablename__ = "users"
    email: Mapped[str] = mapped_column(primary_key=True)


def blocks(text: str) -> list[str]:
    return re.findall(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)


def named(text: str) -> dict[str, str]:
    """The examples that are a file: their first line is its name."""
    return {name[1]: code for code in blocks(text) if (name := re.match(r"# (\w+\.py)", code))}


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
    for name, code in (named(README) | named(REFERENCE)).items():
        (tmp_path / name).write_text(code)
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setenv("FRONTA_DSN", dsn)
    tables = ("documents (body text)", "customers (mail text UNIQUE)", "users (email text)")
    for table in (*tables, "orders (email text, item text)"):
        await conn.execute(f"DROP TABLE IF EXISTS {table.split()[0]}")
        await conn.execute(f"CREATE TABLE {table}")
    names: dict[str, Any] = {"__name__": "example", "AsyncSession": AsyncSession}
    await execute(IMPORTS, names)
    yield names
    for module in ("words", "tasks"):
        sys.modules.pop(module, None)


async def test_the_quick_start_needs_no_server(tmp_path):
    (tmp_path / "tasks.py").write_text(named(README)["tasks.py"])
    first = await asyncio.create_subprocess_exec(sys.executable, "tasks.py", cwd=tmp_path)
    assert await asyncio.wait_for(first.wait(), 30) == 0
    command = [fronta_cli(), "worker", "tasks:worker"]
    env = {**os.environ, "PYTHONUNBUFFERED": "1"}
    pipe = asyncio.subprocess.PIPE
    second = await asyncio.create_subprocess_exec(*command, cwd=tmp_path, stdout=pipe, env=env)
    try:
        line = await asyncio.wait_for(second.stdout.readline(), 30)
    finally:
        second.terminate()
        await asyncio.wait_for(second.wait(), 30)
    assert line == b"sending a mail to ada@example.com\n"
    assert f"prints: {line.decode()}" in README


async def test_readme(names, dsn, client, conn):
    names |= {"client": client, "User": User}
    await execute(AROUND_THE_README, names)
    files = named(README).values()
    for code in _for_the_store(client, [c for c in blocks(README) if c not in files]):
        await execute(code, names)
    await names["buy"]("ada@example.com", "a book")
    engine = _engine(dsn)
    async with AsyncSession(engine) as session:
        await names["sign_up"](session, "ada@example.com")
    await engine.dispose()
    documents = [names["Document"](id=n) for n in range(3)]
    for _ in "12":  # a second call changes nothing
        await names["start_report"]("customer-42", documents)

    (cleanup,) = await client.list_tasks(type="cleanup")
    assert cleanup.run_at.astimezone(ZoneInfo("Europe/Prague")).hour == 3
    await client.remove_schedule("nightly-cleanup")
    tasks = [names[n] for n in ("send_receipt", "send_welcome", "summarize", "send_report")]
    await Worker(client, tasks, workflows=[names["Report"]()]).run(until_idle=True)
    done = [(t.type, (await client.get_task(t.id)).input) for t in await client.list_tasks()]
    assert sorted(done, key=str) == [
        ("cleanup", {"older_than_days": 30}),
        ("send_receipt", {"email": "ada@example.com", "item": "a book"}),
        ("send_report", {"id": "customer-42"}),
        ("send_welcome", {"email": "ada@example.com"}),
        *(("summarize", {"id": n}) for n in (0, 1, 2, 7)),
    ]
    assert {t.state for t in await client.list_tasks()} == {"succeeded", "cancelled"}
    for table, row in (("orders", ("ada@example.com", "a book")), ("users", ("ada@example.com",))):
        assert await (await conn.execute(f"SELECT * FROM {table}")).fetchall() == [row]  # noqa: S608

    test: dict[str, Any] = {"__name__": "test_tasks"}
    await execute(named(README)["test_tasks.py"], test)
    await test["test_send_welcome"]()


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="needs bwrap")
async def test_the_code_of_a_stranger_in_the_readme(client):
    (code,) = (code for code in blocks(README) if "run_python" in code)
    names: dict[str, Any] = {"__name__": "example"}
    await execute(IMPORTS.replace("from words import Text, word_count", ""), names)
    await execute(code, names)
    good, bad = await client.enqueue_many(
        names["run_python"],
        [names["Script"](code=c) for c in ("print(6 * 7)", "print(open('/etc/passwd').read())")],
    )
    await Worker(client, [names["run_python"]]).run(until_idle=True)
    result = (await client.get_task(good)).result
    assert (result["stdout"], result["exit_code"]) == ("42\n", 0)
    assert (await client.get_task(bad)).state == "failed"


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
    for name, code in (named(README) | named(REFERENCE)).items():
        (tmp_path / name).write_text(code)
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
