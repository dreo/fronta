"""The examples in README.md and REFERENCE.md run as they are written, and the links work."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import re
import subprocess
import sys
from functools import partial
from typing import Any

import psycopg
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from fronta import Worker
from tests.conftest import REPO, running, wait_until

README, REFERENCE = ((REPO / name).read_text() for name in ("README.md", "REFERENCE.md"))

# What a reader knows, or what the text says in words.
IMPORTS = """
import asyncio, contextlib, tempfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
import fronta, psycopg
from pydantic import BaseModel
from words import Text, word_count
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


def blocks(text: str) -> list[str]:
    return re.findall(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)


def _for_the_store(client, codes: list[str]) -> list[str]:
    """On SQLite with `?` for `%s`, as the text says, and without the errors of psycopg."""
    if not client.settings.dsn.startswith("sqlite:"):
        return codes
    return [code.replace("(%s)", "(?)") for code in codes if "psycopg.errors" not in code]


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
    """After the first two steps of the README: `words.py` in an empty directory."""
    code, change = blocks(README)[:2]
    (tmp_path / "words.py").write_text(re.sub("(?m)^client = .*\n", change, code))
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setenv("FRONTA_DSN", dsn)
    for table in ("documents (body text)", "customers (mail text UNIQUE)"):
        await conn.execute(f"DROP TABLE IF EXISTS {table.split()[0]}")
        await conn.execute(f"CREATE TABLE {table}")
    names: dict[str, Any] = {"__name__": "example"}
    await execute(IMPORTS, names)
    yield names
    del sys.modules["words"]


async def test_the_first_example_needs_no_server(tmp_path):
    (tmp_path / "words.py").write_text(blocks(README)[0])
    process = await asyncio.create_subprocess_exec(
        sys.executable, "words.py", cwd=tmp_path, stdout=asyncio.subprocess.PIPE
    )
    assert (await process.communicate())[0] == b"{'words': 2}\n"


async def test_readme(names, client, conn, capsys):
    for code in _for_the_store(client, blocks(README)[2:]):
        names["client"] = client
        if "subscribe(" in code:
            async with consuming(code, names, client):
                pass
            continue
        async with running(Worker(client, [names["word_count"]])):
            await execute(code, names)
        if test := names.pop("test_word_count", None):
            await test()
    out = capsys.readouterr().out
    assert "succeeded {'words': 3} None" in out
    assert "words: 5" in out
    assert await (await conn.execute("SELECT body FROM documents")).fetchall() == [
        ("hello world",),
        ("one two",),
    ]


async def test_reference(names, dsn, client):
    if dsn.startswith("sqlite:"):
        engine = create_async_engine(dsn.replace("sqlite:", "sqlite+aiosqlite:"))
    else:
        connect = partial(psycopg.AsyncConnection.connect, dsn)
        engine = create_async_engine("postgresql+psycopg://", async_creator=connect)
    names |= {"client": client, "engine": engine, "AsyncSession": AsyncSession}
    names["Document"] = Document
    await execute(EARLIER, names)
    for code in _for_the_store(client, blocks(REFERENCE)):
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
    for code in blocks(README):
        if name := re.match(r"# (\w+\.py)", code):
            (tmp_path / name[1]).write_text(code)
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
        for file, anchor in re.findall(r"\]\(([\w./]*)(?:#([\w-]+))?\)", text):
            assert (REPO / file).exists(), file
            if anchor:
                assert anchor in anchors(texts[file or name]), f"{file}#{anchor} in {name}"
