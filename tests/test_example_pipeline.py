"""The pipeline of `examples/pipeline` on a temporary SQLite file."""

import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

import fronta
from examples.pipeline import pipeline
from tests.conftest import needs_gvisor


@pytest.fixture
async def client(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "REPORTS", tmp_path)
    monkeypatch.setenv("FRONTA_BACKOFF_S", "0")
    async with fronta.Client("sqlite://") as client:
        await pipeline.init(client)
        yield client


@pytest.fixture
def folder(tmp_path):
    (tmp_path / "in").mkdir()
    for name, text in {"a": "<p>two words</p>", "b": "<style>x</style><b>one</b>", "c": ""}.items():
        (tmp_path / "in" / f"{name}.html").write_text(text)
    return tmp_path / "in"


@fronta.task("convert", input=pipeline.Document)
async def fake_convert(ctx, job):
    """In place of the sandbox: workers find a task by its name."""
    del ctx
    if job.path.endswith("c.html"):
        raise fronta.NonRetryableError("empty")
    return {"text": "two words"}


async def work(client, *tasks):
    """Without `cleanup`: the task of the next night would keep the worker busy."""
    worker = fronta.Worker(client, tasks, workflows=[pipeline.Conversion()])
    await worker.run(until_idle=True)


async def test_each_document_has_one_line_in_the_report(client, folder, tmp_path):
    await pipeline.add(client, "monday", folder)
    await pipeline.add(client, "monday", folder)  # started twice by mistake
    await work(client, fake_convert, pipeline.report)
    lines = (tmp_path / "monday.txt").read_text().splitlines()
    assert [line.rpartition("/")[2] for line in lines] == [
        "a.html: 2 words",
        "b.html: 2 words",
        "c.html: empty",
    ]


async def test_the_cleanup_waits_for_the_night(client):
    await pipeline.init(client)  # a second start of the program adds no second cleanup
    (first,) = await client.list_tasks(type="cleanup")
    assert first.state == "queued"
    row = await client.get_task(first.id)
    assert (row.run_at.hour, row.run_at > datetime.now(UTC), row.max_attempts) == (3, True, 3)


async def test_the_cleanup_deletes_old_documents(client):
    async with client.transaction() as tx:
        await tx.conn.execute(
            "INSERT INTO documents (batch, path, created_at) VALUES ('x', 'old', '2020-01-01')"
        )
        await tx.conn.execute("INSERT INTO documents (batch, path) VALUES ('x', 'new')")
    cleanup = await client.enqueue(pipeline.cleanup, pipeline.Cleanup(days=1))
    await client.remove_schedule("cleanup")  # else the worker is never idle
    await fronta.Worker(client, [pipeline.cleanup]).run(until_idle=True)
    assert (await client.get_task(cleanup)).result == {"deleted": 1}


@needs_gvisor
async def test_the_sandbox_reads_only_the_inbox(client, monkeypatch):
    with tempfile.TemporaryDirectory(dir="/var/tmp") as name:  # it has its own /tmp
        inbox, secret = Path(name) / "in", Path(name) / "secret.html"
        inbox.mkdir()
        (inbox / "b.html").write_text("<style>x</style><b>one</b>")
        secret.write_text("password")
        paths = [pipeline.Document(path=str(p)) for p in (inbox / "b.html", secret)]
        inside, outside = await client.enqueue_many(pipeline.convert, paths)
        box = fronta.Sandbox(files=("/usr", str(inbox), pipeline.PROGRAM))
        monkeypatch.setattr(pipeline, "SANDBOX", box)
        await fronta.Worker(client, [pipeline.convert], sandboxes=[box]).run(until_idle=True)
    assert (await client.get_task(inside)).result == {"text": "one\n"}
    assert "No such file" in (await client.get_task(outside)).error["stderr"]
