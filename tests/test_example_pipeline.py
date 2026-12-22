"""The pipeline of `examples/pipeline` on a temporary SQLite file."""

import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

import fronta
from examples.pipeline import pipeline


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
    return {"exit_code": 0, "stdout": "two words", "stderr": "", "truncated": False}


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


async def test_the_cleanup_runs_at_night_and_again(client):
    await pipeline.init(client)  # a second start of the program adds no second cleanup
    (first,) = await client.list_tasks(type="cleanup")
    assert first.state == "queued"
    night = (await client.get_task(first.id)).run_at.astimezone()
    assert (night.hour, night > datetime.now(UTC)) == (3, True)
    async with client.run(pipeline.Nightly(), "cleanup") as run:
        await pipeline.Nightly().on_events(run, [])  # what the end of the first one does
    assert len(await client.list_tasks(type="cleanup")) == 2


async def test_the_cleanup_deletes_old_documents(client):
    async with client.transaction() as tx:
        await tx.conn.execute(
            "INSERT INTO documents (batch, path, created_at) VALUES ('x', 'old', '2020-01-01')"
        )
        await tx.conn.execute("INSERT INTO documents (batch, path) VALUES ('x', 'new')")
    cleanup = await client.enqueue(pipeline.cleanup, pipeline.Cleanup(days=1))
    (night,) = [t for t in await client.list_tasks(type="cleanup") if t.id != cleanup]
    await client.cancel(night.id)
    await fronta.Worker(client, [pipeline.cleanup]).run(until_idle=True)
    assert (await client.get_task(cleanup)).result == {"deleted": 1}


@pytest.mark.skipif(not shutil.which("bwrap"), reason="the sandbox needs bubblewrap")
async def test_the_sandbox_reads_only_the_inbox(client):
    with tempfile.TemporaryDirectory(dir="/var/tmp") as name:  # it has its own /tmp
        inbox, secret = Path(name) / "in", Path(name) / "secret.html"
        inbox.mkdir()
        (inbox / "b.html").write_text("<style>x</style><b>one</b>")
        secret.write_text("password")
        paths = [pipeline.Document(path=str(p)) for p in (inbox / "b.html", secret)]
        inside, outside = await client.enqueue_many(pipeline.convert, paths)
        await fronta.Worker(client, [pipeline.converter(inbox)]).run(until_idle=True)
    assert (await client.get_task(inside)).result["stdout"] == "one\n"
    assert "No such file" in (await client.get_task(outside)).error["stderr"]
