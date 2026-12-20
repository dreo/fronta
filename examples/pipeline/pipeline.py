"""A document pipeline on one machine: one SQLite file and no other service.

Strangers send the HTML files, so a sandbox without network turns them into text.

    export FRONTA_DSN=sqlite:///pipeline.db INBOX=/srv/inbox
    python pipeline.py init
    FRONTA_CONCURRENCY=16 fronta worker pipeline:worker
    python pipeline.py add monday /srv/inbox/monday      # the report will be in reports/monday.txt
    FRONTA_SERVER_TOKEN=secret fronta server             # the dashboard: http://127.0.0.1:8000

The tests: `tests/test_example_pipeline.py`.
"""

import asyncio
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pydantic import BaseModel

import fronta

INBOX = Path(os.environ.get("INBOX", "inbox")).resolve()
REPORTS = Path(os.environ.get("REPORTS", "reports"))
PROGRAM = str(Path(__file__).with_name("html2text.py"))
KEEP_DAYS = 30

client = fronta.Client()


# ---------------------------------------------------------------- the tasks


class Document(BaseModel):
    path: str


class Batch(BaseModel):
    name: str


class Cleanup(BaseModel):
    days: int = KEEP_DAYS


def converter(inbox: Path) -> fronta.ProcessTaskDefinition[Document]:
    sandbox = fronta.Sandbox(
        files=(*fronta.Sandbox().files, str(inbox), PROGRAM),
        memory=256 << 20,
        max_seconds=20,
        max_output=400_000,
    )
    program = ["/usr/bin/python3", "-I", PROGRAM]
    return fronta.process_task("convert", program, input=Document, sandbox=sandbox)


convert = converter(INBOX)


@fronta.task("report", input=Batch)
async def report(ctx: fronta.Context, job: Batch) -> dict[str, int]:
    """Write the same file again after a crash."""
    async with ctx.client.transaction() as tx:
        rows = await tx.conn.execute(
            "SELECT path, words, error FROM documents WHERE batch = ? ORDER BY path", (job.name,)
        )
        documents = await rows.fetchall()
    lines = [f"{path}: {error or f'{words} words'}" for path, words, error in documents]
    REPORTS.mkdir(exist_ok=True)
    (REPORTS / f"{job.name}.txt").write_text("\n".join(lines) + "\n")
    return {"documents": len(lines)}


@fronta.task("cleanup", input=Cleanup)
async def cleanup(ctx: fronta.Context, job: Cleanup) -> dict[str, int]:
    async with ctx.client.transaction() as tx:
        old = await tx.conn.execute(
            "DELETE FROM documents WHERE created_at < datetime('now', ?)", (f"-{job.days} days",)
        )
        return {"deleted": old.rowcount}


# ---------------------------------------------------------------- the workflows


class Conversion:
    """One batch: keep the text of each document once, then write the report."""

    async def start(self, run: fronta.Run, paths: list[Path]) -> None:
        if not run.state:  # the same batch again adds nothing
            run.state.update(left=len(paths), failed=0)
            await run.enqueue_many(convert, [Document(path=str(p)) for p in paths], retries=2)

    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:
            if event.type != "convert":
                continue  # the report is a task of this run too
            text, error = None, None
            if event.state != "succeeded":
                error = event.error["message"] if event.error else event.reason
            elif event.result["truncated"]:
                error = "the text is too long"
            else:
                text = event.result["stdout"]
            await run.conn.execute(
                "INSERT INTO documents (batch, path, words, text, error) VALUES (?, ?, ?, ?, ?)",
                (run.id, event.input["path"], len((text or "").split()), text, error),
            )
            run.state["left"] -= 1
            run.state["failed"] += error is not None
            if run.state["left"] == 0:
                await run.enqueue(report, Batch(name=run.id), retries=5)


class Nightly:
    """The end of each cleanup adds the next one, also after an error: a small cron."""

    async def start(self, run: fronta.Run) -> None:
        if not run.state:
            run.state["since"] = datetime.now(UTC).isoformat()
            await self.on_events(run, [])

    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        del events
        tomorrow = datetime.now().astimezone() + timedelta(days=1)
        at_three = tomorrow.replace(hour=3, minute=0, second=0, microsecond=0)
        await run.enqueue(cleanup, Cleanup(), run_at=at_three, retries=2)


worker = fronta.Worker(client, [convert, report, cleanup], workflows=[Conversion(), Nightly()])


# ---------------------------------------------------------------- the commands


async def init(client: fronta.Client) -> None:
    await client.init()
    async with client.transaction() as tx:
        await tx.conn.execute(
            "CREATE TABLE IF NOT EXISTS documents (batch TEXT, path TEXT, words INTEGER, text TEXT,"
            " error TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (batch, path))"
        )
    async with client.run(Nightly(), "cleanup") as run:
        await Nightly().start(run)


async def add(client: fronta.Client, name: str, folder: str) -> None:
    paths = sorted(Path(folder).resolve().rglob("*.html"))
    if not paths:
        sys.exit("no HTML files there")
    async with client.run(Conversion(), name) as run:
        await Conversion().start(run, paths)


async def main(command: str, *args: str) -> None:
    async with client:
        if command == "init":
            await init(client)
        else:
            await add(client, *args)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
