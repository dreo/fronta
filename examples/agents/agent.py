"""Claude Code as a chat agent for many people, on your own server.

Each message is a task. The agent works in the folder of its chat, in a sandbox: it can run any
command there, but it cannot reach other chats, the worker, or any host but the proxy that adds
the API key.

    echo "ANTHROPIC_API_KEY=..." > .env
    docker compose up --build --detach
    docker compose exec worker python agent.py ask anna "Write ten fruits to fruits.txt"
    docker compose exec worker python agent.py ask anna "Sort them"

The files: `compose.yaml` starts all, `Dockerfile` has gVisor and the agent, `key-proxy.conf` adds
the key, and `seccomp.json` lets the worker start a sandbox.
"""

import asyncio
import json
import os
import sys
from pathlib import Path
from uuid import NAMESPACE_OID, uuid5

import click
from pydantic import BaseModel, Field

import fronta

CHATS = Path(os.environ.get("CHATS", "/srv/chats"))
KEY_PROXY = os.environ.get("KEY_PROXY", "10.89.7.2:8080")
SANDBOX = fronta.Sandbox(network=[KEY_PROXY], memory=2 << 30, cpu_seconds=600)
ENV = {
    "ANTHROPIC_BASE_URL": f"http://{KEY_PROXY}",
    "ANTHROPIC_API_KEY": "the proxy has it",
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    "IS_SANDBOX": "1",  # then it runs as root inside of the sandbox without questions
}

client = fronta.Client()


class Message(BaseModel):
    chat: str = Field(pattern=r"^[a-z0-9-]{1,64}$")  # it is the name of a folder
    text: str


@fronta.task("answer", input=Message, limit="agents", timeout_s=900)
async def answer(ctx: fronta.Context, message: Message) -> None:
    folder = CHATS / message.chat
    folder.mkdir(parents=True, exist_ok=True)
    session = str(uuid5(NAMESPACE_OID, message.chat))
    known = any(folder.glob(f".claude/projects/*/{session}.jsonl"))
    result = await ctx.execute(
        [
            *("claude", "--print", "--dangerously-skip-permissions"),
            *("--resume" if known else "--session-id", session),
            *("--output-format", "stream-json", "--verbose", "--include-partial-messages"),
        ],
        sandbox=SANDBOX,
        folder=folder,
        env=ENV,
        stdin=message.text,
        on_stdout=ctx.stream,  # one JSON object in each line
    )
    text = json.loads(result.stdout.splitlines()[-1])["result"]
    async with ctx.client.transaction() as tx:
        await tx.conn.execute(
            "INSERT INTO answers (task, chat, text) VALUES (%s, %s, %s)",
            (ctx.task_id, message.chat, text),
        )


worker = fronta.Worker(client, [answer], sandboxes=[SANDBOX])


async def init() -> None:
    await client.init()
    await client.set_limit("agents", running=4, running_per_key=1)  # one at a time in a chat
    async with client.transaction() as tx:
        await tx.conn.execute(
            "CREATE TABLE IF NOT EXISTS answers (task bigint PRIMARY KEY, chat text, text text)"
        )


async def ask(chat: str, text: str) -> None:
    """What a web application does: add the task, then show its text live."""
    task_id = await client.enqueue(answer, Message(chat=chat, text=text), limit_key=chat)
    line = ""
    async for chunk in client.stream(task_id):
        *lines, line = (line + chunk.text).split("\n")
        for event in map(json.loads, filter(None, lines)):
            delta = event.get("event", {}).get("delta", {})
            click.echo(delta.get("text", ""), nl=False)
    row = await client.get_task(task_id)
    click.echo(f"\n[{row.state}] {(row.error or {}).get('message', '')}")


async def main(command: str, *args: str) -> None:
    async with client:
        if command == "init":
            await init()
        else:
            await ask(*args)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
