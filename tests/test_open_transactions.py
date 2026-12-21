"""The promises about open transactions of the application (REFERENCE.md, "Promises").

While your transaction is open, it holds no row of a queued or running task, so workers never wait
for your code. What it enqueues, cancels and retries commits with it, or not at all.
"""

from __future__ import annotations

import pytest

from fronta import Reason, State, task
from tests.conftest import CLAIM_TOKEN, settle
from tests.workers import In


@task("work", input=In)
async def work(ctx, inp) -> None:
    del ctx, inp


class Flow:
    async def on_events(self, run, events) -> None:
        del run, events


async def _rows_are_free(conn) -> None:
    """A worker could write each live task now: none waits for the open transaction."""
    async with conn.transaction():
        await conn.execute(
            "SELECT id FROM fronta.tasks WHERE state IN ('queued', 'running') FOR UPDATE NOWAIT"
        )


@pytest.mark.xfail(strict=True, reason="a cancel locks the task until the commit")
@pytest.mark.postgres
async def test_an_open_transaction_holds_no_row_of_a_live_task(client, conn):
    await client.store.publish_types(conn, [work.spec])
    async with client.run(Flow(), "r") as run:
        queued = await run.enqueue(work, In(), priority=-1)
        running, ended = await run.enqueue_many(work, [In(n=1), In(n=2)])
    async with client.run(Flow(), "other") as other:
        others = await other.enqueue_many(work, [In(n=3), In(n=4)], priority=-2)
    claim = await client.store.claim(conn, ["work"], "w", 60, 2, token=CLAIM_TOKEN)
    assert [row.id for row in claim.tasks] == [running, ended]
    assert await settle(client, conn, claim.tasks[1], Reason.NON_RETRYABLE) is State.FAILED

    async with client.transaction() as tx:
        await tx.enqueue(work, In(), key="a")
        await _rows_are_free(conn)
        await tx.enqueue_many(work, [In(), In()], key=["b", None])
        await _rows_are_free(conn)
        async with tx.run(Flow(), "r") as run:
            await _rows_are_free(conn)
            await run.enqueue(work, In(), key="c")
            await run.enqueue_many(work, [In(), In()])
            await _rows_are_free(conn)
            assert await run.cancel_task(queued)
            await _rows_are_free(conn)
            assert await run.cancel_task(running)
            await _rows_are_free(conn)
            assert await run.retry(ended)
            await _rows_are_free(conn)
            run.state["seen"] = True
        await _rows_are_free(conn)
        async with tx.run(Flow(), "other") as other:
            await other.cancel()
            await _rows_are_free(conn)
        await _rows_are_free(conn)

    rows = {i: await client.get_task(i) for i in (queued, running, ended, *others)}
    assert rows[queued].state is State.CANCELLED
    assert rows[running].state is State.RUNNING
    assert rows[running].cancel_requested_at is not None
    assert rows[ended].state is State.QUEUED
    assert [rows[i].state for i in others] == [State.CANCELLED, State.CANCELLED]
