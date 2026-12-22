"""The promises about open transactions of the application (REFERENCE.md, "Promises").

While your transaction is open, it holds no row of a queued or running task, so workers never wait
for your code. What it enqueues, cancels and retries commits with it, or not at all.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
from dataclasses import dataclass, field
from typing import Any

import pytest

from fronta import KeyInUse, NotRequeueable, Reason, State, task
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


@task("limited", input=In, limit="x")
async def _limited(ctx, inp) -> None:
    del ctx, inp


class _Undo(Exception):
    """Rolls back the transaction or the savepoint of the adversary."""


@dataclass
class _Job:
    run: str
    key: str | None


@dataclass
class _Adversary:
    """A transaction of the application, with what it has done so far."""

    cm: Any
    tx: Any
    new: dict = field(default_factory=dict)  # id -> _Job
    cancels: set = field(default_factory=set)
    retried: set = field(default_factory=set)
    closed: set = field(default_factory=set)  # keys of runs
    touched: set = field(default_factory=set)  # it holds their run rows

    def undo_point(self) -> tuple:
        return {**self.new}, {*self.cancels}, {*self.retried}, {*self.closed}

    def back_to(self, point: tuple) -> None:
        self.new, self.cancels, self.retried, self.closed = point


@dataclass
class _Model:
    """Random steps of one adversary transaction, workers and other clients, with the promises.

    On PostgreSQL the adversary stays open over the steps of the others, and none of them may wait
    for it. On SQLite it holds the only writer, so it does all its steps at once.
    """

    client: Any
    conn: Any
    rnd: random.Random
    postgres: bool
    jobs: dict = field(default_factory=dict)  # committed: id -> _Job
    running: dict = field(default_factory=dict)  # id -> the claimed row
    adversary: _Adversary | None = None
    view: tuple = ({}, {})  # what `look` saw last

    async def look(self) -> tuple[dict, dict]:
        """The committed tasks and runs. On SQLite nothing else writes while the adversary is open,
        and a read through `conn` would wait for it."""
        if self.postgres or self.adversary is None:
            self.view = (await self.committed(), await self.runs())
        return self.view

    async def committed(self) -> dict[int, tuple[State, bool]]:
        cur = await self.conn.execute(
            "SELECT id, state, cancel_requested_at IS NOT NULL FROM fronta.tasks"
        )
        return {i: (State(state), bool(asked)) for i, state, asked in await cur.fetchall()}

    async def runs(self) -> dict[str, tuple[int, bool]]:
        cur = await self.conn.execute("SELECT key, id, cancelled_at IS NOT NULL FROM fronta.runs")
        return {key: (i, bool(closed)) for key, i, closed in await cur.fetchall()}

    def seen(self, states: dict, task_id: int) -> State:
        """The state of a task in the transaction of the adversary."""
        adversary = self.adversary
        if adversary and (task_id in adversary.retried or task_id in adversary.new):
            return State.QUEUED
        return states[task_id][0]

    def holder(self, states: dict, key: str) -> int | None:
        jobs = {**self.jobs, **(self.adversary.new if self.adversary else {})}
        active = (State.QUEUED, State.RUNNING)
        found = [i for i, job in jobs.items() if job.key == key and self.seen(states, i) in active]
        assert len(found) <= 1
        return found[0] if found else None

    # ------------------------------------------------------------------ the adversary

    async def begin(self) -> None:
        await self.look()
        cm = self.client.transaction()
        self.adversary = _Adversary(cm, await cm.__aenter__())

    async def act(self) -> None:
        adversary, (states, runs) = self.adversary, await self.look()
        assert adversary is not None
        known = {job.run for job in self.jobs.values()} | runs.keys() | adversary.touched
        closed = {k for k, (_, is_closed) in runs.items() if is_closed} | adversary.closed
        open_runs = sorted(known - closed)
        key = self.rnd.choice([*open_runs, f"r{len(known)}"])  # sometimes a new run
        undo = self.postgres and self.rnd.random() < 0.2
        point = adversary.undo_point()
        with contextlib.suppress(_Undo):
            async with contextlib.AsyncExitStack() as stack:
                if undo:  # a savepoint of the application around a whole block
                    await stack.enter_async_context(adversary.tx.conn.transaction())
                run = await stack.enter_async_context(adversary.tx.run(Flow(), key))
                adversary.touched.add(key)
                await self.one_change(run, key, states)
                if undo:
                    raise _Undo
        if undo:
            adversary.back_to(point)
        if self.postgres:
            await _rows_are_free(self.conn)

    async def one_change(self, run: Any, key: str, states: dict) -> None:
        adversary = self.adversary
        assert adversary is not None
        mine = [i for i, job in {**self.jobs, **adversary.new}.items() if job.run == key]
        change = self.rnd.choice(["enqueue"] * 3 + ["cancel"] * 3 + ["retry"] * 2 + ["close"])
        if change == "enqueue":
            task_key = self.rnd.choice([None, None, "k0", "k1", "k2"])
            holder = task_key and self.holder(states, task_key)
            jobs = {**self.jobs, **adversary.new}
            # The key of a task that this transaction cancels is free only after the commit.
            refused = holder and (holder in adversary.cancels or jobs[holder].run != key)
            limit_key = self.rnd.choice([None, "a", "b"])
            try:
                task_id = await run.enqueue(_limited, In(), key=task_key, limit_key=limit_key)
            except KeyInUse:
                assert refused
                return
            assert not refused
            if holder:
                assert task_id == holder
            else:
                adversary.new[task_id] = _Job(key, task_key)
        elif change == "cancel" and mine:
            task_id = self.rnd.choice(mine)
            is_open = self.seen(states, task_id) in (State.QUEUED, State.RUNNING)
            assert await run.cancel_task(task_id) is is_open
            if is_open:
                adversary.cancels.add(task_id)
        elif change == "retry" and mine:
            task_id = self.rnd.choice(mine)
            state, job = self.seen(states, task_id), {**self.jobs, **adversary.new}[task_id]
            holder = job.key and self.holder(states, job.key)
            if state in (State.QUEUED, State.RUNNING):
                assert await run.retry(task_id) is False
            elif state is State.SUCCEEDED or holder:
                with pytest.raises(NotRequeueable):
                    await run.retry(task_id)
            else:
                assert await run.retry(task_id) is True
                adversary.retried.add(task_id)
                adversary.cancels.discard(task_id)
        elif change == "close":
            await run.cancel()
            adversary.closed.add(key)

    async def end(self) -> None:
        adversary = self.adversary
        assert adversary is not None
        (before, _), commit = await self.look(), self.rnd.random() < 0.7
        open_states = (State.QUEUED, State.RUNNING)
        closed = {
            i
            for i, job in {**self.jobs, **adversary.new}.items()
            if job.run in adversary.closed and self.seen(before, i) in open_states
        }
        expected = {}
        for task_id in adversary.cancels | closed:
            state = self.seen(before, task_id)
            if state is State.QUEUED:
                expected[task_id] = (State.CANCELLED, True)
            elif state is State.RUNNING:
                expected[task_id] = (State.RUNNING, True)
            else:
                expected[task_id] = before[task_id]
        for task_id in (adversary.retried | adversary.new.keys()) - adversary.cancels - closed:
            expected[task_id] = (State.QUEUED, False)
        if commit:
            await adversary.cm.__aexit__(None, None, None)
        else:
            await adversary.cm.__aexit__(_Undo, _Undo(), None)
        self.adversary, after = None, await self.committed()
        runs = await self.runs()
        if commit:
            self.jobs.update(adversary.new)
            assert {i: after[i] for i in expected} == expected
            assert {i: after[i] for i in before.keys() - expected.keys()} == {
                i: before[i] for i in before.keys() - expected.keys()
            }
            assert all(runs[key][1] for key in adversary.closed)
        else:
            assert not adversary.new.keys() & after.keys()
            assert {i: after[i] for i in before} == before
        await self.check_events()

    # ------------------------------------------------------------------ the others

    async def claim(self) -> None:
        count = self.rnd.choice([1, 2, 4])
        claim = await asyncio.wait_for(
            self.client.store.claim(self.conn, ["limited"], "w", 60, count, token=CLAIM_TOKEN), 2
        )
        self.running.update({row.id: row for row in claim.tasks})
        cur = await self.conn.execute(
            "SELECT limit_key, count(*) FROM fronta.tasks WHERE state = 'running'"
            " AND limit_key IS NOT NULL GROUP BY limit_key"
        )
        assert all(n <= 1 for _, n in await cur.fetchall())

    async def settle(self) -> None:
        if self.running:
            row = self.running.pop(self.rnd.choice(sorted(self.running)))
            outcome = self.rnd.choice(
                ["succeed", "succeed", "release", Reason.SHUTDOWN, Reason.NON_RETRYABLE]
            )
            assert await asyncio.wait_for(settle(self.client, self.conn, row, outcome), 2)

    async def renew(self) -> None:
        leases = [(i, CLAIM_TOKEN) for i in self.running]
        renewed = await asyncio.wait_for(self.client.store.renew(self.conn, leases, 60), 2)
        states = await self.committed()
        assert renewed == {lease: states[lease[0]][1] for lease in leases}

    async def cancel(self) -> None:
        states = await self.committed()
        live = [i for i in self.jobs if states[i][0] in (State.QUEUED, State.RUNNING)]
        if live:
            task_id = self.rnd.choice(live)
            ended = State.CANCELLED if states[task_id][0] is State.QUEUED else State.RUNNING
            assert await asyncio.wait_for(self.client.cancel(task_id), 2) is ended

    async def cancel_run(self) -> None:
        runs = await self.runs()
        touched = self.adversary.touched if self.adversary else set()
        free = [key for key, (_, closed) in runs.items() if not closed and key not in touched]
        if free:
            await asyncio.wait_for(self.client.cancel_run(runs[self.rnd.choice(free)][0]), 2)
            await self.check_events()

    async def check_events(self) -> None:
        """An open run has one event for each ended task; a closed run has none."""
        if self.adversary and not self.postgres:
            return
        cur = await self.conn.execute(
            "SELECT r.key, t.id, t.state, r.cancelled_at IS NOT NULL,"
            " EXISTS (SELECT 1 FROM fronta.run_events e WHERE e.task_id = t.id)"
            " FROM fronta.tasks t JOIN fronta.runs r ON r.id = t.run_id"
        )
        for key, task_id, state, closed, told in await cur.fetchall():
            ended = state not in ("queued", "running")
            assert bool(told) == (ended and not closed), (key, task_id, state, closed)

    async def drain(self) -> None:
        """Nothing is lost: all live tasks end, parked ones too."""
        for _ in range(200):
            for row in self.running.values():
                await settle(self.client, self.conn, row, "succeed")
            self.running.clear()
            await self.claim()
            if not self.running:
                break
        states = await self.committed()
        assert all(state not in (State.QUEUED, State.RUNNING) for state, _ in states.values())


@pytest.mark.parametrize("seed", range(3))
async def test_open_transactions_keep_their_promises(client, conn, seed):
    await client.store.publish_types(conn, [_limited.spec])
    await client.set_limit("x", running_per_key=1)
    postgres = not client.settings.dsn.startswith("sqlite")
    model = _Model(client, conn, random.Random(seed), postgres)  # noqa: S311  # reproducible
    others = [model.claim] * 4 + [model.settle] * 4 + [model.renew, model.cancel] * 2
    for _ in range(200):
        if model.rnd.random() < 0.02:
            await model.cancel_run()
        if model.adversary is None and model.rnd.random() < 0.4:
            await model.begin()
        if model.adversary is not None and model.postgres:
            choice = model.rnd.random()
            if choice < 0.4:
                await model.act()
            elif choice < 0.5:
                await model.end()
            else:
                await model.rnd.choice(others)()
        elif model.adversary is not None:
            for _ in range(model.rnd.randint(1, 4)):
                await model.act()
            await model.end()
        else:
            await model.rnd.choice(others)()
    if model.adversary is not None:
        await model.end()
    await model.drain()
    await model.check_events()
