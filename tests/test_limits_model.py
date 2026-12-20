"""Random operations against a model without parked tasks, locks and indexes.

With one claim at a time, a claim must start exactly the tasks that a simple walk over all waiting
tasks finds. So a task that stays parked, a wrong order or a wrong count shows itself at once.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field, replace
from datetime import timedelta
from itertools import count as counter
from typing import Any

import pytest

from fronta import Reason, State, task
from fronta.model import NewTask
from tests.conftest import CLAIM_TOKEN, settle
from tests.workers import In


async def _nothing(ctx, inp):
    del ctx, inp


@dataclass
class Waiting:
    id: int
    type: str
    key: str | None
    priority: int
    place: int
    row: Any = None
    started: int = 0


@dataclass
class Model:
    client: Any
    conn: Any
    rnd: random.Random
    specs: dict = field(default_factory=dict)
    limits: dict = field(default_factory=dict)  # name -> its numbers
    tokens: dict = field(default_factory=dict)  # one start per day: none comes back during the test
    changed: dict = field(default_factory=dict)  # limit or type -> the place of its last change
    paused: set = field(default_factory=set)
    queued: list = field(default_factory=list)
    running: list = field(default_factory=list)
    place: Any = field(default_factory=counter)

    def limit(self, task_type):
        return self.specs[task_type].limit_name

    def permits(self, one):
        name = self.limit(one.type)
        if one.type in self.paused or name is None:
            return one.type not in self.paused
        if name not in self.limits:
            return False
        numbers = self.limits[name]
        of_limit = [other.key for other in self.running if self.limit(other.type) == name]
        of_key = 0 if one.key is None else of_limit.count(one.key)
        return (
            len(of_limit) < numbers.get("running", math.inf)
            and of_key < numbers.get("running_per_key", math.inf)
            and ("rate" not in numbers or min(self.tokens[name], numbers["burst"]) >= 1)
        )

    def start(self, types, count):
        started = []
        for one in sorted(self.queued, key=lambda one: (-one.priority, one.place)):
            if len(started) < count and one.type in types and self.permits(one):
                started.append(one)
                self.queued.remove(one)
                self.running.append(one)
                one.started = next(self.place)
                name = self.limit(one.type)
                if name and "rate" in self.limits[name]:
                    self.tokens[name] = min(self.tokens[name], self.limits[name]["burst"]) - 1
        return started

    async def enqueue(self):
        for _ in range(self.rnd.randint(1, 12)):
            task_type, key = self.rnd.choice("aabbcd"), self.rnd.choice([None, "k", "k", "l", "m"])
            priority = self.rnd.choice([0, 0, 1, -5])
            new = NewTask(task_type, "{}", limit_key=key, priority=priority, retries=1000)
            task_id = await self.client.store.enqueue(self.conn, new)
            self.queued.append(Waiting(task_id, task_type, key, priority, next(self.place)))

    async def claim(self):
        types = self.rnd.sample("abcd", self.rnd.randint(1, 4))
        count = self.rnd.choice([1, 2, 5, 50])
        expected = self.start(types, count)
        rows, again = [], True
        while again and len(rows) < count:  # it locks at most `count` limits at once
            claim = await self.client.store.claim(
                self.conn, types, "w", 60, count - len(rows), token=CLAIM_TOKEN
            )
            rows, again = rows + claim.tasks, claim.again
        assert [row.id for row in rows] == [one.id for one in expected]
        for one, row in zip(expected, rows, strict=True):
            one.row = row

    async def stop(self):
        for one in self.rnd.sample(self.running, min(len(self.running), self.rnd.randint(1, 4))):
            outcome = self.rnd.choice(["succeed", Reason.SHUTDOWN, "release"])
            state = await settle(self.client, self.conn, one.row, outcome)
            self.running.remove(one)
            if outcome == "succeed":
                assert state is State.SUCCEEDED
                continue
            assert state is State.QUEUED
            self.queued.append(one)
            name = self.limit(one.type)
            if outcome is Reason.SHUTDOWN:
                one.place = next(self.place)
            elif "rate" in self.limits.get(name, ()) and one.started > max(
                self.changed[name], self.changed.get(one.type, 0)
            ):
                self.tokens[name] += 1
                await self.conn.execute(  # a token comes back without the time since its claim
                    "UPDATE fronta.limits SET empty_at = empty_at - interval '1 second'"
                )

    async def set_limit(self, name=None):
        name = name or self.rnd.choice("xy")
        numbers = {"running": 6, "running_per_key": 3, "burst": 9}
        numbers = {
            name: self.rnd.randint(1, most)
            for name, most in numbers.items()
            if self.rnd.random() < 0.5
        }
        if "burst" in numbers:
            numbers["rate"] = 1
        await self.client.set_limit(name, **numbers, per=timedelta(days=1))
        self.limits[name] = numbers
        self.changed[name] = next(self.place)
        self.tokens.setdefault(name, math.inf)

    async def move(self):
        name = self.rnd.choice("abc")
        limit = self.rnd.choice(["x", "x", "y", "y", None])
        if limit != self.limit(name):
            self.changed[name] = next(self.place)
        self.specs[name] = replace(self.specs[name], limit_name=limit)
        await self.client.store.publish_types(self.conn, [self.specs[name]])
        await self.client._return_parked()  # as the worker does after it

    async def pause(self):
        name = self.rnd.choice("abcd")
        await self.client.pause(task=name)
        self.paused.add(name)

    async def resume(self):
        for name in self.paused:
            await self.client.resume(task=name)
        self.paused.clear()

    async def cancel(self):
        if self.queued:
            one = self.rnd.choice(self.queued)
            self.queued.remove(one)
            assert await self.client.cancel(one.id) is State.CANCELLED
            await self.client._return_parked()  # a cancel leaves this to the reaper


@pytest.mark.parametrize("seed", range(4))
async def test_claims_start_what_a_simple_model_starts(client, conn, seed):
    model = Model(client, conn, random.Random(seed))  # noqa: S311  # a reproducible test
    for name, limit in {"a": "x", "b": "x", "c": "y", "d": None}.items():
        model.specs[name] = task(name, input=In, limit=limit)(_nothing).spec
    await client.store.publish_types(conn, list(model.specs.values()))
    await model.set_limit("x")
    await model.set_limit("y")
    often = [model.enqueue] * 4 + [model.claim] * 8 + [model.stop] * 6
    rare = [model.set_limit, model.set_limit, model.move, model.pause, model.resume, model.cancel]
    for _ in range(250):
        await model.rnd.choice(often + rare)()
