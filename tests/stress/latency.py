"""Measure chain, feed and cooperative cancellation latency on a disposable database."""

from __future__ import annotations

import asyncio
import time

import psycopg

from fronta import Client, Worker, task
from fronta.hints import Hints
from tests.conftest import running, running_all
from tests.stress.__main__ import percentiles
from tests.stress.worker import Input


async def sparse(worker, definition, finished):
    """Interleave 1,000 sparse tasks per path; both use the identical durable outcome SQL."""
    writer = worker._completions
    automatic = writer.complete
    durations = {"automatic": [], "direct": []}

    async def direct(outcome):
        return (await writer.write([outcome])).get(outcome.id)

    try:
        for _ in range(10):
            for mode, method in (("automatic", automatic), ("direct", direct)):
                writer.complete = method
                for _ in range(100):
                    finished.clear()
                    started = time.monotonic()
                    await worker.client.enqueue(definition, Input(n=9))
                    await asyncio.wait_for(finished.wait(), 5)
                    durations[mode].append(time.monotonic() - started)
    finally:
        writer.complete = automatic
    metrics = {name: percentiles(values) for name, values in durations.items()}
    metrics["median_added_ms"] = metrics["automatic"]["p50_ms"] - metrics["direct"]["p50_ms"]
    return metrics


async def idle_polling(definition, dsn):
    clients, count = [Client(dsn) for _ in range(8)], 0

    def counted(original):
        async def claim(*args):
            nonlocal count
            result = await original(*args)
            assert not result
            count += 1
            return result

        return claim

    for client in clients:
        client.store.claim = counted(client.store.claim)
    async with running_all([Worker(client, [definition]) for client in clients]):
        await asyncio.sleep(3)  # reach the one-second backoff ceiling
        count = 0
        start = time.monotonic()
        await asyncio.sleep(30)
        elapsed = time.monotonic() - start
        return {
            "workers": 8,
            "seconds": elapsed,
            "empty_claims": count,
            "claims_per_s": count / elapsed,
        }


async def measure(_conn, dsn, repetitions):  # noqa: PLR0915  # linear measurement procedure
    client = Client(dsn)
    completed, received, last_ids = {}, {}, set()
    completion, send = client.store.complete, Hints._send
    finished = asyncio.Event()
    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def complete(conn, outcomes):
        before = time.monotonic()
        result = await completion(conn, outcomes)
        after = time.monotonic()
        for task_id, _type, _state in result:
            completed[task_id] = (before, after)
            if task_id in last_ids:
                finished.set()
        return result

    @task("latency_chain", input=Input)
    async def chain(ctx, inp):
        if inp.n < 9:
            await ctx.client.enqueue(chain, Input(n=inp.n + 1))
        else:
            last_ids.add(ctx._attempt.row.id)

    @task("latency_cancel", input=Input)
    async def sleeper(_ctx, _inp):
        entered.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def broken_send(*_args, **_kwargs):
        raise psycopg.OperationalError("latency test: hints disconnected")

    async def consume(feed):
        async for batch in feed:
            stamp = time.monotonic()
            for event in batch.events:
                received[event.id] = stamp
            await batch.ack()

    worker = Worker(client, [chain, sleeper])
    chains, cancellations = {}, []
    client.store.complete = complete
    try:
        async with client, running(worker), client.subscribe("latency") as feed:
            consumer = asyncio.create_task(consume(feed))
            try:
                for broken in (False, True):
                    Hints._send = broken_send if broken else send
                    durations = []
                    for _ in range(int(repetitions)):
                        finished.clear()
                        started = time.monotonic()
                        await client.enqueue(chain, Input())
                        await asyncio.wait_for(finished.wait(), 10)
                        durations.append(time.monotonic() - started)
                    chains["broken_hints" if broken else "hints"] = percentiles(durations)
                    if not broken:
                        # Only connected-hint transitions enter the feed latency measurement.
                        async with asyncio.timeout(5):
                            while not completed.keys() <= received.keys():
                                await asyncio.sleep(0.001)
                        upper = [received[i] - start for i, (start, _) in completed.items()]
                        lower = [received[i] - end for i, (_, end) in completed.items()]
                        feed_bounds = {"upper": percentiles(upper), "lower": percentiles(lower)}
                Hints._send = send
                await asyncio.sleep(1)  # the last hints of the chains go out
                for _ in range(int(repetitions)):
                    entered.clear()
                    cancelled.clear()
                    task_id = await client.enqueue(sleeper, Input())
                    await asyncio.wait_for(entered.wait(), 5)
                    started = time.monotonic()
                    await client.cancel(task_id)
                    await asyncio.wait_for(cancelled.wait(), 5)
                    cancellations.append(time.monotonic() - started)
                sparse_metrics = await sparse(worker, chain, finished)
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
    finally:
        client.store.complete, Hints._send = completion, send
    result = {
        "chains": chains,
        "feed_commit_latency_bounds": feed_bounds,
        "cancel": percentiles(cancellations),
        "sparse": sparse_metrics,
        "idle_polling": await idle_polling(chain, dsn),
    }
    result["passed"] = (
        chains["hints"]["p50_ms"] < 100
        and chains["broken_hints"]["p50_ms"] < 1500
        and feed_bounds["upper"]["p50_ms"] < 20
        and result["cancel"]["max_ms"] < 50
        and sparse_metrics["median_added_ms"] < 1
        and result["idle_polling"]["claims_per_s"] <= 9
    )
    return result
