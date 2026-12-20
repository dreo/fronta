"""The payment service of another company, as a fake: slow, strict and not always there.

It permits 50 calls per second. A charge has an `Idempotency-Key`: the same key charges once.
"""

import asyncio
import os
import random
import sqlite3
import time

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

CALLS_PER_SECOND = 50

app = FastAPI()
db = sqlite3.connect(os.environ.get("PAYMENTS_DB", ":memory:"), check_same_thread=False)
db.execute(
    "CREATE TABLE IF NOT EXISTS charges (key TEXT PRIMARY KEY, cents INTEGER, calls INTEGER)"
)
calls: list[float] = []


class Charge(BaseModel):
    cents: int
    card: str


@app.post("/charges")
async def charge(new: Charge, idempotency_key: str = Header()) -> dict[str, str]:
    now = time.monotonic()
    calls[:] = [*(at for at in calls if at > now - 1), now]
    if len(calls) > CALLS_PER_SECOND:
        raise HTTPException(429, "too many calls")
    await asyncio.sleep(random.uniform(0.02, 0.2))  # noqa: S311
    if new.card == "stolen":
        raise HTTPException(402, "the bank refused the card")
    db.execute(
        "INSERT INTO charges VALUES (?, ?, 1) ON CONFLICT (key) DO UPDATE SET calls = calls + 1",
        (idempotency_key, new.cents),
    )
    db.commit()
    if random.random() < 0.05:  # noqa: PLR2004, S311
        raise HTTPException(503, "charged, but the answer got lost")
    return {"reference": f"charge-{idempotency_key}"}


@app.delete("/charges/{key}")
async def refund(key: str) -> dict[str, int]:
    deleted = db.execute("DELETE FROM charges WHERE key = ?", (key,)).rowcount
    db.commit()
    return {"refunded": deleted}
