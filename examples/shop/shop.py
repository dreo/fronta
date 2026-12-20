"""A web shop: each order is paid, reserved and invoiced at the same time, then shipped.

A large order also waits until a person approves it. The customer gets a mail at the end.

    export FRONTA_DSN=postgresql://user:password@localhost/shop
    python shop.py setup                     # once for each deployment
    uvicorn payments:app --port 9000         # the (fake) service of another company
    uvicorn shop:web --port 8080
    fronta worker shop:worker                # as many as you like
    python shop.py mails

Maintenance of the payment service: `fronta pause --tag payments`, later `fronta resume --tag
payments`. The tests need no server: `tests/test_example_shop.py`.
"""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, NoReturn

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

import fronta

LARGE = 50_000  # cents
client = fronta.Client()


# ---------------------------------------------------------------- the data of the application


class Base(DeclarativeBase): ...


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(primary_key=True)
    cart: Mapped[str] = mapped_column(unique=True)  # two clicks on "buy" are one order
    email: Mapped[str]
    item: Mapped[str]
    cents: Mapped[int]
    card: Mapped[str]
    reserved: Mapped[bool] = mapped_column(default=False)
    status: Mapped[str] = mapped_column(default="open")


class Stock(Base):
    __tablename__ = "stock"
    item: Mapped[str] = mapped_column(primary_key=True)
    left: Mapped[int]


@dataclass
class Resources:
    db: async_sessionmaker[AsyncSession]
    payments: httpx.AsyncClient


def payment_service() -> httpx.AsyncClient:
    url = os.environ.get("PAYMENTS_URL", "http://localhost:9000")
    return httpx.AsyncClient(base_url=url, timeout=10)


@asynccontextmanager
async def resources(_: object = None) -> AsyncIterator[Resources]:
    """For the handlers (`ctx.state`) and for the web application. One database for all."""
    scheme, rest = os.environ["FRONTA_DSN"].split(":", 1)
    driver = {"postgresql": "postgresql+psycopg", "sqlite": "sqlite+aiosqlite"}[scheme]
    engine = create_async_engine(f"{driver}:{rest}")
    async with payment_service() as payments:
        yield Resources(async_sessionmaker(engine, expire_on_commit=False), payments)
    await engine.dispose()


# ---------------------------------------------------------------- the tasks


class Job(BaseModel):
    order: int


class Mail(BaseModel):
    to: str
    text: str


type Ctx = fronta.Context[Resources]


@fronta.task("pay", input=Job, limit="payments", tags=["payments"])
async def pay(ctx: Ctx, job: Job) -> dict[str, str]:
    async with ctx.state.db() as db:
        order = await db.get_one(Order, job.order)
    answer = await ctx.state.payments.post(
        "/charges",
        json={"cents": order.cents, "card": order.card},
        headers={"Idempotency-Key": f"order-{order.id}"},  # a second start does not charge again
    )
    if answer.status_code == httpx.codes.PAYMENT_REQUIRED:
        raise fronta.NonRetryableError(answer.json()["detail"])
    return answer.raise_for_status().json()


@fronta.task("reserve", input=Job)
async def reserve(ctx: Ctx, job: Job) -> None:
    async with ctx.state.db.begin() as db:
        first = update(Order).where(Order.id == job.order, ~Order.reserved).values(reserved=True)
        item = await db.scalar(first.returning(Order.item))
        if item is None:
            return  # an earlier start of this task did it
        take = update(Stock).where(Stock.item == item, Stock.left > 0).values(left=Stock.left - 1)
        if not (await db.execute(take)).rowcount:
            raise fronta.NonRetryableError(f"{item} is sold out")


@fronta.task("invoice", input=Job)
async def invoice(ctx: Ctx, job: Job) -> dict[str, str]:
    ctx.log.info("the PDF for order %d", job.order)
    return {"file": f"invoice-{job.order}.pdf"}


@fronta.task("ship", input=Job)
async def ship(ctx: Ctx, job: Job) -> None:
    async with ctx.state.db.begin() as db:
        await db.execute(update(Order).where(Order.id == job.order).values(status="shipped"))


@fronta.task("undo", input=Job, limit="payments", tags=["payments"])
async def undo(ctx: Ctx, job: Job) -> None:
    (await ctx.state.payments.delete(f"/charges/order-{job.order}")).raise_for_status()
    async with ctx.state.db.begin() as db:
        mine = update(Order).where(Order.id == job.order, Order.status == "open")
        item = await db.scalar(mine.values(status="cancelled").returning(Order.item))
        back = update(Order).where(Order.id == job.order, Order.reserved).values(reserved=False)
        if item and (await db.execute(back)).rowcount:
            await db.execute(update(Stock).where(Stock.item == item).values(left=Stock.left + 1))


@fronta.task("mail", input=Mail)
async def mail(ctx: Ctx, job: Mail) -> None:
    ctx.log.info("mail to %s: %s", job.to, job.text)


# ---------------------------------------------------------------- the workflow


class OrderFlow:
    """Wait for three tasks and perhaps for a person. Then ship the order, or undo it."""

    async def start(self, run: fronta.Run, order: Order) -> None:
        steps = ["pay", "reserve", "invoice"] + ["approval"] * (order.cents > LARGE)
        run.state.update(order=order.id, waits_for=steps, failed=None)
        for task in (pay, reserve, invoice):
            await run.enqueue(task, Job(order=order.id), retries=3)

    async def on_events(self, run: fronta.Run, events: list[fronta.RunEvent]) -> None:
        for event in events:
            if event.state == "failed" and event.reason != "non_retryable":
                await run.retry(event, delay=30)  # each task here can start twice without harm
            elif event.type in run.state["waits_for"]:
                error = event.error["message"] if event.error else event.reason
                await self.done(run, event.type, error)  # a success has no error and no reason

    async def done(self, run: fronta.Run, step: str, error: str | None = None) -> None:
        """A task ended, or a person decided."""
        state = run.state
        state["waits_for"].remove(step)
        state["failed"] = state["failed"] or error
        if state["failed"] and state["waits_for"] == ["approval"]:
            state["waits_for"] = []
        if not state["waits_for"]:
            await run.enqueue(
                undo if state["failed"] else ship, Job(order=state["order"]), retries=3
            )


flow = OrderFlow()
TASKS: list[fronta.TaskDefinition[Any, Any]] = [pay, reserve, invoice, ship, undo, mail]
worker = fronta.Worker(client, TASKS, workflows=[flow], lifespan=resources)


# ---------------------------------------------------------------- the web application


class NewOrder(BaseModel):
    cart: str
    email: str
    item: str
    cents: int
    card: str


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with client, resources() as app.state.shop:
        yield


web = FastAPI(lifespan=lifespan)


@web.post("/orders")
async def buy(new: NewOrder) -> dict[str, int]:
    order = Order(**new.model_dump())
    try:
        async with web.state.shop.db.begin() as db:
            db.add(order)
            await db.flush()
            raw = await (await db.connection()).get_raw_connection()
            async with client.bind(raw.driver_connection).run(flow, str(order.id)) as run:
                await flow.start(run, order)
    except IntegrityError:  # the second click: the order and its tasks are there already
        async with web.state.shop.db() as db:
            return {"order": await db.scalar(select(Order.id).where(Order.cart == new.cart))}
    return {"order": order.id}


@web.get("/orders/{order}")
async def look(order: int) -> dict[str, Any]:
    async with web.state.shop.db() as db:
        found = await db.get(Order, order) or _not_found()
    (run,) = await client.list_runs(workflow="OrderFlow", id=str(order))
    return {"status": found.status} | {k: run.state[k] for k in ("waits_for", "failed")}


@web.post("/orders/{order}/approval")
async def approve(order: int, *, ok: bool) -> None:
    async with client.run(flow, str(order)) as run:
        if "approval" not in run.state.get("waits_for", []):
            raise HTTPException(409, "this order does not wait for an approval")
        await flow.done(run, "approval", None if ok else "we cannot accept this order")


@web.post("/orders/{order}/mail")
async def mail_again(order: int) -> dict[str, int]:
    async with web.state.shop.db() as db:
        found = await db.get(Order, order) or _not_found()
    job = Mail(to=found.email, text=f"your order {order} is {found.status}")
    soon = datetime.now(UTC) + timedelta(seconds=10)  # until then, each more click is the same mail
    return {"task": await client.enqueue(mail, job, key=f"order-{order}", run_at=soon)}


def _not_found() -> NoReturn:
    raise HTTPException(404, "no such order")


# ---------------------------------------------------------------- two more programs


async def mails() -> None:
    """One mail after the end of each order. A supervisor starts this again after an error."""
    ends = client.subscribe("mails", types=["ship", "undo"], states=["succeeded"], backfill=True)
    async with client, resources() as shop, ends as feed:
        async for batch in feed:
            for event in batch.events:
                ended = await client.get_task(event.id)
                async with shop.db() as db:
                    order = await db.get_one(Order, ended.input["order"])
                text = f"your order {order.id} is {order.status}"
                await batch.enqueue(mail, Mail(to=order.email, text=text))
            await batch.ack()  # the mails commit together with it


async def setup() -> None:
    async with client, resources() as shop:
        await client.init()
        await client.set_limit("payments", rate=40, running=20)
        async with shop.db.begin() as db:
            await (await db.connection()).run_sync(Base.metadata.create_all)
            if await db.get(Stock, "book") is None:
                db.add_all([Stock(item="book", left=1_000_000), Stock(item="lamp", left=1)])


if __name__ == "__main__":
    asyncio.run({"setup": setup, "mails": mails}[sys.argv[1]]())
