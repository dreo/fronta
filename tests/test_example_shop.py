"""The whole shop of `examples/shop` on SQLite, in one process and without a server."""

import asyncio

import httpx
import pytest

import fronta
from examples.shop import payments, shop

BOOK = {"email": "a@example.com", "item": "book", "cents": 1_500, "card": "good"}


@pytest.fixture
async def web(tmp_path, monkeypatch):
    monkeypatch.setenv("FRONTA_DSN", f"sqlite:///{tmp_path}/shop.db")
    monkeypatch.setenv("FRONTA_BACKOFF_S", "0")
    monkeypatch.setattr(shop, "client", fronta.Client())
    monkeypatch.setattr(shop, "payment_service", lambda: _web_client(payments.app))
    payments.db.execute("DELETE FROM charges")
    await shop.setup()
    async with shop.lifespan(shop.web), _web_client(shop.web) as web:
        yield web


def _web_client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test")


async def work():
    """Like `fronta worker`, until nothing is left to do."""
    worker = fronta.Worker(shop.client, shop.TASKS, workflows=[shop.flow], lifespan=shop.resources)
    await worker.run(until_idle=True)


async def buy(web, **changes):
    answer = await web.post("/orders", json=BOOK | {"cart": "1"} | changes)
    return answer.raise_for_status().json()["order"]


def charges():
    return [key for (key,) in payments.db.execute("SELECT key FROM charges")]


async def test_an_order_is_paid_once_and_shipped(web):
    first, second = await asyncio.gather(buy(web), buy(web))  # a double click
    assert first == second
    await work()
    assert (await web.get(f"/orders/{first}")).json()["status"] == "shipped"
    assert charges() == [f"order-{first}"]


@pytest.mark.parametrize(("ok", "status"), [("true", "shipped"), ("false", "cancelled")])
async def test_a_large_order_waits_for_a_person(web, ok, status):
    order = await buy(web, cents=90_000)
    await work()
    assert (await web.get(f"/orders/{order}")).json()["waits_for"] == ["approval"]
    await web.post(f"/orders/{order}/approval", params={"ok": ok})
    assert (await web.post(f"/orders/{order}/approval", params={"ok": ok})).is_client_error
    await work()
    assert (await web.get(f"/orders/{order}")).json()["status"] == status
    assert bool(charges()) == (status == "shipped")


async def test_a_lamp_that_is_sold_out_gives_the_money_back(web):
    orders = [await buy(web, cart=cart, item="lamp") for cart in ("1", "2")]
    await work()
    found = [(await web.get(f"/orders/{order}")).json() for order in orders]
    assert sorted(f["status"] for f in found) == ["cancelled", "shipped"]
    assert "lamp is sold out" in [f["failed"] for f in found]
    assert len(charges()) == 1


async def test_maintenance_of_the_payment_service(web):
    """As `fronta pause --tag payments` and `fronta resume --tag payments`."""
    await shop.client.pause(tag="payments")
    order = await buy(web)
    with pytest.raises(fronta.ConfigurationError, match="pay"):  # it would wait for ever
        await work()
    assert (await web.get(f"/orders/{order}")).json()["waits_for"] == ["pay"]
    await shop.client.resume(tag="payments")
    await work()
    assert charges() == [f"order-{order}"]


async def test_each_customer_gets_one_mail(web):
    orders = [await buy(web, cart=cart, card=cart) for cart in ("good", "stolen")]
    consumer = asyncio.create_task(shop.mails())
    await work()
    async with asyncio.timeout(10):
        while len(mails := await shop.client.list_tasks(type="mail")) < len(orders):
            await asyncio.sleep(0.02)
    consumer.cancel()
    texts = {(await shop.client.get_task(m.id)).input["text"] for m in mails}
    assert texts == {f"your order {orders[0]} is shipped", f"your order {orders[1]} is cancelled"}


async def test_two_clicks_on_mail_again_are_one_mail(web):
    order = await buy(web)
    first, second = [(await web.post(f"/orders/{order}/mail")).json() for _ in range(2)]
    assert first == second
