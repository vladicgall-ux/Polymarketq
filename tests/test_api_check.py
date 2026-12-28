import asyncio
import time
from types import SimpleNamespace

import httpx
import pytest
from aiogram.types import Message, Update

from app import api_check, config
from app.api_check import ApiCheck
from app.bot import COMMANDS, TelegramUI
from app.db import DB
from app.main import Runtime
from app.settings import Settings


def public(request):
    assert request.method == "GET" and not request.content
    assert request.url.scheme == "https"
    assert not any(h.startswith(("authorization", "poly_", "cookie")) for h in request.headers)
    url = request.url
    if str(url) == api_check.GEO:
        return httpx.Response(200, json={"country": "NL", "blocked": False, "ip": "192.0.2.1"})
    if url.host == "gamma-api.polymarket.com" and url.path == "/events":
        slug = url.params["slug"]
        tokens = ["11", "12"] if slug.startswith("btc-") else ["21", "22"]
        market = dict(active=True, closed=False, archived=False, acceptingOrders=True,
                      enableOrderBook=True, outcomes=["Down", "Up"], version="v2", positionIds=tokens)
        return httpx.Response(200, json=[dict(slug=slug, markets=[market])])
    assert url.host == "clob.polymarket.com"
    if url.path == "/time":
        return httpx.Response(200, json=int(time.time()))
    assert url.path == "/book"
    token = url.params["token_id"]
    assert token in ("11", "12", "21", "22")
    age = 5100 if token == "11" else 10
    return httpx.Response(200, json=dict(asset_id=token, timestamp=str(int(time.time()*1000)-age),
                                        bids=[dict(price="0.4", size="5")], asks=[dict(price="0.5", size="6")]))


@pytest.mark.parametrize("reply,expected", [
    (httpx.Response(200, json=dict(blocked=True, country="NL")), "NL · blocked=true"),
    (httpx.Response(200, json=dict(blocked="false", country="NL")), "статус неизвестен"),
    (httpx.Response(200, json=dict(blocked=False, country="192.0.2.1")), "статус неизвестен"),
    (httpx.Response(200, json=dict(country="NL")), "статус неизвестен"),
    (httpx.Response(200, text="<html>192.0.2.1</html>"), "некорректный ответ"),
    (httpx.Response(403, text="192.0.2.1"), "статус неизвестен · HTTP 403"),
    (httpx.Response(302, headers={"location": "https://example.org"}), "статус неизвестен · HTTP 302"),
])
def test_geo_failure_never_grants_access(reply, expected):
    def respond(request):
        return reply if str(request.url) == api_check.GEO else public(request)
    result = asyncio.run(ApiCheck(httpx.MockTransport(respond)).report())
    assert expected in result and "blocked=false" not in result and "192.0.2.1" not in result
    assert result.count("CLOB Up") == 2


def test_independent_failures(monkeypatch):
    async def respond(request):
        if request.url.path == "/time":
            raise httpx.ConnectError("192.0.2.1")
        if request.url.params.get("slug", "").startswith("eth-"):
            return httpx.Response(429)
        if request.url.params.get("token_id") == "11":
            await asyncio.sleep(10)
        if request.url.params.get("token_id") == "12":
            return httpx.Response(200, json={"asset_id": "11"})
        return public(request)

    monkeypatch.setattr(api_check, "TIMEOUT", .05)
    result = asyncio.run(ApiCheck(httpx.MockTransport(respond)).report())
    assert "CLOB /time · ошибка сети" in result and "192.0.2.1" not in result
    assert "ETH 5m · Gamma · HTTP 429" in result and "стаканы пропущены" in result
    assert "CLOB Down · таймаут" in result and "стакан не подтверждён" in result
    assert "NL · blocked=false" in result


def test_empty_book_and_invalid_market():
    def respond(request):
        if request.url.params.get("slug", "").startswith("eth-"):
            return httpx.Response(200, json=[{"slug": "some-other-market"}])
        if request.url.path == "/book":
            token = request.url.params["token_id"]
            data = public(request).json()
            if token == "11":
                data["asks"] = []
            else:
                data["timestamp"] = False
            return httpx.Response(200, json=data)
        return public(request)

    result = asyncio.run(ApiCheck(httpx.MockTransport(respond)).report())
    assert "нет корректной пары bid/ask" in result and "нет корректной метки времени" in result
    assert "рынок не подтверждён" in result and result.count("CLOB Up") == 1


def test_dispatch_private_owner_only_and_cooldown(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "123456:test-only")
    monkeypatch.setattr(config, "ADMIN_ID", 123)
    db = DB(tmp_path / "test.db", 300)
    requests, replies = [], []

    def respond(request):
        requests.append(request)
        return public(request)

    async def answer(self, text, **kwargs):
        replies.append(text)

    monkeypatch.setattr(Message, "answer", answer)

    async def run():
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.api_check = ApiCheck(httpx.MockTransport(respond))
        ui.market_data = SimpleNamespace(sequence_health=lambda: dict(tracked=2, unsequenced=1, awaiting=1, pending=0))
        state = db.state()

        async def send(uid=123, chat="private", bot=False, text="/apicheck"):
            msg = {"date": 1, "message_id": 1, "text": text, "chat": {"type": chat, "id": uid},
                   "from": {"id": uid, "is_bot": bot, "first_name": "Test"}}
            await ui.dp.feed_update(ui.bot, Update.model_validate({"update_id": 1, "message": msg}))

        try:
            await send(uid=456)
            await send(chat="group")
            await send(bot=True)
            assert not requests and not replies
            await asyncio.gather(send(), send())
            assert len(requests) == 8 and len(replies) == 2
            report = next(r for r in replies if "Polymarket" in r)
            assert any("30 секунд" in r for r in replies)
            assert "NL · blocked=false" in report and "192.0.2.1" not in report
            assert "WebSocket · снимков 3" in report and "ордеров не проверялись" in report
            assert report.count("устарел") == 1
            assert "CLOB Down" in next(line for line in report.splitlines() if "устарел" in line)
            assert db.state() == state
            replies.clear()
            await send(text="/help")
            assert all(len(s.encode("utf-16-le")) <= 8192 for s in replies)
            assert "/apicheck" in "".join(replies) and len(COMMANDS) <= 100
        finally:
            await ui.bot.session.close()

    asyncio.run(run())
