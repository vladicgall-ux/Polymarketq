import asyncio
import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, research15 as r15
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def event(asset="ETH", start=1800, closed=False, prices=(.6, .4)):
    slug = r15.slug_for(asset, start)
    return [{"slug": slug, "markets": [{"slug": slug, "outcomes": '["Down","Up"]',
             "clobTokenIds": '["1","2"]', "outcomePrices": list(prices), "closed": closed,
             "feesEnabled": True, "feeSchedule": {"rate": .05, "exponent": 1},
             "resolutionSource": f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"}]}]


def frame(ms):
    book = {"stamp_ms": ms-100, "asks": [[.5, 20]], "bids": []}
    return {"received_ms": ms, "books": {s: dict(book) for s in ("up", "down")}}


def test_validates_market_rules_token_order_and_only_final_prices():
    rows = event()
    meta = r15.metadata(rows, "ETH", 1800)
    assert meta["tokens"] == {"up": "2", "down": "1"}
    assert meta["fee"] == (.05, 1.) and meta["winner"] is None
    assert r15.metadata(event(closed=True, prices=(1, 0)), "ETH", 1800)["winner"] == "down"
    assert r15.metadata(event(closed=True, prices=(.999, .001)), "ETH", 1800)["winner"] is None
    rows[0]["markets"][0]["resolutionSource"] = "https://data.chain.link/streams/eth-usd"
    assert r15.metadata(rows, "ETH", 1800) is None
    assert r15.metadata(event(), "BTC", 1800) is None


def test_ready_requires_known_fee_fresh_book_and_delay():
    first = frame(1850000)
    second = frame(1855200)
    assert r15.pair_ready(first, second, (.05, 1))
    assert not r15.pair_ready(first, second, None)
    assert not r15.pair_ready(first, frame(1854900), (.05, 1))
    assert not r15.pair_ready(first, frame(1862100), (.05, 1))
    second["books"]["up"]["stamp_ms"] = 1854999
    assert not r15.pair_ready(first, second, (.05, 1))


def test_isolated_persistent_store_dedups_and_keeps_outcome_observation_time(tmp_path):
    main = tmp_path/"gallyam.sqlite3"
    db = DB(main, 300)
    db.pause(True)
    store = r15.Research15(main)
    assert store.path != main
    store.setup()
    before = main.read_bytes()
    meta = r15.metadata(event(), "ETH", 1800)
    first, second = frame(1850000), frame(1855200)
    for _ in range(2):
        store.save("ETH", 1800, 30, meta, first, second)
    restored = r15.Research15(main)
    assert restored.pending(2699) == []
    assert restored.pending(2700) == [("ETH", 1800)]
    restored.update_result("ETH", 1800, "up", 2699)
    restored.update_result("ETH", 1800, None, 2700)
    assert restored.pending(2759) == []
    restored.update_result("ETH", 1800, "up", 2760)
    restored.update_result("ETH", 1800, "down", 2820)
    with sqlite3.connect(restored.path) as c:
        assert c.execute("SELECT winner, known_ts FROM markets").fetchall() == [("up", 2760)]
        assert json.loads(c.execute("SELECT payload FROM snapshots").fetchone()[0])["after"] == second
    assert "ETH · 24 ч: рынков 1, исходов 1, замеров 1, пригодных пар 1" in restored.report(2820)
    assert before == main.read_bytes() and db.state()["paused"]
    assert restored.pending(1801+r15.KEEP) == []
    assert "ETH · 24 ч: рынков 0" in restored.report(1801+r15.KEEP)


def test_sampling_saves_first_snapshot_when_second_request_fails(tmp_path, monkeypatch):
    async def run():
        store = r15.Research15(tmp_path/"main.sqlite3")
        store.setup()
        store.get_meta = AsyncMock(return_value=r15.metadata(event(), "ETH", 1800))
        store.frame = AsyncMock(side_effect=[frame(1850000), TimeoutError()])
        monkeypatch.setattr(r15.time, "time", lambda: 1855)
        monkeypatch.setattr(r15.asyncio, "sleep", AsyncMock())
        await store.sample(None, "ETH", 1850)
        assert store.errors["ETH"] == "TimeoutError"
        assert "ETH · 24 ч: рынков 1, исходов 0, замеров 1, пригодных пар 0" in store.report(1855)
    asyncio.run(run())


def test_reads_only_book_and_rejects_wrong_token(tmp_path):
    async def run():
        store = r15.Research15(tmp_path/"main.sqlite3")
        meta = r15.metadata(event(), "ETH", 1800)
        response = SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"asset_id": "wrong"})
        client = SimpleNamespace(get=AsyncMock(return_value=response))
        with pytest.raises(ValueError, match="unexpected book token"):
            await store.frame(client, "ETH", meta)
        assert all(a.args == (r15.CLOB+"/book",) for a in client.get.await_args_list)
    asyncio.run(run())


def test_telegram_status_returns_separate_summary(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path/"main.sqlite3", 300)
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.research15 = r15.Research15(db.path, enabled=False)
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "paper15_report")
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            await handler(msg)
            assert "15-минутные рынки · сбор выключен" in msg.answer.call_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())


def test_chainlink_research_tick_rejects_missing_stale_and_future():
    from app.chainlink_feed import ChainlinkFeed

    feed = ChainlinkFeed({}, "")
    assert feed.research_snapshot("ETH", 1800, 2100) == {"opening": None, "decision": None}
    feed.opening["ETH", 1800] = (1801, 2000)
    feed.latest["ETH"] = (2096, 2010)
    assert feed.research_snapshot("ETH", 1800, 2100) == {
        "opening": (1801, 2000), "decision": (2096, 2010)}
    assert feed.research_snapshot("ETH", 1800, 2095)["decision"] is None
    assert feed.research_snapshot("ETH", 1800, 2102)["decision"] is None
    assert feed.research_snapshot("ETH", 900, 2100)["opening"] is None


def test_research_report_counts_chainlink_coverage_without_backfill(tmp_path, monkeypatch):
    async def run():
        def tick(asset, start, stamp):
            assert (asset, start, stamp) == ("ETH", 1800, 2100)
            return {"opening": (1801, 2000), "decision": (2099, 2010)}

        store = r15.Research15(tmp_path/"main.sqlite3", chainlink_tick=tick)
        store.setup()
        meta = r15.metadata(event(), "ETH", 1800)
        store.get_meta = AsyncMock(return_value=meta)
        store.frame = AsyncMock(side_effect=[frame(2100000), frame(2105200)])
        monkeypatch.setattr(r15.time, "time", lambda: 2105)
        monkeypatch.setattr(r15.asyncio, "sleep", AsyncMock())
        store.save("ETH", 900, 20, meta, frame(1200000), frame(1205200))
        await store.sample(None, "ETH", 2100)
        store.update_result("ETH", 1800, "up", 2701)
        result = store.report(2701)
        assert "старт 1/1, на отметке 5 минут 1/1, обе цены 1/1" in result
        assert "с исходом, комиссией и парой стаканов: 1" in result
        assert not (tmp_path/"main.sqlite3").exists()
    asyncio.run(run())


def test_binance_reserve_uses_exchange_trade_time_and_respects_rate_limit(tmp_path, monkeypatch):
    import httpx

    async def run():
        store = r15.Research15(tmp_path/"main.sqlite3")
        now = 2200.
        monkeypatch.setattr(r15.time,"time",lambda: now)
        calls = []

        def response(request):
            calls.append(request)
            if len(calls) == 1:
                return httpx.Response(200,json=[{"T":2199700,"p":"2000.01"}])
            if len(calls) == 2:
                return httpx.Response(200,json=[{"T":2196900,"p":"2000.01"}])
            return httpx.Response(429,headers={"Retry-After":"90"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            tick, status = await store.impulse_spot_backup(client,"ETH")
            assert status == "fresh"
            assert tick["transport"] == "REST" and tick["ts"] == 2199.7
            assert calls[0].url.params == httpx.QueryParams("symbol=ETHUSDT&limit=1")
            assert await store.impulse_spot_backup(client,"ETH") == (None, "stale")
            assert await store.impulse_spot_backup(client,"ETH") == (None, "rate_limit")
            assert await store.impulse_spot_backup(client,"ETH") == (None, "backoff")
            assert len(calls) == 3 and store.binance_rest_retry_after == 2290.
    asyncio.run(run())


def test_binance_reserve_is_saved_separately_and_status_counts_it(tmp_path, monkeypatch):
    async def run():
        store = r15.Research15(tmp_path/"main.sqlite3")
        store.setup()
        store.get_meta = AsyncMock(return_value=r15.metadata(event(), "ETH", 1800))
        first = frame(2221000)
        first["reference_spot"] = None
        store.frame = AsyncMock(side_effect=[first,frame(2226100)])
        store.impulse_spot_backup = AsyncMock(return_value=({
            "source":"Binance aggTrade","transport":"REST","ts":2220.5,"price":2000.01}, "fresh"))
        monkeypatch.setattr(r15.time,"time",lambda: 2221.)
        monkeypatch.setattr(r15.asyncio,"sleep",AsyncMock())
        await store.sample(None,"ETH",2220)
        assert first["reference_spot"] is None
        assert first["impulse_spot_backup"]["ts"] == 2220.5
        assert "WebSocket 0, резерв REST 1, без свежей цены 0" in store.report(2230)
        assert "Запросов REST с новым учётом: 1." in store.report(2230)
    asyncio.run(run())


def test_binance_ws_can_expire_during_book_read_without_rest_request(tmp_path, monkeypatch):
    import httpx

    async def run():
        now = 2220.
        store = r15.Research15(tmp_path/"main.sqlite3", spot_tick=lambda _: (2218.2, 2000.))
        store.setup()
        store.get_meta = AsyncMock(return_value=r15.metadata(event(), "ETH", 1800))
        store.impulse_spot_backup = AsyncMock()
        monkeypatch.setattr(r15.time, "time", lambda: now)
        monkeypatch.setattr(r15.asyncio, "sleep", AsyncMock())

        def response(request):
            nonlocal now
            token = request.url.params["token_id"]
            now = max(now, 2220.35)
            return httpx.Response(200, json={"asset_id":token, "bids":[], "asks":[]})

        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            await store.sample(client,"ETH",2220)
        store.impulse_spot_backup.assert_not_awaited()
        result = store.report(2230)
        assert "Запросов REST с новым учётом: 0." in result
        assert "WS устарел при чтении стакана: 1" in result

    asyncio.run(run())


def test_binance_rest_timeout_is_distinct_from_stale_response(tmp_path):
    import httpx

    async def run():
        store = r15.Research15(tmp_path/"main.sqlite3")

        def response(request):
            raise httpx.ReadTimeout("read timed out", request=request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            assert await store.impulse_spot_backup(client,"ETH") == (None, "timeout")

    asyncio.run(run())
