"""Проверки HTTP-контрактов без сети и токенов."""
import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from app.feeds import BINANCE_HOSTS, BinanceCandles, PriceFeed
from app.market_data import MarketData


class MarketSourcesTests(unittest.IsolatedAsyncioTestCase):
    async def test_event_cache_does_not_hide_resolution(self):
        slug = "btc-updown-5m-1800000000"
        requests = []

        def respond(request):
            requests.append(request)
            self.assertEqual(request.url.host, "gamma-api.polymarket.com")
            self.assertEqual(request.url.path, "/events")
            self.assertEqual(request.url.params["slug"], slug)
            resolved = len(requests) == 2
            return httpx.Response(200, json=[{
                "slug": slug,
                "markets": [{
                    "clobTokenIds": '["11", "22"]',
                    "outcomes": '["Up", "Down"]',
                    "closed": resolved,
                    "outcomePrices": '["0", "1"]' if resolved else '["0.4", "0.6"]',
                }],
            }])

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch("httpx.AsyncClient", return_value=client):
                data = MarketData()
            self.addAsyncCleanup(data.close)
            with patch("app.order_book_stream.OrderBookStream.run", new_callable=AsyncMock):
                event = await data.event(slug)
            self.assertEqual(event["tokens"], ["11", "22"])
            self.assertFalse(event["closed"])
            self.assertEqual(await data.event(slug), event)
            self.assertEqual(len(requests), 1)
            self.assertEqual(await data.resolve(slug), "Down")
            self.assertEqual(len(requests), 2)

    async def test_book_uses_outcome_token_and_sorts_valid_asks(self):
        def respond(request):
            self.assertEqual(request.url.host, "clob.polymarket.com")
            self.assertEqual(request.url.path, "/book")
            self.assertEqual(request.url.params["token_id"], "22")
            return httpx.Response(200, json={"asks": [
                {"price": "0.62", "size": "5"},
                {"price": "0.5", "size": "0"},
                {"price": "0.59", "size": "10"},
                {"price": "invalid", "size": "2"},
            ]})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch("httpx.AsyncClient", return_value=client):
                data = MarketData()
            self.assertEqual(await data.book_asks("22"), [(0.59, 10.0), (0.62, 5.0)])

    async def test_price_feed_falls_back_to_coinbase_and_caches(self):
        urls = []

        def respond(request):
            urls.append(str(request.url.copy_with(query=None)))
            if request.url.host != "api.exchange.coinbase.com":
                self.assertEqual(request.url.params["symbol"], "BTCUSDT")
                return httpx.Response(503)
            self.assertEqual(request.url.params["granularity"], "60")
            return httpx.Response(200, json=[
                [120, 99, 104, 100, 103, 1],
                [60, 98, 102, 99, 100, 1],
            ])

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            feed = PriceFeed(client, ttl=60)
            expected = [{"t": 60, "o": 99.0, "c": 100.0}, {"t": 120, "o": 100.0, "c": 103.0}]
            self.assertEqual(await feed.klines("BTC"), expected)
            self.assertEqual(await feed.klines("BTC"), expected)
        self.assertEqual(urls, [
            *(f"{host}/api/v3/klines" for host in BINANCE_HOSTS),
            "https://api.exchange.coinbase.com/products/BTC-USD/candles",
        ])


    async def test_stream_subscribes_updates_and_rotates_to_new_tokens(self):
        class Socket:
            def __init__(self):
                self.sent = asyncio.Queue()
                self.incoming = asyncio.Queue()

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                pass

            async def send(self, raw):
                await self.sent.put(json.loads(raw))

            async def recv(self):
                return await self.incoming.get()

        first, second = Socket(), Socket()
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"asks": []}))
        ) as client:
            with patch("httpx.AsyncClient", return_value=client):
                data = MarketData()
            self.addAsyncCleanup(data.close)
            with patch("app.order_book_stream.connect", side_effect=[first, second]):
                data._subscribe("btc-updown-5m-1800000000", {"tokens": ["11", "22"], "closed": False})
                self.assertEqual(await asyncio.wait_for(first.sent.get(), 1),
                                 {"type": "market", "assets_ids": ["11", "22"]})
                await first.incoming.put(json.dumps([
                    {"event_type": "book", "asset_id": "11", "asks": [{"price": "0.5", "size": "2"}]},
                    {"event_type": "price_change", "price_changes": [
                        {"asset_id": "11", "side": "SELL", "price": "0.5", "size": "0"},
                        {"asset_id": "11", "side": "SELL", "price": "0.6", "size": "3"},
                    ]},
                ]))
                await asyncio.sleep(0)
                self.assertEqual(await data.book_asks("11"), [(0.6, 3.0)])
                data._subscribe("btc-updown-5m-1800000300", {"tokens": ["33", "44"], "closed": False})
                self.assertEqual(await asyncio.wait_for(second.sent.get(), 1),
                                 {"type": "market", "assets_ids": ["33", "44"]})
                self.assertEqual(await data.book_asks("11"), [])
                self.assertEqual(await data.book_asks("33"), [])

    def test_binance_stream_uses_fresh_ordered_candles_and_rejects_gaps(self):
        stream = BinanceCandles()

        def candle(minute, timestamp, price, closed=False):
            return {"data": {"s": "BTCUSDT", "E": timestamp * 1000, "k": {
                "i": "1m", "t": minute * 1000, "o": "100", "c": str(price), "x": closed,
            }}}

        history = [{"t": 60, "c": 101, "o": 100}]
        stream.ingest(candle(180, 181, 104))
        self.assertIsNone(stream.merge("BTC", history, 182))
        stream.ingest(candle(120, 180, 103, True))
        stream.ingest(candle(180, 180, 102))
        merged = stream.merge("BTC", history, 182)
        self.assertEqual([c["c"] for c in merged], [101, 103, 104])
        self.assertEqual(merged[-1]["source"], "Binance WS")
        self.assertIsNone(stream.merge("BTC", history, 187))


def test_prefetch_warms_next_book_without_retiring_current(monkeypatch):
    from app import order_book_stream

    class Stream:
        def __init__(self, tokens, on_update=None):
            self.tokens = tuple(tokens)
            self.on_update = on_update
            self.task = asyncio.create_task(asyncio.sleep(1000))
            self.updated_at = {}
            self.last_used = 0

    async def go():
        monkeypatch.setattr(order_book_stream, "OrderBookStream", Stream)
        md = MarketData()
        active = {"tokens": ["a", "b"], "closed": False}
        upcoming = {"tokens": ["c", "d"], "closed": False}
        try:
            md._subscribe("btc-current", active)
            old = md._streams["btc"]
            md._warm("btc-next", upcoming)
            warm = md._warm_streams["btc"]
            assert md._streams["btc"] is old and not old.task.cancelling()
            assert warm.on_update is None
            md._subscribe("btc-next", upcoming)
            assert md._streams["btc"] is warm and callable(warm.on_update)
            assert old.task.cancelling() and not md._warm_streams
        finally:
            await md.close()

    asyncio.run(go())


def test_btc_impulse_is_bounded_in_time_and_rejects_stale_or_interrupted_stream():
    import math
    import pytest
    def message(stamp, price):
        return {"data": {"s": "BTCUSDT", "E": stamp * 1000, "k": {
            "i": "1m", "t": 120000, "o": "100", "c": str(price), "x": False,
        }}}

    stream = BinanceCandles()
    for stamp in range(120, 131, 2):
        stream.ingest(message(stamp, 100 + (stamp - 120) / 100))
    stream.ingest(message(140, 180))  # Not yet available at the snapshot time.
    stream.ingest(message(128, 200))  # Out of order; must not replace the series.
    assert stream.btc_impulse(131) == pytest.approx(10000 * math.log(1.001))
    assert stream.btc_impulse(134) is None
    assert stream.btc_impulse(141) is None


def test_aggtrade_replaces_only_current_binance_close_and_falls_back(monkeypatch):
    from app import feeds

    clock = [901.5]
    monkeypatch.setattr(feeds.time, "time", lambda: clock[0])
    rows = [[t * 1000, "100", "110", "90", str(100 + (t // 60) % 2)]
            for t in range(240, 961, 60) if t <= 900]

    def respond(request):
        assert request.url.params["symbol"] == "ETHUSDT"
        return httpx.Response(200, json=rows)

    def event(symbol, stamp, price):
        return {"data": {"e": "aggTrade", "s": symbol, "T": stamp, "p": str(price)}}

    async def go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            stream = BinanceCandles()
            feed = PriceFeed(client, ttl=20, stream=stream)
            for symbol in feeds.BINANCE_ASSETS:
                stream.ingest_trade(event(symbol, 901000, 104))
            stream.ingest_trade(event("ETHUSDT", 900500, 60))   # out of order
            stream.ingest_trade(event("ETHUSDT", 999000, 900))  # too far in the future
            assert set(stream.last_trade) == set(feeds.BINANCE_ASSETS.values())
            initial = feeds.parse_binance(rows)
            fresh = await feed.klines("ETH")
            assert fresh[:-1] == initial[:-1] and fresh[-1]["o"] == initial[-1]["o"]
            assert fresh[-1]["c"] == 104 and fresh[-1]["source"] == feeds.AGG_TRADE_SOURCE
            assert feeds.sigma_per_sec(fresh) == feeds.sigma_per_sec(initial)
            assert feed._cache["ETH"][1] == initial  # The override cannot pollute the fallback.
            clock[0] = 903.0  # 2 seconds old is not fresh.
            assert await feed.klines("ETH") == initial
            stream.ingest_trade(event("ETHUSDT", 903000, 105))
            assert (await feed.klines("ETH"))[-1]["c"] == 105
            stream.last_trade.clear()  # The disconnect path clears only the trade cache.
            assert await feed.klines("ETH") == initial
            clock[0] = 960.2
            stream.ingest_trade(event("ETHUSDT", 959900, 108))
            assert stream.last_trade["ETH"] == (959.9, 108)
            current = [{"t": 960, "o": 102, "c": 102}]
            assert stream.with_trade("ETH", current, clock[0]) is current
            assert stream.with_trade("ETH", initial, clock[0]) is initial

    asyncio.run(go())


def test_aggtrade_stream_subscribes_all_assets_and_clears_on_disconnect(monkeypatch):
    from app import feeds

    urls = []
    cleared = asyncio.Event()
    real_sleep = asyncio.sleep

    class Socket:
        def __init__(self):
            self.sent = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def recv(self):
            if self.sent:
                raise OSError("network")
            self.sent = True
            return json.dumps({"data": {"e": "aggTrade", "s": "BTCUSDT", "p": "102",
                                        "T": int(feeds.time.time() * 1000)}})

    def connect_(url, **kwargs):
        urls.append(url)
        return Socket()

    class Spot(BinanceCandles):
        def ingest_trade(self, message):
            super().ingest_trade(message)
            assert self.last_trade["BTC"][1] == 102

    async def sleep_(delay):
        if delay:
            cleared.set()
            await asyncio.Event().wait()
        else:
            await real_sleep(0)

    async def go():
        monkeypatch.setattr(feeds, "connect", connect_)
        monkeypatch.setattr(feeds.asyncio, "sleep", sleep_)
        stream = Spot()
        task = asyncio.create_task(stream._run_stream("aggTrade", stream.ingest_trade, stream.last_trade.clear))
        try:
            await asyncio.wait_for(cleared.wait(), 1)
            assert not stream.last_trade
            assert set(urls[0].split("=")[-1].split("/")) == {
                f"{symbol.lower()}@aggTrade" for symbol in feeds.BINANCE_ASSETS}
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(go())
