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
        return {"data": {"e": "aggTrade", "s": symbol, "T": stamp, "p": str(price),
                         "a": stamp, "q":"1", "m":False}}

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
                                        "T": int(feeds.time.time() * 1000), "a":1, "q":"1", "m":False}})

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


def test_fresh_changed_aggregate_trade_wakes_engine_but_stale_duplicates_do_not(monkeypatch):
    from app import feeds
    clock = [901.5]
    monkeypatch.setattr(feeds.time, "time", lambda: clock[0])
    events = []
    stream = BinanceCandles()
    stream.ingest({"data":{"s":"BTCUSDT","E":901000,"k":{
        "i":"1m","t":900000,"o":"100","c":"100","x":False}}})
    history=[{"t":t,"o":100,"c":100} for t in range(240,900,60)]
    assert len(stream.merge("BTC",history,clock[0]))>=12
    stream.on_trade_update = events.append

    def push(stamp, price):
        stream.ingest_trade({"data":{"e":"aggTrade", "s":"BTCUSDT",
                                   "T":int(stamp*1000), "p":str(price),
                                   "a":int(stamp*1000), "q":"1", "m":False}})

    push(899.9, 100)  # Previous minute, even though received less than two seconds later.
    push(900.9, 101)
    push(901.0, 101)  # Same price.
    push(900.8, 102)  # Out of order.
    push(901.4, 103)
    assert events == ["BTC", "BTC"]
    clock[0] = 905
    push(902.0, 104)  # More than 2 seconds old.
    push(906.2, 105)  # Far-future event rejected by ingestion.
    assert events == ["BTC", "BTC"]
    assert stream.last_trade["BTC"] == (901.4, 103)


def test_aggtrade_rejects_bad_ids_fields_time_atomically_for_all_symbols(monkeypatch):
    from app import feeds
    clock=[901.5]
    monkeypatch.setattr(feeds.time,"time",lambda:clock[0])
    events=[]
    stream=BinanceCandles()
    for symbol,asset in feeds.BINANCE_ASSETS.items():
        stream.ingest({"data":{"s":symbol,"E":901000,"k":{
            "i":"1m","t":900000,"o":"100","c":"100","x":False}}})
        history=[{"t":t,"o":100,"c":100} for t in range(240,900,60)]
        assert len(stream.merge(asset,history,clock[0]))>=12
    stream.on_trade_update=events.append
    for symbol,asset in feeds.BINANCE_ASSETS.items():
        valid={"e":"aggTrade","s":symbol,"T":901000,"p":"101","q":"1","a":10,"m":False}
        stream.ingest_trade({"data":valid})
        before=tuple(stream._flow.get(asset,()))
        old_count=len(events)
        assert stream.last_trade[asset]==(901.,101.) and stream._agg_id[asset]==10
        # Same ID, newer timestamp and different price; older ID; newer ID with older time.
        for patch in ({"p":"999","T":901100},{"a":9,"p":"999"},{"a":11,"T":900999,"p":"999"},
                      {"a":11,"q":"0"},{"a":11,"q":"NaN"},{"a":11,"q":True},
                      {"a":11,"m":"false"},{"a":11,"p":False},{"a":True},
                      {"a":11.5},{"a":11,"T":True},{"a":11,"T":899000},
                      {"a":11,"T":901600},{"a":11,"p":"Infinity"}):
            stream.ingest_trade({"data":valid|patch})
        # Required fields absent, not partial valid spot ticks.
        for field in ("a","q","m","T","p"):
            stream.ingest_trade({"data":{k:v for k,v in (valid|{"a":11,"p":"999"}).items() if k!=field}})
        assert stream.last_trade[asset]==(901.,101.) and stream._agg_id[asset]==10
        assert tuple(stream._flow.get(asset,()))==before and len(events)==old_count
        # Consecutive IDs with the same timestamp are real distinct aggregates.
        stream.ingest_trade({"data":valid|{"a":11,"p":"102"}})
        assert stream.last_trade[asset]==(901.,102.) and stream._agg_id[asset]==11
        assert events[-1]==asset and len(events)==old_count+1
        if asset in ("BTC","ETH"):
            assert stream._flow[asset][-1][2:]==(2.,2.)
        else:
            assert asset not in stream._flow
    assert set(stream.last_trade)==set(feeds.BINANCE_ASSETS.values())
    stream._clear_trades()
    assert not stream._agg_id and not stream.last_trade


def test_aggtrade_hot_wake_requires_ready_current_history(monkeypatch):
    from app import feeds
    clock=[901.5]
    monkeypatch.setattr(feeds.time,"time",lambda:clock[0])
    events=[]
    stream=BinanceCandles()
    def push(i):
        stream.ingest_trade({"data":{"e":"aggTrade","s":"BTCUSDT","T":int(clock[0]*1000),
            "p":str(100+i),"q":"1","a":i,"m":False}})
    stream.on_trade_update=events.append
    push(1)  # No kline yet. Still available for independent 15m research.
    assert stream.last_trade["BTC"]==(901.5,101.) and events==[]
    stream.on_update=None
    stream.ingest({"data":{"s":"BTCUSDT","E":901000,"k":{
        "i":"1m","t":900000,"o":"100","c":"100","x":False}}})
    stream.on_trade_update=events.append
    push(2)  # Current kline without sufficient contiguous history.
    assert events==[]
    history=[{"t":t,"o":100,"c":100} for t in range(240,900,60)]
    assert len(stream.merge("BTC",history,clock[0]))>=12
    push(3)
    assert events==["BTC"]
    clock[0]=906.2  # Stale kline, although aggTrade itself is fresh.
    push(4)
    assert events==["BTC"] and stream.last_trade["BTC"]==(906.2,104.)
    stream._clear_candles()
    push(5)
    assert events==["BTC"] and not stream._ready_minute


def test_fast_market_path_ready_only_for_hot_matching_ws_quotes(monkeypatch):
    from app import market_data
    from types import SimpleNamespace
    now=1800000090.
    monkeypatch.setattr(market_data.time,"time",lambda:now)
    monkeypatch.setattr(market_data.time,"monotonic",lambda:100.)
    slug=market_data.slug_for("BTC",market_data.window_epoch(now))
    meta={"closed":False,"tradable":True,"tokens":["A","B"]}
    stream=SimpleNamespace(tokens=("A","B"),task=SimpleNamespace(done=lambda:False),
        updated_at={"A":99.9,"B":99.9},ask_source_ms={"A":now*1000-100,"B":now*1000-100},
        books={"A":{},"B":{}})
    md=SimpleNamespace(_cache={slug:(now-10,meta)},_streams={"btc":stream},
                       _rest_books={},_seen=market_data.MarketData._seen)
    ready=lambda:market_data.MarketData.fast_path_ready(md,"BTC")
    assert ready()
    stream.updated_at["B"]=98.
    assert not ready()
    md._rest_books["B"]=(now*1000-100,99.9,[],[])
    assert ready()  # Fresh cached REST, no fetch needed.
    md._rest_books["B"]=(now*1000-100,99.,[],[])
    assert not ready()
    md._rest_books.clear()
    stream.updated_at["B"]=99.9
    stream.ask_source_ms["B"]=None
    assert not ready()
    stream.ask_source_ms["B"]=now*1000-100
    stream.tokens=("C","D")
    assert not ready()
    stream.tokens=("A","B")
    md._cache[slug]=(now-120,meta)
    assert not ready()
    md._cache[slug]=(now-10,meta|{"tradable":False})
    assert not ready()
    md._cache.clear()
    assert not ready()
