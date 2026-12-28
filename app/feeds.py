"""Спот-цены крипты (1-минутные свечи) с резервными источниками: Binance (зеркало) → Binance → Coinbase."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time

import httpx
from collections import deque

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .price_math import sigma_for_closed
from .binance_proxy60 import Proxy60
from .market_flow5 import MarketFlow5
from .binance_kline60 import Kline60, ASSETS as KLINE_ASSETS

SYMBOLS = {"BTC": ("BTCUSDT", "BTC-USD"), "ETH": ("ETHUSDT", "ETH-USD"), "SOL": ("SOLUSDT", "SOL-USD"),
           "XRP": ("XRPUSDT", "XRP-USD"), "DOGE": ("DOGEUSDT", "DOGE-USD")}
BINANCE_HOSTS = ("https://data-api.binance.vision", "https://api.binance.com")

BINANCE_SOCKET = "wss://stream.binance.com:443/stream?streams="
BINANCE_ASSETS = {symbols[0]: asset for asset, symbols in SYMBOLS.items()}
AGG_TRADE_SOURCE = "Binance aggTrade"
log = logging.getLogger(__name__)


class BinanceCandles:
    def __init__(self, on_update=None, *, proxy60_enabled=False):
        self.proxy60 = Proxy60() if proxy60_enabled else None
        self.kline60 = Kline60() if proxy60_enabled else None
        self.market_flow5 = MarketFlow5()
        self.candles = {}
        self.last_trade = {}
        # Last trade, signed base volume and total per second, independent of tick rate.
        self._flow = {symbol: deque(maxlen=16) for symbol in ("BTC", "ETH")}
        self._agg_id = {}
        # A current-minute merge confirms the engine has usable Binance history.
        # Fast ticks should not wake repeated REST requests when that path is cold.
        self._ready_minute = {}
        # Separate, bounded history from the existing Binance kline stream for Late15.
        self._late_closes = {asset: {} for asset in ("BTC", "ETH")}
        self._btc_ticks = deque(maxlen=32)
        self.on_update = on_update
        self.on_trade_update = None

    def ingest(self, message):
        event = message.get("data", {})
        try:
            asset = BINANCE_ASSETS[event["s"]]
            candle = event["k"]
            ts, minute = int(event["E"]) / 1000, int(candle["t"]) // 1000
            opening, close = float(candle["o"]), float(candle["c"])
        except (KeyError, TypeError, ValueError):
            return
        if candle.get("i") != "1m" or not all(math.isfinite(p) and p > 0 for p in (opening, close)):
            return
        rows = self.candles.setdefault(asset, {})
        previous = rows.get(minute)
        finalized = candle.get("x") is True
        if previous and (previous[2] or (not finalized and ts < previous[0])):
            return
        if asset == "BTC" and (not self._btc_ticks or ts > self._btc_ticks[-1][0]):
            tick = (ts, close)
            if self._btc_ticks and int(ts) == int(self._btc_ticks[-1][0]):
                self._btc_ticks[-1] = tick
            else:
                self._btc_ticks.append(tick)
        if candle.get("x") is True and asset in self._late_closes and minute % 60 == 0:
            closed = self._late_closes[asset]
            row = closed.get(minute)
            if row is None:
                # A finalized close is immutable; duplicate messages must not replace its receipt time.
                closed[minute] = (max(ts, time.time()), close)
                for old in sorted(closed)[:-13]:
                    del closed[old]
        rows[minute] = (ts, {"t": minute, "o": opening, "c": close, "source": "Binance WS"}, finalized)
        if self.on_update and (not previous or previous[1]["c"] != close or finalized):
            self.on_update(asset)
        cutoff = max(rows) - 120
        for old in [old for old in rows if old < cutoff]:
            del rows[old]

    def seed_late_closes(self, asset, data, requested, received):
        """Use completed minutes from an existing Binance response, never its tail."""
        rows = self._late_closes.get(asset)
        if rows is None or received < requested or len(data) < 2:
            return
        recent = data[-14:]
        for candle, following in zip(recent, recent[1:]):
            minute, close = candle["t"], candle["c"]
            # The next bar proves the previous one finished at the venue.
            if (minute % 60 == 0 and minute+60 == following["t"] and minute+60 <= received
                    and 0 < close < math.inf):
                rows.setdefault(minute, (received, close))
        for old in sorted(rows)[:-13]:
            del rows[old]

    def late_sigma(self, asset, observed):
        """One-minute log-return RMS from 7 to 13 consecutive, already observed closes."""
        last = int(observed) // 60 * 60 - 60
        rows = self._late_closes.get(asset, {})
        # Sampler runs at :00. A final kline can arrive just after the first book.
        # For at most 3 seconds, end the contiguous series one minute earlier.
        if observed-(last+60) < 3 and (last not in rows or rows[last][0] > observed):
            last -= 60
        prices = []
        for minute in range(last, last - 13 * 60, -60):
            row = rows.get(minute)
            if row is None or row[0] > observed:
                break
            prices.append(row[1])
        if len(prices) < 7:
            return None
        changes = [math.log(a) - math.log(b) for a, b in zip(prices, prices[1:])]
        return max(1e-9, math.sqrt(sum(x * x for x in changes) / len(changes)))

    def btc_impulse(self, now):
        """BTC log return in basis points, ~10 seconds on fresh, ordered spot updates."""
        latest = next((tick for tick in reversed(self._btc_ticks) if tick[0] <= now), None)
        if latest is None or now - latest[0] > 3:
            return None
        target = latest[0] - 10
        prior = next((tick for tick in reversed(self._btc_ticks) if tick[0] <= target), None)
        if prior is None or target - prior[0] > 3:
            return None
        # Reject a stalled stream within the lookback, not just at its endpoints.
        stamps = [ts for ts, _ in self._btc_ticks if prior[0] <= ts <= latest[0]]
        if any(b - a > 4 for a, b in zip(stamps, stamps[1:])):
            return None
        return 10_000 * (math.log(latest[1]) - math.log(prior[1]))

    def merge(self, asset, history, now):
        minute = int(now) // 60 * 60
        rows = self.candles.get(asset, {})
        live = rows.get(minute)
        if not live or not -1 <= now - live[0] <= 5:
            self._ready_minute.pop(asset, None)
            return None
        merged = {candle["t"]: candle for candle in history if candle["t"] <= minute}
        for start, (_, candle, closed) in rows.items():
            if start == minute or (start < minute and closed):
                merged[start] = candle
        ordered = [merged[t] for t in sorted(merged)[-61:]]
        if any(b["t"] - a["t"] != 60 for a, b in zip(ordered, ordered[1:])):
            self._ready_minute.pop(asset, None)
            return None
        if len(ordered) >= 12:
            self._ready_minute[asset] = minute
        else:
            self._ready_minute.pop(asset, None)
        return ordered

    def ingest_trade(self, message):
        event = message.get("data") if isinstance(message, dict) else None
        if not isinstance(event, dict):
            if self.proxy60 is not None:self.proxy60.parse_errors += 1
            return
        try:
            if (event["e"] != "aggTrade" or type(event["T"]) is not int
                    or type(event["a"]) is not int or type(event["m"]) is not bool
                    or isinstance(event["p"], bool) or isinstance(event["q"], bool)):
                if self.proxy60 is not None:self.proxy60.parse_errors += 1
                return
            asset = BINANCE_ASSETS[event["s"]]
            stamp = event["T"] / 1000
            index = event["a"]
            price, qty = float(event["p"]), float(event["q"])
        except (KeyError, TypeError, ValueError, OverflowError):
            if self.proxy60 is not None:self.proxy60.parse_errors += 1
            return
        now = time.time()
        previous = self.last_trade.get(asset)
        # Validate before touching either the latest spot or flow. IDs are per
        # symbol, including SOL/DOGE/XRP (which do not collect flow here).
        if (not math.isfinite(price) or price <= 0 or not math.isfinite(qty) or qty <= 0
                or index < 0 or stamp <= 0 or not 0 <= now-stamp <= 2
                or index <= self._agg_id.get(asset, -1) or (previous and stamp < previous[0])):
            if self.proxy60 is not None:
                self.proxy60.reject(asset,"stale_invalid_or_duplicate")
                if not 0 <= now-stamp <= 2:self.proxy60.reject(asset,"stale_or_future")
                elif index <= self._agg_id.get(asset,-1):self.proxy60.reject(asset,"duplicate_id")
                elif previous and stamp < previous[0]:self.proxy60.reject(asset,"source_order")
                else:self.proxy60.reject(asset,"invalid_trade")
            return
        self._agg_id[asset] = index
        self.last_trade[asset] = (stamp, price)
        try:
            self.market_flow5.ingest(asset, stamp, now, price, qty, event["m"], index)
        except Exception:
            # This independent research observer must never interrupt the
            # primary spot stream or block existing PAPER entries.
            self.market_flow5.reset(asset)
            self.market_flow5.errors[asset] += 1
            if self.market_flow5.errors[asset] % 1000 == 1:
                log.exception("PAPER flow observer failed: %s", asset)
        if self.proxy60 is not None and asset in self.proxy60.rows:
            try:
                self.proxy60.ingest(asset,stamp,now,price,index)
            except Exception:
                self.proxy60.reset(asset,"internal_error")
                log.exception("Binance Proxy60 observation failed: %s",asset)
        rows = self._flow.get(asset)
        if rows is not None:
            signed = -qty if event["m"] else qty
            if rows and int(rows[-1][0]) == int(stamp):
                _, _, delta, volume = rows.pop()
                signed += delta
                qty += volume
            rows.append((stamp, price, signed, qty))
        # A fresh changed aggTrade price can wake reevaluation, never bypass
        # confirmation. Previous-minute ticks remain available for other research
        # but cannot override the current candle. Engine bounds coalescing (10Hz normally, 20Hz in the warm entry window).
        minute = int(now) // 60 * 60
        live = self.candles.get(asset, {}).get(minute)
        if (self.on_trade_update and (previous is None or price != previous[1])
                and int(stamp) >= minute and now-stamp < 2
                and self._ready_minute.get(asset) == minute
                and live and not live[2] and -1 <= now-live[0] <= 4.8):
            self.on_trade_update(asset)

    def pressure(self, asset, now):
        """Ten seconds of observed returns and taker imbalance, or no confirmation."""
        ticks = [row for row in self._flow.get(asset, ()) if 0 <= now-row[0] <= 12]
        if (not ticks or now-ticks[-1][0] > 2 or now-ticks[0][0] < 10
                or any(b[0]-a[0] > 3 for a, b in zip(ticks, ticks[1:]))):
            return None
        volume = sum(t[3] for t in ticks[1:])
        if not volume or not math.isfinite(volume):
            return None
        return (math.log(ticks[-1][1]/ticks[0][1]), sum(t[2] for t in ticks[1:])/volume)

    def _clear_trades(self):
        if self.proxy60 is not None:
            self.proxy60.reset(reason="stream_reset")
        self.last_trade.clear()
        self.market_flow5.reset()
        self._agg_id.clear()
        for rows in self._flow.values():
            rows.clear()

    def with_trade(self, asset, candles, now):
        tick = self.last_trade.get(asset)
        minute = int(now) // 60 * 60
        if not candles or not tick or candles[-1]["t"] != minute:
            return candles
        live = self.candles.get(asset, {}).get(minute)
        if live and live[2]:
            return candles
        stamp, price = tick
        # A fresh trade from the previous minute must not alter this minute.
        if stamp < minute or not 0 <= now - stamp < 2:
            return candles
        current = {**candles[-1], "c": price, "source": AGG_TRADE_SOURCE}
        return [*candles[:-1], current]

    def _clear_candles(self):
        self.candles.clear()
        self._ready_minute.clear()
        self._btc_ticks.clear()

    async def _run_stream(self, suffix, ingest, reset):
        streams = "/".join(f"{symbol.lower()}@{suffix}" for symbol in BINANCE_ASSETS)
        delay = 1
        try:
            while True:
                try:
                    async with connect(BINANCE_SOCKET + streams, open_timeout=8, close_timeout=2, max_queue=8) as ws:
                        while True:
                            async with asyncio.timeout(10):
                                ingest(json.loads(await ws.recv()))
                            if suffix == "aggTrade":
                                # A busy spot feed must yield even when recv() has a backlog.
                                await asyncio.sleep(0)
                            delay = 1
                except (OSError, WebSocketException, ValueError, TypeError, AttributeError) as exc:
                    reset()
                    log.warning("Binance WebSocket %s: fallback (%s)", suffix, type(exc).__name__)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
        finally:
            reset()

    async def _run_kline60(self):
        # Separate public feed (BTC/ETH only), independent of the existing trading stream.
        delay=1
        streams="/".join(f"{s.lower()}@kline_1s" for s in KLINE_ASSETS.values())
        while True:
            try:
                async with connect(BINANCE_SOCKET+streams,open_timeout=8,close_timeout=2,max_queue=16) as ws:
                    for asset in KLINE_ASSETS: self.kline60.reject(asset,'connections')
                    while True:
                        async with asyncio.timeout(10):
                            raw=await ws.recv()
                        self.kline60.ingest_ws(json.loads(raw),time.time())
                        delay=1
            except (OSError,WebSocketException,ValueError,TypeError,AttributeError) as exc:
                for asset in KLINE_ASSETS: self.kline60.reject(asset,'disconnects')
                log.warning("Binance kline60 websocket: %s",type(exc).__name__)
            await asyncio.sleep(delay)
            delay=min(delay*2,60)

    async def _recover_kline60(self):
        # Read-only official market data, maximum two requests per 15 seconds;
        # only when actual seconds are missing. No synthetic price or history edits.
        retry_at={asset:0.0 for asset in KLINE_ASSETS}
        async with httpx.AsyncClient(timeout=4.0) as client:
            while True:
                end=int(time.time())-1;start=end-150
                backoff=15
                for asset,symbol in KLINE_ASSETS.items():
                    if time.monotonic()<retry_at[asset]:continue
                    rows=self.kline60.rows[asset]
                    if all(sec in rows and rows[sec][1] is not None for sec in range(start,end)):
                        continue
                    # Bounded by actual receipt; REST cannot claim data from before a decision.
                    try:
                        self.kline60.reject(asset,'rest_requests')
                        response=await client.get(BINANCE_HOSTS[0]+"/api/v3/klines",params={"symbol":symbol,"interval":"1s","startTime":start*1000,"endTime":end*1000-1,"limit":150})
                        if response.status_code in (418,429):
                            self.kline60.reject(asset,'rest_rate_limit');backoff=120;break
                        response.raise_for_status()
                        self.kline60.ingest_rest(asset,response.json(),time.time(),start,end)
                    except (httpx.HTTPError,ValueError,TypeError) as exc:
                        self.kline60.reject(asset,'rest_error');retry_at[asset]=time.monotonic()+60
                        log.warning("Binance kline60 REST: %s",type(exc).__name__)
                await asyncio.sleep(backoff)

    async def run(self):
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self._run_stream("kline_1m", self.ingest, self._clear_candles))
            tasks.create_task(self._run_stream("aggTrade", self.ingest_trade, self._clear_trades))
            if self.kline60 is not None:
                tasks.create_task(self._run_kline60())
                tasks.create_task(self._recover_kline60())


def _validate_candles(rows):
    # Reject the source response as a whole; dropping a bad row can hide a gap.
    if any(not (r["t"] % 60 == 0 and 0 < r["o"] < math.inf and 0 < r["c"] < math.inf)
           for r in rows) or any(b["t"]-a["t"] != 60 for a,b in zip(rows,rows[1:])):
        raise ValueError("Invalid or non-contiguous minute candles")
    return rows


def parse_binance(rows):
    return _validate_candles([{"t": int(r[0]) // 1000, "o": float(r[1]), "c": float(r[4])} for r in rows])


def parse_coinbase(rows):  # [time, low, high, open, close, volume], новые первыми
    out = [{"t": int(r[0]), "o": float(r[3]), "c": float(r[4])} for r in rows]
    out.sort(key=lambda k: k["t"])
    return _validate_candles(out[-61:])


def window_open(klines, epoch: int):
    return next((k["o"] for k in klines if k["t"] == epoch), None)


def sigma_per_sec(klines):
    """Консервативная волатильность: max(последние 15 мин, последний час), по закрытым свечам."""
    return sigma_for_closed(tuple(k["c"] for k in klines[:-1]))

class PriceFeed:
    def __init__(self, client, ttl: float = 2.0, stream: BinanceCandles | None = None):
        self.client = client
        self.ttl = ttl
        self._cache = {}
        self.stream = stream

    def btc_impulse(self, now):
        return self.stream.btc_impulse(now) if self.stream else None

    def uses_binance(self, asset):
        cached = self._cache.get(asset)
        return bool(cached and cached[2])

    @staticmethod
    def has_current_spot(candles, observed):
        """Past completed history remains useful, but is not a current spot."""
        return bool(candles and candles[-1]["t"] == int(observed)//60*60)

    def fast_path_ready(self, asset, now):
        """Advisory: a proven merged Binance minute with a freshness reserve."""
        hit = self._cache.get(asset)
        if not (self.stream and hit and hit[2] and len(hit[1]) >= 11):
            return False
        minute = int(now) // 60 * 60
        live = self.stream.candles.get(asset, {}).get(minute)
        return bool(self.stream._ready_minute.get(asset) == minute and live
                    and not live[2] and -1 <= now - live[0] <= 4.8)

    async def klines(self, asset: str):
        candles = await self._klines(asset)
        # The Binance trade is USDT-based: do not mix it into Coinbase USD candles.
        cached = self._cache.get(asset)
        if self.stream and cached and cached[2]:
            return self.stream.with_trade(asset, candles, time.time())
        return candles

    async def _klines(self, asset: str):
        hit = self._cache.get(asset)
        now = time.time()
        if hit:
            if self.stream and hit[2]:
                history = [candle for candle in hit[1] if candle.get("source") == "Binance WS"
                           or candle["t"] < int(hit[0]) // 60 * 60]
                data = self.stream.merge(asset, history, now)
                if data and history and len(data) >= 12:
                    # Keep completed WS candles; the current minute stays in the stream cache.
                    self._cache[asset] = (hit[0], data[:-1], True)
                    return data
            if now - hit[0] < self.ttl and hit[1]:
                return hit[1]
        bsym, csym = SYMBOLS[asset]
        last = None
        for host in BINANCE_HOSTS:
            try:
                requested = time.time()
                r = await self.client.get(f"{host}/api/v3/klines",
                                          params={"symbol": bsym, "interval": "1m", "limit": 61})
                r.raise_for_status()
                data = parse_binance(r.json())
                if data:
                    received = time.time()
                    current_minute = int(received) // 60 * 60
                    original = data
                    tail = data[-1]["t"]
                    # A trailing bar fetched across its boundary may still be provisional.
                    # Never carry it forward as history just because the reply arrived later.
                    if tail < current_minute and tail + 60 > requested:
                        data = data[:-1]
                    if not data:
                        continue
                    self._cache[asset] = (received, data, True)
                    if self.stream:
                        if isinstance(self.stream, BinanceCandles):
                            self.stream.seed_late_closes(asset, original, requested, received)
                        history = [candle for candle in data if candle["t"] < current_minute]
                        streamed = self.stream.merge(asset, history, received)
                        if streamed and len(streamed) >= 12:
                            self._cache[asset] = (time.time(), streamed[:-1], True)
                            return streamed
                    return data
            except Exception as e:  # noqa: BLE001
                last = e
        try:
            r = await self.client.get(f"https://api.exchange.coinbase.com/products/{csym}/candles",
                                      params={"granularity": 60})
            r.raise_for_status()
            data = parse_coinbase(r.json())
            if data:
                self._cache[asset] = (time.time(), data, False)
                return data
        except Exception as e:  # noqa: BLE001
            last = e
        raise RuntimeError(f"нет источника цен для {asset}: {last}")
