"""Спот-цены крипты (1-минутные свечи) с резервными источниками: Binance (зеркало) → Binance → Coinbase."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections import deque

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

SYMBOLS = {"BTC": ("BTCUSDT", "BTC-USD"), "ETH": ("ETHUSDT", "ETH-USD"), "SOL": ("SOLUSDT", "SOL-USD"),
           "XRP": ("XRPUSDT", "XRP-USD"), "DOGE": ("DOGEUSDT", "DOGE-USD")}
BINANCE_HOSTS = ("https://data-api.binance.vision", "https://api.binance.com")

BINANCE_SOCKET = "wss://stream.binance.com:443/stream?streams="
BINANCE_ASSETS = {symbols[0]: asset for asset, symbols in SYMBOLS.items()}
log = logging.getLogger(__name__)


class BinanceCandles:
    def __init__(self, on_update=None):
        self.candles = {}
        self._btc_ticks = deque(maxlen=32)
        self.on_update = on_update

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
        if asset == "BTC" and (not self._btc_ticks or ts > self._btc_ticks[-1][0]):
            tick = (ts, close)
            if self._btc_ticks and int(ts) == int(self._btc_ticks[-1][0]):
                self._btc_ticks[-1] = tick
            else:
                self._btc_ticks.append(tick)
        rows = self.candles.setdefault(asset, {})
        if minute not in rows or ts >= rows[minute][0]:
            previous = rows.get(minute)
            rows[minute] = (ts, {"t": minute, "o": opening, "c": close, "source": "Binance WS"}, candle.get("x") is True)
            if self.on_update and (not previous or previous[1]["c"] != close):
                self.on_update(asset)
        for old in [old for old in rows if old < max(rows) - 120]:
            del rows[old]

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
            return None
        merged = {candle["t"]: candle for candle in history if candle["t"] <= minute}
        for start, (_, candle, closed) in rows.items():
            if start == minute or (start < minute and closed):
                merged[start] = candle
        ordered = [merged[t] for t in sorted(merged)[-61:]]
        if any(b["t"] - a["t"] != 60 for a, b in zip(ordered, ordered[1:])):
            return None
        return ordered

    async def run(self):
        streams = "/".join(f"{symbol.lower()}@kline_1m" for symbol in BINANCE_ASSETS)
        delay = 1
        while True:
            try:
                async with connect(BINANCE_SOCKET + streams, open_timeout=8, close_timeout=2) as ws:
                    while True:
                        async with asyncio.timeout(10):
                            self.ingest(json.loads(await ws.recv()))
                        delay = 1
            except (OSError, WebSocketException, ValueError, TypeError, AttributeError) as exc:
                self.candles.clear()
                self._btc_ticks.clear()
                log.warning("Binance WebSocket: REST fallback (%s)", type(exc).__name__)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


def parse_binance(rows):
    return [{"t": int(r[0]) // 1000, "o": float(r[1]), "c": float(r[4])} for r in rows]


def parse_coinbase(rows):  # [time, low, high, open, close, volume], новые первыми
    out = [{"t": int(r[0]), "o": float(r[3]), "c": float(r[4])} for r in rows]
    out.sort(key=lambda k: k["t"])
    return out[-61:]


def window_open(klines, epoch: int):
    return next((k["o"] for k in klines if k["t"] == epoch), None)


def sigma_per_sec(klines):
    """Консервативная волатильность: max(последние 15 мин, последний час), по закрытым свечам."""
    closes = [k["c"] for k in klines[:-1]]
    r = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes)) if closes[i - 1] > 0 and closes[i] > 0]
    if len(r) < 10:
        return None

    def rms(x):
        return math.sqrt(sum(v * v for v in x) / len(x))

    return max(rms(r[-15:]), rms(r)) / math.sqrt(60.0)


class PriceFeed:
    def __init__(self, client, ttl: float = 2.0, stream: BinanceCandles | None = None):
        self.client = client
        self.ttl = ttl
        self._cache = {}
        self.stream = stream

    def btc_impulse(self, now):
        return self.stream.btc_impulse(now) if self.stream else None

    async def klines(self, asset: str):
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
                r = await self.client.get(f"{host}/api/v3/klines",
                                          params={"symbol": bsym, "interval": "1m", "limit": 61})
                r.raise_for_status()
                data = parse_binance(r.json())
                if data:
                    self._cache[asset] = (time.time(), data, True)
                    if self.stream:
                        current_minute = int(time.time()) // 60 * 60
                        history = [candle for candle in data if candle["t"] < current_minute]
                        streamed = self.stream.merge(asset, history, time.time())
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
