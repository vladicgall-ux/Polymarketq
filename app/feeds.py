"""Спот-цены крипты (1-минутные свечи) с резервными источниками: Binance (зеркало) → Binance → Coinbase."""
from __future__ import annotations

import math
import time

SYMBOLS = {"BTC": ("BTCUSDT", "BTC-USD"), "ETH": ("ETHUSDT", "ETH-USD"), "SOL": ("SOLUSDT", "SOL-USD"),
           "XRP": ("XRPUSDT", "XRP-USD"), "DOGE": ("DOGEUSDT", "DOGE-USD")}
BINANCE_HOSTS = ("https://data-api.binance.vision", "https://api.binance.com")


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
    def __init__(self, client, ttl: float = 2.0):
        self.client = client
        self.ttl = ttl
        self._cache = {}

    async def klines(self, asset: str):
        hit = self._cache.get(asset)
        if hit and time.time() - hit[0] < self.ttl:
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
                    self._cache[asset] = (time.time(), data)
                    return data
            except Exception as e:  # noqa: BLE001
                last = e
        try:
            r = await self.client.get(f"https://api.exchange.coinbase.com/products/{csym}/candles",
                                      params={"granularity": 60})
            r.raise_for_status()
            data = parse_coinbase(r.json())
            if data:
                self._cache[asset] = (time.time(), data)
                return data
        except Exception as e:  # noqa: BLE001
            last = e
        raise RuntimeError(f"нет источника цен для {asset}: {last}")
