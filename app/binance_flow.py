"""Public ETH spot trade flow for PAPER research only."""
import asyncio
import json
import logging
import math
import time
from collections import deque

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

URL = "wss://stream.binance.com:443/ws/ethusdt@aggTrade"
log = logging.getLogger(__name__)


class BinanceFlow:
    def __init__(self):
        self.reset()

    def reset(self):
        self._seconds = deque(maxlen=13)
        self._last_id = None
        self._first = self._last = None
        self._event_ms = None

    def ingest(self, event, now):
        try:
            if event["e"] != "aggTrade" or event["s"] != "ETHUSDT" or type(event["m"]) is not bool:
                return
            stamp, ident = int(event["T"]), int(event["a"])
            notional = float(event["p"]) * float(event["q"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return
        if not math.isfinite(notional) or notional <= 0 or not -0.5 <= now - stamp / 1000 <= 3:
            return
        if self._last_id is not None and ident <= self._last_id:
            return
        if self._last_id is not None and (ident != self._last_id + 1 or stamp < self._event_ms):
            self.reset()  # No trustworthy lookback across gaps or out-of-order data.
        self._last_id, self._last, self._event_ms = ident, now, stamp
        if self._first is None:
            self._first = now
        sec = stamp // 1000
        if not self._seconds or self._seconds[-1][0] != sec:
            self._seconds.append([sec, 0., 0., 0])
        bucket = self._seconds[-1]
        bucket[1 if event["m"] else 2] += notional  # Buyer maker means sell aggressor.
        bucket[3] += 1

    def recent(self, now):
        return self._last is not None and 0 <= now - self._last <= 10

    def snapshot(self, now):
        # Last 10 full seconds, with a one-second buffer for arriving events.
        end = int(now) - 1
        start = end - 10
        if self._first is None or self._first > start or not 0 <= now - self._last <= 3:
            return None
        sell = buy = count = 0
        for sec, s, b, n in self._seconds:
            if start <= sec < end:
                sell += s
                buy += b
                count += n
        total = buy + sell
        if count < 5 or not math.isfinite(total) or total <= 0:
            return None
        return {"imbalance": (buy - sell) / total, "trades": count}

    async def run(self):
        delay = 1
        while True:
            try:
                async with connect(URL, open_timeout=8, close_timeout=2, max_queue=32) as ws:
                    while True:
                        async with asyncio.timeout(10):
                            self.ingest(json.loads(await ws.recv()), time.time())
                        # websockets.recv() needn't yield while messages are buffered.
                        await asyncio.sleep(0)
                        delay = 1
            except (OSError, WebSocketException, ValueError, TypeError, AttributeError) as exc:
                self.reset()
                log.warning("Binance ETH PAPER flow: %s", type(exc).__name__)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
