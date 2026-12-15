"""Optional read-only PolyBolt stream for Chainlink BTC/USD and ETH/USD."""
import asyncio
import json
import logging
import math

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

URL = "wss://ws-live-v2.polymarket.com/ws"
SYMBOLS = {"btcusd": "BTC", "ethusd": "ETH"}
log = logging.getLogger(__name__)


class ChainlinkFeed:
    symbol_map = SYMBOLS

    def __init__(self, credentials, chainlink_key, on_update=None, *, twap=False, include_btc=False):
        self.auth = {"op": "auth", "rid": "a1", "auth": credentials, "chainlink_api_key": chainlink_key}
        self.twap = twap
        self.symbols = ("ethusd",) if twap and not include_btc else tuple(SYMBOLS)
        self.channel = "price.crypto.twap" if twap else "price.crypto"
        self.latest = {}
        self.on_update = on_update
        self.opening = {}

    def subscription(self):
        return {"op": "subscribe", "rid": "s1", "subscriptions": [
            {"channel": self.channel, "filter": {
                "symbol": symbol, "provider": "chainlink",
                **({"window_seconds": 60} if self.twap else {}),
            }} for symbol in self.symbols
        ]}

    def ingest(self, message):
        if message.get("channel") != self.channel:
            return
        payload = message.get("payload", {})
        asset = self.symbol_map.get(payload.get("symbol"))
        if not asset or payload.get("source") != "chainlink":
            return
        if self.twap and (payload.get("symbol") not in self.symbols or payload.get("window_seconds") != 60):
            return
        previous = self.latest.get(asset)
        for point in payload.get("data", [payload]):
            if point.get("is_carried_forward"):
                continue
            try:
                ts = float(point["timestamp"]) / 1000
                price = float(point.get("full_accuracy_value", point.get("value")))
            except (KeyError, TypeError, ValueError):
                continue
            if not (math.isfinite(ts) and math.isfinite(price) and price > 0):
                continue
            if asset not in self.latest or ts > self.latest[asset][0]:
                self.latest[asset] = (ts, price)
            period = 900 if self.twap else 300
            epoch = int(ts) // period * period
            if ts - epoch <= (0 if self.twap else 2):
                key = (asset, epoch)
                if key not in self.opening or ts < self.opening[key][0]:
                    self.opening[key] = (ts, price)
        if self.on_update and self.latest.get(asset) != previous:
            self.on_update(asset)
        if self.latest:
            cutoff = max(ts for ts, _ in self.latest.values()) - (1800 if self.twap else 600)
            self.opening = {key: value for key, value in self.opening.items() if key[1] >= cutoff}

    def prices(self, asset, epoch, now):
        latest, opening = self.latest.get(asset), self.opening.get((asset, epoch))
        if not latest or not opening or latest[0] < opening[0] or not -1 <= now - latest[0] <= 5:
            return None
        return opening[1], latest[1]

    def research_snapshot(self, asset, epoch, observed):
        """Return only already received, timestamped reference ticks for research."""
        opening = self.opening.get((asset, epoch))
        latest = self.latest.get(asset)
        return {
            "opening": opening if opening and epoch <= opening[0] <= min(epoch + 2, observed) else None,
            "decision": latest if latest and latest[0] >= epoch and 0 <= observed - latest[0] <= 5 else None,
        }

    async def run(self):
        delay = 1
        while True:
            try:
                async with connect(URL, open_timeout=8, close_timeout=2) as ws:
                    await ws.send(json.dumps(self.auth))
                    async with asyncio.timeout(10):
                        async for raw in ws:
                            ack = json.loads(raw)
                            if ack.get("op") == "authed":
                                break
                            if ack.get("op") == "error":
                                raise ValueError("Authentication rejected")
                        else:
                            raise ValueError("Connection closed before authentication")
                    await ws.send(json.dumps(self.subscription()))
                    while True:
                        async with asyncio.timeout(20):
                            message = json.loads(await ws.recv())
                        if message.get("op") == "error":
                            raise ValueError("Subscription rejected")
                        self.ingest(message)
                        delay = 1
            except (OSError, WebSocketException, ValueError, TypeError, AttributeError) as exc:
                self.latest.clear()
                log.warning("PolyBolt %s reconnect: %s", self.channel, type(exc).__name__)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
