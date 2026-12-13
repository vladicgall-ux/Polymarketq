"""Public Polymarket order book stream with REST fallback at the caller."""
import asyncio
import json
import logging
import math
import time

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
log = logging.getLogger(__name__)


class OrderBookStream:
    def __init__(self, tokens, on_update=None):
        self.tokens = tuple(tokens)
        self.on_update = on_update
        self.books = {}
        self.updated_at = {}
        self.last_used = time.monotonic()
        self.task = asyncio.create_task(self.run())

    def asks(self, token):
        if token in self.books and time.monotonic() - self.updated_at[token] <= 12:
            return sorted((price, size) for price, size in self.books[token].items() if 0 < price < 1)
        return None

    @staticmethod
    def level(entry):
        price, size = float(entry["price"]), float(entry["size"])
        if not (0 <= price <= 1 and math.isfinite(size) and size >= 0):
            raise ValueError("Invalid order book level")
        return price, size

    def apply(self, message):
        events = message if isinstance(message, list) else [message]
        changed = False
        for event in events:
            kind = event.get("event_type")
            token = event.get("asset_id")
            if kind == "book" and token in self.tokens:
                first_snapshot = not self.books
                self.books[token] = {
                    price: size for price, size in map(self.level, event["asks"]) if size
                }
                self.updated_at[token] = time.monotonic()
                changed = True
                if first_snapshot:
                    log.info("Polymarket WebSocket: first order book received")
            elif kind == "price_change":
                for change in event["price_changes"]:
                    book = self.books.get(change.get("asset_id"))
                    if book is None or change.get("side") != "SELL":
                        continue
                    price, size = self.level(change)
                    self.updated_at[change["asset_id"]] = time.monotonic()
                    changed = changed or book.get(price, 0) != size
                    if size:
                        book[price] = size
                    else:
                        book.pop(price, None)

        if changed and self.on_update:
            self.on_update()

    async def run(self):
        delay = 1
        while time.monotonic() - self.last_used < 120:
            try:
                async with connect(URL, open_timeout=8, close_timeout=2, ping_interval=None, max_queue=8) as ws:
                    await ws.send(json.dumps({"type": "market", "assets_ids": self.tokens}))
                    ping_at = time.monotonic() + 10
                    pong_by = None
                    while time.monotonic() - self.last_used < 120:
                        now = time.monotonic()
                        if pong_by is not None and now >= pong_by:
                            raise TimeoutError("No PONG from Polymarket")
                        if pong_by is None and now >= ping_at:
                            await ws.send("PING")
                            pong_by = now + 10
                        deadline = pong_by if pong_by is not None else ping_at
                        try:
                            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                                raw = await ws.recv()
                        except TimeoutError:
                            continue
                        if raw in ("PONG", b"PONG"):
                            if pong_by is not None:
                                ping_at, pong_by = pong_by, None
                        else:
                            self.apply(json.loads(raw))
                        delay = 1
            except (OSError, WebSocketException, ValueError, KeyError, TypeError, AttributeError) as exc:
                log.warning("Polymarket WebSocket disconnected: %s", exc)
            finally:
                self.books.clear()
                self.updated_at.clear()
            if time.monotonic() - self.last_used >= 120:
                return
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
