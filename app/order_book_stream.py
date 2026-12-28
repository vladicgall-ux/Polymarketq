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
        self.bids = {}
        self.updated_at = {}
        self.bid_updated_at = {}
        self.ask_source_ms = {}
        self.bid_source_ms = {}
        self.sequence = {}  # per outcome, shared by bid and ask deltas
        self.verified_state = {}  # isolated research: complete sequenced, top-verified state
        self._ask_order = {}  # immutable ordered levels, invalidated on content changes
        self._bid_top = {}    # immutable top ten, separate from timestamps
        self.resync = {}  # outcome -> monotonic time when invalidated
        self.sequence_counts = {"gap": 0, "duplicate": 0, "recovered": 0}
        self.last_used = time.monotonic()
        self.task = asyncio.create_task(self.run())

    def asks(self, token):
        if token in self.books and time.monotonic() - self.updated_at[token] <= 12:
            return list(self._ordered_asks(token))
        return None

    def _ordered_asks(self, token):
        if token not in self._ask_order:
            self._ask_order[token] = tuple(sorted((price,size) for price,size in self.books[token].items() if 0 < price < 1))
        return self._ask_order[token]

    def top_asks(self, token, count=12):
        # Caller separately verifies its stricter frame age. The book itself
        # only contains positive sizes; return a copy to preserve isolation.
        if token not in self.books:
            return []
        return list(self._ordered_asks(token)[:count])

    def top_bids(self, token):
        if token not in self.bids:
            return None
        if token not in self._bid_top:
            self._bid_top[token] = tuple(sorted(self.bids[token].items(),reverse=True)[:10])
        return list(self._bid_top[token])


    @staticmethod
    def level(entry):
        price, size = float(entry["price"]), float(entry["size"])
        if not (0 <= price <= 1 and math.isfinite(size) and size >= 0):
            raise ValueError("Invalid order book level")
        return price, size

    @staticmethod
    def source_ms(event):
        try:
            stamp=float(event.get("timestamp"))
            return int(stamp) if math.isfinite(stamp) and 0<stamp<=time.time()*1000+1000 else None
        except (ValueError,TypeError,OverflowError):
            return None

    @staticmethod
    def _sequence(event):
        """Return (publisher epoch, sequence), or None for legacy snapshots."""
        epoch, seq = event.get("epoch"), event.get("seq")
        if epoch is None and seq is None:
            return None
        if not isinstance(epoch, str) or not epoch or type(seq) is not int or seq < 0:
            raise ValueError("Invalid book sequence")
        return epoch, seq

    def _invalidate(self, token):
        getattr(self, "verified_state", {}).pop(token, None)
        for mapping in (self.books, self.bids, self.updated_at, self.bid_updated_at,
                        self.ask_source_ms, self.bid_source_ms, self.sequence,
                        self._ask_order, self._bid_top):
            mapping.pop(token, None)
        if token not in self.resync:
            self.resync[token] = time.monotonic()
            self.sequence_counts["gap"] += 1
            log.warning("Polymarket WebSocket: missing sequence; rebuilding outcome book")
            return True
        return False

    def apply(self, message):
        if not hasattr(self, "verified_state"):
            self.verified_state = {}
        events = message if isinstance(message, list) else [message]
        changed = False
        requests = set()
        for event in events:
            kind, token = event.get("event_type"), event.get("asset_id")
            source = self.source_ms(event)
            if kind == "book" and token in self.tokens:
                try:
                    position = self._sequence(event)
                except ValueError:
                    if self._invalidate(token): requests.add(token)
                    continue
                previous = self.sequence.get(token)
                # No silent downgrade of an established book. A subscription/recovery
                # snapshot may omit epoch/seq during rollout; _invalidate/reconnect
                # clears the old position, and the next numbered change establishes it.
                if position is None and previous is not None:
                    if self._invalidate(token):requests.add(token)
                    changed=True
                    continue
                if (position and previous and position[0] == previous[0] and position[1] < previous[1]):
                    self.sequence_counts["duplicate"] += 1
                    continue
                if source is not None and any(source < (stamps.get(token) or 0) for stamps in (self.ask_source_ms,self.bid_source_ms)):
                    continue
                first_snapshot = not self.books
                # Validate before publishing either half of the full snapshot.
                asks = {price: size for price, size in map(self.level, event["asks"]) if size}
                bids = {price: size for price, size in map(self.level, event.get("bids", [])) if size}
                if position is not None and position==previous and (
                        asks!=self.books.get(token) or ("bids" in event and bids!=self.bids.get(token))):
                    if self._invalidate(token):requests.add(token)
                    changed=True
                    continue
                if self.books.get(token) != asks:
                    self._ask_order.pop(token,None)
                if self.bids.get(token) != bids or "bids" not in event:
                    self._bid_top.pop(token,None)
                self.books[token] = asks
                self.updated_at[token] = time.monotonic()
                self.ask_source_ms[token] = source
                if "bids" in event:
                    self.bids[token] = bids
                    self.bid_updated_at[token] = self.updated_at[token]
                    self.bid_source_ms[token] = source
                else:
                    self.bids.pop(token, None)
                    self.bid_updated_at.pop(token, None)
                    self.bid_source_ms.pop(token, None)
                if position is None:
                    self.sequence.pop(token, None)
                else:
                    self.sequence[token] = position
                # No effect on the existing book/price path. Only an authoritative
                # numbered full snapshot with both halves establishes this lineage.
                if (position is not None and source is not None and "bids" in event
                        and asks and bids and max(bids) < min(asks)):
                    self.verified_state[token] = (position, source, int(time.time()*1000))
                else:
                    self.verified_state.pop(token, None)
                if self.resync.pop(token, None) is not None:
                    self.sequence_counts["recovered"] += 1
                    requests.discard(token)
                changed = True
                if first_snapshot:
                    log.info("Polymarket WebSocket: first order book received")
            elif kind == "price_change":
                for change in event["price_changes"]:
                    token = change.get("asset_id")
                    if token not in self.tokens or token in self.resync or token not in self.books:
                        continue
                    side = change.get("side")
                    previous = self.sequence.get(token)
                    try:
                        position = self._sequence(change)
                    except ValueError:
                        if self._invalidate(token): requests.add(token)
                        changed = True
                        continue
                    if previous is not None:
                        if (position and position[0] == previous[0] and position[1] <= previous[1]):
                            self.sequence_counts["duplicate"] += 1
                            continue
                        if position is None or position[0] != previous[0] or position[1] != previous[1] + 1:
                            if self._invalidate(token): requests.add(token)
                            changed = True
                            continue
                    if side not in ("BUY", "SELL"):
                        if self._invalidate(token): requests.add(token)
                        changed = True
                        continue
                    books,times,stamps=(self.books,self.updated_at,self.ask_source_ms) if side=="SELL" else (self.bids,self.bid_updated_at,self.bid_source_ms)
                    book = books.get(token)
                    if book is None:
                        if position is not None:
                            if self._invalidate(token): requests.add(token)
                            changed = True
                        continue
                    if source is not None and source < (stamps.get(token) or 0):
                        # A sequenced change that cannot be applied would leave a hole.
                        if position is not None:
                            if self._invalidate(token): requests.add(token)
                            changed = True
                        continue
                    price, size = self.level(change)
                    if position is not None:
                        self.sequence[token] = position
                    times[token] = time.monotonic()
                    stamps[token] = source
                    content_changed = book.get(price, 0) != size
                    if content_changed:
                        (self._ask_order if side=="SELL" else self._bid_top).pop(token,None)
                    changed = changed or content_changed
                    if size:
                        book[price] = size
                    else:
                        book.pop(price, None)
                    # A fresh BUY delta can certify an unchanged ask, but only
                    # from a previously verified full snapshot, consecutive ID,
                    # both reported top prices matching the reconstructed ladders.
                    verified = self.verified_state.get(token)
                    if verified is not None:
                        top_ok = False
                        if (previous == verified[0] and position is not None
                                and position == (previous[0],previous[1]+1) and source is not None
                                and source >= verified[1]):
                            try:
                                ask = min(self.books[token]); bid = max(self.bids[token])
                                top_ok = (bid < ask and abs(float(change['best_ask'])-ask)<1e-10
                                          and abs(float(change['best_bid'])-bid)<1e-10)
                            except (KeyError, ValueError, TypeError):
                                pass
                        if top_ok:
                            self.verified_state[token] = (position, source, int(time.time()*1000))
                        else:
                            self.verified_state.pop(token,None)

        if changed and self.on_update:
            self.on_update()
        return requests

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
                        if any(now - started > 8 for started in self.resync.values()):
                            raise TimeoutError("Missing recovery snapshot")
                        if pong_by is not None and now >= pong_by:
                            raise TimeoutError("No PONG from Polymarket")
                        if pong_by is None and now >= ping_at:
                            await ws.send("PING")
                            pong_by = now + 10
                        deadline = pong_by if pong_by is not None else ping_at
                        if self.resync:
                            deadline = min(deadline, min(self.resync.values()) + 8.01)
                        try:
                            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                                raw = await ws.recv()
                        except TimeoutError:
                            continue
                        if raw in ("PONG", b"PONG"):
                            if pong_by is not None:
                                ping_at, pong_by = pong_by, None
                        else:
                            requests = self.apply(json.loads(raw))
                            if requests:
                                assets = sorted(requests)
                                await ws.send(json.dumps({"operation": "unsubscribe", "assets_ids": assets}))
                                await ws.send(json.dumps({"operation": "subscribe", "assets_ids": assets}))
                        delay = 1
            except (OSError, WebSocketException, ValueError, KeyError, TypeError, AttributeError) as exc:
                log.warning("Polymarket WebSocket disconnected: %s", exc)
            finally:
                self.books.clear()
                self.bids.clear()
                self.updated_at.clear()
                self.bid_updated_at.clear()
                self.ask_source_ms.clear()
                self.bid_source_ms.clear()
                self.sequence.clear()
                self.verified_state.clear()
                self.resync.clear()
                self._ask_order.clear()
                self._bid_top.clear()
            if time.monotonic() - self.last_used >= 120:
                return
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
