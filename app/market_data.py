"""Polymarket: рынки «{asset}-updown-5m-{epoch}» (Gamma API), стакан (CLOB), итог рынка."""
from __future__ import annotations

import asyncio
from heapq import nsmallest
import json
import logging
import math
import time

from . import config

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
log = logging.getLogger(__name__)


def window_epoch(now: float | None = None) -> int:
    n = int(time.time() if now is None else now)
    return n // config.WINDOW_SECONDS * config.WINDOW_SECONDS


def slug_for(asset: str, epoch: int) -> str:
    return f"{asset.lower()}-updown-5m-{epoch}"


def _jl(v, default=None):
    if isinstance(v, list):
        return v
    if isinstance(v, str):
        try:
            x = json.loads(v)
            return x if isinstance(x, list) else default
        except ValueError:
            return default
    return default


def market_fee(m):
    if m.get("feesEnabled") is False:
        return (0.0, 1.0)
    schedule = m.get("feeSchedule") or {}
    try:
        rate, exponent = float(schedule["rate"]), float(schedule["exponent"])
    except (KeyError, TypeError, ValueError):
        return None
    if math.isfinite(rate) and math.isfinite(exponent) and 0 <= rate <= 1 and exponent > 0:
        return rate, exponent
    return None


def parse_event(ev: dict):
    markets = (ev or {}).get("markets") or []
    if not markets:
        return None
    m = markets[0]
    tokens = _jl(m.get("clobTokenIds"), [])
    outcomes = _jl(m.get("outcomes"), ["Up", "Down"])
    if len(tokens) < 2 or len(outcomes) < 2:
        return None
    slug = ev.get("slug") or ""
    return {"slug": slug, "title": ev.get("title") or m.get("question") or slug,
            "tokens": [str(t) for t in tokens[:2]], "outcomes": [str(o) for o in outcomes[:2]],
            "closed": bool(m.get("closed")), "prices": _jl(m.get("outcomePrices"), []),
            "fee_schedule": market_fee(m),
            "resolution_source": m.get("resolutionSource") or ev.get("resolutionSource"),
            "chainlink": any("chainlink" in str(source).lower() for source in
                             (m.get("resolutionSource"), ev.get("resolutionSource"), m.get("description"),
                              ev.get("description"))),
            "url": f"https://polymarket.com/event/{slug}"}


def winner(meta: dict):
    """Название выигравшего исхода или None, если рынок ещё не разрешён."""
    if not meta or not meta["closed"]:
        return None
    try:
        prices = [float(x) for x in meta["prices"]]
    except (TypeError, ValueError):
        return None
    if len(prices) < 2 or max(prices) < 0.99:
        return None
    return meta["outcomes"][prices.index(max(prices))]


def parse_asks(book: dict):
    out = []
    for lvl in (book or {}).get("asks") or []:
        try:
            p, s = float(lvl["price"]), float(lvl["size"])
        except (KeyError, TypeError, ValueError):
            continue
        if 0 < p < 1 and s > 0:
            out.append((p, s))
    out.sort()
    return out


class MarketData:
    def __init__(self, on_update=None):
        import httpx  # ленивый импорт
        self.client = httpx.AsyncClient(timeout=8, headers={"User-Agent": "gallyam-ai-poly/2.0"})
        self.on_update = on_update
        self._cache: dict = {}
        self._streams = {}
        self._warm_streams = {}
        self._book_seen = {}
        self._retired_streams = set()

    async def close(self):
        tasks = [s.task for s in (*self._streams.values(), *self._warm_streams.values())] + list(self._retired_streams)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._streams.clear()
        self._warm_streams.clear()
        await self.client.aclose()

    async def _event(self, slug: str):
        r = await self.client.get(f"{GAMMA}/events", params={"slug": slug})
        r.raise_for_status()
        data = r.json()
        return parse_event(data[0]) if isinstance(data, list) and data else None

    async def event(self, slug: str):
        now = time.time()
        hit = self._cache.get(slug)
        if hit and now - hit[0] < 120:
            self._subscribe(slug, hit[1])
            return hit[1]
        meta = await self._event(slug)
        if meta:
            self._cache[slug] = (now, meta)
            self._subscribe(slug, meta)
        for k in [k for k, v in self._cache.items() if now - v[0] > 900]:
            del self._cache[k]
        return meta

    async def prefetch_next(self, settings):
        while True:
            now = time.time()
            boundary = window_epoch(now) + config.WINDOW_SECONDS
            if boundary - now <= 15:
                try:
                    assets = settings.get("assets").split(",")
                    await asyncio.gather(*(self._prefetch(slug_for(asset, boundary)) for asset in assets))
                except Exception:
                    log.exception("Gamma prefetch failed")
            await asyncio.sleep(min(3, max(0.1, boundary - time.time())))

    async def _prefetch(self, slug):
        hit = self._cache.get(slug)
        if hit and time.time() - hit[0] < 120:
            self._warm(slug, hit[1])
            return
        try:
            async with asyncio.timeout(1.5):
                meta = await self._event(slug)
        except Exception as exc:
            log.debug("Gamma prefetch %s: %s", slug, type(exc).__name__)
            return
        if meta and not meta["closed"]:
            self._cache[slug] = (time.time(), meta)
            self._warm(slug, meta)

    def _retire(self, stream):
        for token in stream.tokens:
            self._book_seen.pop(token, None)
        self._retired_streams.add(stream.task)
        stream.task.add_done_callback(self._retired_streams.discard)
        stream.task.cancel()
        for token in stream.tokens:
            self._book_seen.pop(token, None)

    def _warm(self, slug, meta):
        from .order_book_stream import OrderBookStream

        if meta["closed"]:
            return
        asset = slug.partition("-")[0]
        tokens = tuple(meta["tokens"])
        active = self._streams.get(asset)
        if active and active.tokens == tokens and not active.task.done():
            return
        warm = self._warm_streams.get(asset)
        if warm and warm.tokens == tokens and not warm.task.done():
            return
        if warm:
            self._retire(warm)
        self._warm_streams[asset] = OrderBookStream(tokens)

    def _subscribe(self, slug, meta):
        from .order_book_stream import OrderBookStream

        asset = slug.partition("-")[0]
        stream = self._streams.get(asset)
        tokens = tuple(meta["tokens"])
        if stream and stream.tokens == tokens and not stream.task.done() and not meta["closed"]:
            stream.last_used = time.monotonic()
            return
        if stream:
            self._streams.pop(asset)
            self._retire(stream)
        if not meta["closed"]:
            def notify():
                if self.on_update:
                    self.on_update(asset.upper())

            warm = self._warm_streams.get(asset)
            if warm and warm.tokens == tokens:
                self._warm_streams.pop(asset)
                if not warm.task.done():
                    warm.last_used = time.monotonic()
                    warm.on_update = notify
                    self._streams[asset] = warm
                    return
            self._streams[asset] = OrderBookStream(tokens, notify)

    async def book_asks(self, token: str):
        for stream in self._streams.values():
            asks = stream.asks(token)
            if asks is not None:
                self._book_seen[token] = int((time.time() - max(0, time.monotonic() - stream.updated_at[token])) * 1000)
                return asks
        r = await self.client.get(f"{CLOB}/book", params={"token_id": token})
        r.raise_for_status()
        data = r.json()
        received = time.time() * 1000
        try:
            server_ts = float(data.get("timestamp"))
        except (TypeError, ValueError):
            server_ts = received
        self._book_seen[token] = int(min(received, server_ts) if math.isfinite(server_ts) and server_ts > 0 else received)
        return parse_asks(data)

    def cached_book_frame(self, asset):
        stream = self._streams.get(asset.lower())
        if stream is None:
            return {}
        now = time.monotonic()
        # Do not reuse stale cached books as a fresh update for the other outcome.
        return {token: (stream.updated_at[token],
                        nsmallest(12, ((p, size) for p, size in levels.items() if 0 < p < 1 and size > 0)))
                for token, levels in stream.books.items() if now - stream.updated_at[token] <= .15}

    def book_seen_ms(self, token: str):
        return self._book_seen.get(token)

    async def resolve(self, slug: str):
        return winner(await self._event(slug))
