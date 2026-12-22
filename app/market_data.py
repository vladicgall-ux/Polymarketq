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
            "resolution_status": m.get("resolutionStatus") or m.get("umaResolutionStatus"),
            "fee_schedule": market_fee(m),
            "resolution_source": m.get("resolutionSource") or ev.get("resolutionSource"),
            "chainlink": any("chainlink" in str(source).lower() for source in
                             (m.get("resolutionSource"), ev.get("resolutionSource"), m.get("description"),
                              ev.get("description"))),
            "url": f"https://polymarket.com/event/{slug}"}


def winner(meta: dict):
    """Название выигравшего исхода или None, если рынок ещё не разрешён."""
    if not meta or not meta.get("closed"):
        return None
    status = meta.get("resolution_status")
    if status is not None and str(status).lower() != "resolved":
        return None
    try:
        labels = meta["outcomes"]
        prices = [float(x) for x in meta["prices"]]
        if len(labels) != 2 or {x.lower() for x in labels} != {"up", "down"} or len(prices) != 2:
            return None
        # A closed (not necessarily resolved) market can still quote 99¢.
        # Only an unambiguous binary terminal payout is safe to settle.
        if not all(math.isfinite(x) and 0 <= x <= 1 for x in prices):
            return None
        if not (math.isclose(max(prices),1.,abs_tol=1e-9,rel_tol=0.) and
                math.isclose(min(prices),0.,abs_tol=1e-9,rel_tol=0.)):
            return None
        return labels[prices.index(max(prices))]
    except (TypeError, ValueError, KeyError, AttributeError):
        return None



def parse_asks(book: dict):
    out = []
    for lvl in (book or {}).get("asks") or []:
        try:
            p, s = float(lvl["price"]), float(lvl["size"])
        except (KeyError, TypeError, ValueError):
            continue
        if 0 < p < 1 and math.isfinite(s) and s > 0:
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
        self._bid_snapshot = {}
        self._rest_books = {}
        self._rest_retry = {}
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
        if not isinstance(data,list) or not data or data[0].get("slug") != slug:
            return None
        return parse_event(data[0])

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
            self._bid_snapshot.pop(token, None)
            self._rest_books.pop(token, None)
            self._rest_retry.pop(token, None)
        self._retired_streams.add(stream.task)
        stream.task.add_done_callback(self._retired_streams.discard)
        stream.task.cancel()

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

    @staticmethod
    def _seen(received, raw):
        """Do not manufacture freshness when exchange time is absent or invalid."""
        try:
            stamp = float(raw)
            if not math.isfinite(stamp) or stamp <= 0 or stamp > received+1000:
                return None
            return int(min(received,stamp))
        except (TypeError,ValueError,OverflowError):
            return None

    async def book_asks(self, token: str):
        now_mono = time.monotonic()
        now_ms = time.time()*1000
        legacy = None
        # Research rejects quotes older than 2 seconds. Previously WS cache
        # returned data for up to 12 seconds without trying the REST reserve.
        for stream in self._streams.values():
            asks = stream.asks(token)
            if asks is None:
                continue
            age = max(0,now_mono-stream.updated_at[token])
            if age > 2:
                continue
            source=getattr(stream,"ask_source_ms",{}).get(token)
            stamp=self._seen(now_ms,source)
            if stamp is None:
                # Try REST before falling back to an unverified legacy
                # quote for display. It will never pass the research gate.
                legacy=asks
                continue
            if now_ms-stamp>2000:
                continue
            self._book_seen[token] = min(stamp,int(now_ms-age*1000))
            bids = getattr(stream,"bids",{}).get(token)
            bid_at = getattr(stream,"bid_updated_at",{}).get(token)
            bid_source=self._seen(now_ms,getattr(stream,"bid_source_ms",{}).get(token))
            if (bids is not None and bid_at is not None and 0 <= now_mono-bid_at <= 2
                    and bid_source is not None and 0 <= now_ms-bid_source <= 2000):
                self._bid_snapshot[token]=(min(bid_source,int(now_ms-(now_mono-bid_at)*1000)),sorted(bids.items(),reverse=True)[:10])
            else:
                self._bid_snapshot.pop(token,None)
            return asks

        # A short cache/backoff avoids a REST flood if the WS becomes quiet.
        cached = self._rest_books.get(token)
        if cached and cached[0] is not None and 0<=now_ms-cached[0]<=2000 and now_mono-cached[1]<=1:
            self._book_seen[token]=cached[0]
            self._bid_snapshot[token]=(cached[0],cached[3])
            return cached[2]
        if self._rest_retry.get(token,0)>now_mono:
            self._book_seen.pop(token,None)
            self._bid_snapshot.pop(token,None)
            return legacy or []
        self._rest_retry[token]=now_mono+1
        async with asyncio.timeout(2):
            r=await self.client.get(f"{CLOB}/book",params={"token_id":token})
        r.raise_for_status()
        data=r.json()
        received=time.time()*1000
        if data.get("asset_id") is not None and str(data["asset_id"]) != token:
            self._book_seen.pop(token,None);self._bid_snapshot.pop(token,None)
            return []
        seen=self._seen(received,data.get("timestamp"))
        asks=parse_asks(data)
        bids=sorted(parse_asks({"asks":data.get("bids") or []}),reverse=True)[:10]
        # Unknown timestamps remain unknown; historical filters fail closed.
        self._book_seen[token]=seen
        self._bid_snapshot[token]=(seen,bids)
        if seen is not None and received-seen>2000:
            return []
        self._rest_books[token]=(seen,time.monotonic(),asks,bids)
        if len(self._rest_retry)>128:
            cutoff=time.monotonic()-120
            self._rest_retry={k:v for k,v in self._rest_retry.items() if v>cutoff}
            self._rest_books={k:v for k,v in self._rest_books.items() if v[1]>cutoff}
        return legacy if seen is None and not asks and legacy else asks

    def book_bids_snapshot(self, token):
        row=self._bid_snapshot.get(token)
        if not row or row[0] is None or not 0<=time.time()*1000-row[0]<=2000:
            return None
        return row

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
