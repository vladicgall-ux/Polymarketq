"""Polymarket: рынки «{asset}-updown-5m-{epoch}» (Gamma API), стакан (CLOB), итог рынка."""
from __future__ import annotations

import asyncio
from heapq import nsmallest
from collections import Counter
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
        if isinstance(schedule["rate"], bool) or isinstance(schedule["exponent"], bool):
            return None
        rate, exponent = float(schedule["rate"]), float(schedule["exponent"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if math.isfinite(rate) and math.isfinite(exponent) and 0 <= rate <= 1 and exponent > 0:
        return rate, exponent
    return None


def _public_opening(ev):
    """Official opening reference only; never use the final price in a live sample."""
    try:
        value = (ev.get("eventMetadata") or {}).get("priceToBeat")
        if isinstance(value, bool):
            return None
        value = float(value)
        return value if math.isfinite(value) and value > 0 else None
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None


def parse_event(ev: dict):
    if not isinstance(ev,dict):
        return None
    markets = ev.get("markets") or []
    slug = ev.get("slug") or ""
    if not isinstance(markets,list) or not markets or not isinstance(slug,str):
        return None
    if len(markets)==1:
        m=markets[0]
    else:
        matches=[m for m in markets if isinstance(m,dict) and m.get("slug")==slug and slug]
        if len(matches)!=1:return None
        m=matches[0]
    if not isinstance(m,dict):return None
    # Gamma protocol V2 uses position IDs; a migrated market can contain both.
    # Preserve old responses that predate the version field only if clearly legacy.
    version = m.get("version")
    if version == "v2":
        tokens = m.get("positionIds")
        if not isinstance(tokens, list):
            return None
    elif version == "v1" or ("version" not in m and not m.get("positionIds")):
        tokens = _jl(m.get("clobTokenIds"), [])
    else:
        return None
    outcomes = _jl(m.get("outcomes"), [])
    # Never assume missing labels or truncate an ambiguous market.
    if (len(tokens)!=2 or len(outcomes)!=2 or
            any(not isinstance(t,(str,int)) or isinstance(t,bool) or not str(t).strip() for t in tokens)
            or len(set(map(str,tokens)))!=2
            or any(not isinstance(o,str) for o in outcomes)
            or {o.casefold() for o in outcomes}!={"up","down"}):
        return None
    if m.get("closed") is not None and type(m["closed"]) is not bool:
        return None
    resolution=m.get("resolutionStatus") or m.get("umaResolutionStatus")
    tradable=(m.get("active") is True and m.get("closed") is False
              and m.get("archived") is False and m.get("acceptingOrders") is True
              and m.get("enableOrderBook") is True
              and (resolution is None or str(resolution).casefold() in ("active","initialized")))
    return {"tradable": tradable, "slug": slug, "title": ev.get("title") or m.get("question") or slug,
            "tokens": [str(t) for t in tokens[:2]], "outcomes": [str(o) for o in outcomes[:2]],
            "closed": bool(m.get("closed")), "prices": _jl(m.get("outcomePrices"), []),
            "resolution_status": m.get("resolutionStatus") or m.get("umaResolutionStatus"),
            "fee_schedule": market_fee(m),
            "opening_reference": _public_opening(ev),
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
    if status is None and str(meta.get("resolution_source","")).endswith("-usd-twap-60s-streams"):
        return None  # binary quote alone is not a confirmed official TWAP result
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
    if any(a[0]==b[0] for a,b in zip(out,out[1:])):
        return []  # aggregated CLOB levels must be unique; no double-counted liquidity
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
        self._reference_openings = {}
        self._reference_retry = {}
        self._sequence_totals = Counter()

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
        meta = parse_event(data[0])
        if meta:
            self._remember_reference(slug, meta, time.time())
        return meta

    def _remember_reference(self, slug, meta, received):
        """Archive when the official opening was first available, never backfill."""
        try:
            asset, _, _, raw_start = slug.split("-")
            start = int(raw_start)
        except (ValueError, TypeError):
            return
        if (asset not in ("btc", "eth") or slug != slug_for(asset,start)
                or not start <= received < start + config.WINDOW_SECONDS
                or meta.get("closed")
                or meta.get("resolution_source") != f"https://data.chain.link/streams/{asset}-usd-twap-60s-streams"):
            return
        value = meta.get("opening_reference")
        if value is not None:
            self._reference_openings.setdefault(slug, (value, received))
        cutoff = received - 900
        self._reference_openings = {k:v for k,v in self._reference_openings.items() if v[1] >= cutoff}

    def reference_opening(self, asset, epoch, observed):
        value = self._reference_openings.get(slug_for(asset, epoch))
        return value if value and epoch <= value[1] <= observed else None

    async def _reference_prefetch(self, asset, epoch, now):
        slug = slug_for(asset, epoch)
        if slug in self._reference_openings or self._reference_retry.get(slug, 0) > now:
            return
        self._reference_retry[slug] = now + 10
        self._reference_retry = {k:v for k,v in self._reference_retry.items() if v >= now - 900}
        try:
            async with asyncio.timeout(1.5):
                await self._event(slug)
        except Exception as exc:
            log.debug("Gamma opening reference unavailable: %s", type(exc).__name__)

    async def event(self, slug: str):
        now = time.time()
        hit = self._cache.get(slug)
        if hit and now - hit[0] < (2 if hit[1].get("tradable") is False and not hit[1].get("closed") else 120):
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
            epoch = window_epoch(now)
            boundary = epoch + config.WINDOW_SECONDS
            # Refresh an opening reference missed by the pre-start cache,
            # outside the event/quote processing path and at bounded frequency.
            if 0 <= now-epoch <= 100:
                assets = [a for a in settings.get("assets").split(",") if a in ("BTC", "ETH")]
                await asyncio.gather(*(self._reference_prefetch(asset, epoch, now) for asset in assets))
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
        self._sequence_totals.update(getattr(stream, "sequence_counts", {}))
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

    def fast_path_ready(self, asset):
        """Cache-only advisory: extra spot events do not wake a cold market path."""
        now, mono = time.time(), time.monotonic()
        hit = self._cache.get(slug_for(asset, window_epoch(now)))
        # Brief reserve for the existing 100ms event floor. A stall could still
        # expire data before dispatch; the normal freshness gates still apply.
        if not hit or not 0 <= now-hit[0] < 119.8:
            return False
        meta = hit[1]
        if meta.get("closed") or not meta.get("tradable"):
            return False
        stream = self._streams.get(asset.lower())
        if not stream or stream.task.done() or stream.tokens != tuple(meta["tokens"]):
            return False
        for token in stream.tokens:
            stamp = self._seen(now*1000, stream.ask_source_ms.get(token))
            age = mono-stream.updated_at.get(token, -math.inf)
            if (token in stream.books and stamp is not None
                    and 0 <= now*1000-stamp <= 1800 and 0 <= age <= 1.8):
                continue
            cached = self._rest_books.get(token)
            if (cached and cached[0] is not None and 0 <= now*1000-cached[0] <= 1800
                    and 0 <= mono-cached[1] <= .8):
                continue
            return False
        return True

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
                top_bids = stream.top_bids(token) if hasattr(stream,"top_bids") else sorted(bids.items(),reverse=True)[:10]
                self._bid_snapshot[token]=(min(bid_source,int(now_ms-(now_mono-bid_at)*1000)),top_bids)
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
        if stream is None or stream.task.done():
            return {}
        now, wall = time.monotonic(), time.time()*1000
        frames = {}
        # Local receipt alone cannot establish source freshness (a reconnect
        # or delayed packet may be received now but already obsolete). Keep
        # the 150ms receipt bound and the same 2s venue bound as normal entry.
        for token, levels in stream.books.items():
            received = stream.updated_at.get(token)
            seen = self._seen(wall, stream.ask_source_ms.get(token))
            if received is None or not 0 <= now-received <= .15 or seen is None or not 0 <= wall-seen <= 2000:
                continue
            frames[token] = (received, stream.top_asks(token,12) if hasattr(stream,"top_asks") else
                             nsmallest(12, ((p, size) for p, size in levels.items() if 0 < p < 1 and size > 0)))
        return frames

    def verified_smart_book(self, asset, up_token, down_token, observed):
        """Independent PAPER-only evidence; never repairs or refreshes legacy quotes."""
        stream = self._streams.get(asset.lower())
        if stream is None or stream.task.done() or set(stream.tokens)!={up_token,down_token}:
            return None
        out = {"book_seen_ms": {}, "bid_snapshot": {}}
        for side,token in (("up",up_token),("down",down_token)):
            proof = getattr(stream,"verified_state",{}).get(token)
            if not proof or token in stream.resync or proof[0]!=stream.sequence.get(token):
                return None
            _,source,received=proof
            stamp=int(observed*1000)
            if not (0<=stamp-source<=2000 and 0<=stamp-received<=2000):
                return None
            asks=stream.top_asks(token,10); bids=stream.top_bids(token)
            if not asks or not bids or not 0<bids[0][0]<asks[0][0]<1:
                return None
            seen=min(source,received)
            out[side+"_asks"]=asks
            out["book_seen_ms"][side]=seen
            out["bid_snapshot"][side]=(seen,bids)
        return out

    def sequence_health(self):
        counts = self._sequence_totals.copy()
        active = 0
        pending = 0
        unsequenced = 0
        awaiting = 0
        for stream in (*self._streams.values(), *self._warm_streams.values()):
            counts.update(getattr(stream, "sequence_counts", {}))
            books = set(getattr(stream, "books", {}))
            sequence = set(getattr(stream, "sequence", {}))
            active += len(sequence)
            pending += len(getattr(stream, "resync", {}))
            unsequenced += len(books - sequence)
            awaiting += len(set(getattr(stream, "tokens", ())) - books)
        return {"tracked": active, "pending": pending, "unsequenced": unsequenced,
                "awaiting": awaiting, **counts}

    def book_seen_ms(self, token: str):
        return self._book_seen.get(token)

    @staticmethod
    def book_pair_fresh(stamps, observed):
        # Stamps must belong to the exact returned frames, not a mutable later
        # quote. Use the existing research boundary at causal evaluation time.
        return len(stamps)==2 and all(isinstance(s,(int,float)) and not isinstance(s,bool) and math.isfinite(s)
                   and 0 <= observed*1000-s <= 2000 for s in stamps)

    async def resolve(self, slug: str):
        return winner(await self._event(slug))
