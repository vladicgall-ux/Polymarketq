"""Isolated SOL/DOGE capacity check. No account, order or setting writes."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import asyncio
import logging
import math
from pathlib import Path
import sqlite3
import time

import httpx

from . import late15_capacity as capacity, pair15
from .chainlink_feed import ChainlinkFeed
from .late15 import PROBE
from .market_data import GAMMA
from .research15 import Research15, WINDOW, metadata, pair_ready, slug_for

ASSETS = ("SOL", "DOGE")
BASE = ("BTC", "ETH")
OFFSET = 615
DAY = 86400
log = logging.getLogger(__name__)


class AltFeed(ChainlinkFeed):
    # Separate socket and symbol map, never change the existing feeds' subscriptions.
    symbol_map = {"solusd": "SOL", "dogeusd": "DOGE"}

    def __init__(self, credentials, chainlink_key):
        super().__init__(credentials, chainlink_key, twap=True)
        self.symbols = tuple(self.symbol_map)


class Skip(ValueError):
    pass


def market(event, asset, start, *, settle=False):
    slug = slug_for(asset, start)
    if event.get("slug") != slug or len(event.get("markets") or []) != 1:
        raise Skip("нет точного рынка")
    m = event["markets"][0]
    meta = metadata([event], asset, start)
    if (not meta or event.get("resolutionSource", meta["source"]) != meta["source"]
            or any(not token.isdecimal() or not int(token) for token in meta["tokens"].values())):
        raise Skip("источник TWAP или токены")
    for key, expected in (("eventStartTime", start), ("endDate", start+WINDOW)):
        dt = datetime.fromisoformat(m[key].replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.timestamp() != expected:
            raise Skip("границы окна")
    if settle:
        return meta["winner"]
    if (event.get("closed") is True or m.get("closed") is not False
            or m.get("acceptingOrders") is not True or event.get("eventMetadata", {}).get("finalPrice") is not None):
        raise Skip("рынок не открыт")
    name = {"SOL": "Solana", "DOGE": "Dogecoin"}[asset]
    if not meta["official_threshold"] or f"(TWAP) of {name}," not in m["description"]:
        raise Skip("нет порога или правила TWAP")
    fees = m.get("feeSchedule") or {}
    if (m.get("feesEnabled") is not True or not meta["fee"] or meta["fee"][0] <= 0
            or any(isinstance(fees.get(k), bool) for k in ("rate", "exponent"))):
        raise Skip("комиссия не подтверждена")
    minimum = m.get("orderMinSize")
    if isinstance(minimum, bool) or not minimum or not 0 < float(minimum) < math.inf:
        raise Skip("минимальный объём неизвестен")
    meta["minimum"] = float(minimum)
    return meta


def assess(frame, tick, meta, start):
    ms = frame["received_ms"]
    if not tick or not 0 <= ms-tick[0]*1000 <= 2000 or not 0 < tick[1] < math.inf:
        raise Skip("нет свежего TWAP")
    threshold = meta["official_threshold"]
    if tick[1] == threshold:
        raise Skip("TWAP на пороге")
    side = "up" if tick[1] > threshold else "down"
    if not pair15.fresh(frame, start):
        raise Skip("нет двух свежих стаканов")
    up, down = (min(frame["books"][s]["asks"])[0] for s in pair15.SIDES)
    if not 1-1e-12 <= up+down <= 1.03+1e-12:
        raise Skip("несогласованные стаканы")
    for book in frame["books"].values():
        if not book["bids"] or not 0 <= min(book["asks"])[0]-max(book["bids"])[0] <= .030000000001:
            raise Skip("спред или нет bid")
    cost, reason = capacity.quote(frame, side, meta["fee"])
    if reason:
        raise Skip(capacity.REASONS[reason])
    if capacity.STAKE/cost < meta["minimum"]:
        raise Skip("ниже минимума рынка")
    return side, cost


async def lookup(client, asset, start, *, settle=False):
    response = await client.get(f"{GAMMA}/events/slug/{slug_for(asset, start)}")
    response.raise_for_status()
    return market(response.json(), asset, start, settle=settle)


class Observer:
    def __init__(self, research_path, *, enabled=False, feed=None):
        self.base = Path(research_path)
        self.path = self.base.with_name("alt15.sqlite3")
        self.enabled, self.feed = enabled, feed
        self.books = Research15(self.base)  # only its public book reader, no spot fallback
        self.error = None

    def tick(self, asset, start, now):
        if not self.feed:
            raise Skip("нет подключения TWAP")
        return self.feed.research_snapshot(asset, start, now)["decision"]

    async def inspect(self, client, asset, start):
        phase = "Gamma"
        try:
            meta = await lookup(client, asset, start)
            if not self.tick(asset, start, time.time()):
                raise Skip("нет свежего TWAP")
            phase = "CLOB"
            first = await self.books.frame(client, asset, meta)
            at = first["received_ms"]
            if not OFFSET*1000 <= at-start*1000 < (OFFSET+30)*1000:
                raise Skip("опоздание замера")
            tick = self.tick(asset, start, at/1000)
            side, cost = assess(first, tick, meta, start)
            ready = math.ceil(time.time()*1000)
            if not 0 <= ready-at <= 2000:
                raise Skip("опоздание сигнала")
            await asyncio.sleep(6)
            second = await self.books.frame(client, asset, meta)
            after = second["received_ms"]
            later = self.tick(asset, start, after/1000)
            direction, paid = assess(second, later, meta, start)
            if (not pair_ready(first, second, meta["fee"])
                    or any(b["stamp_ms"] < ready+5000 for b in second["books"].values())
                    or later[0]*1000 < ready+5000):
                raise Skip("задержка или нет обновления")
            if direction != side or paid > cost+.020000000001:
                raise Skip("смена стороны или рост цены")
            return (None, side, at, after, paid)
        except Skip as exc:
            why = str(exc)
        except httpx.HTTPStatusError as exc:
            why = f"{phase} HTTP {exc.response.status_code}"
        except httpx.HTTPError:
            why = f"{phase} недоступен"
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError, IndexError):
            why = f"{phase} некорректные данные"
        return (why, None, None, None, None)

    def work(self, start):
        with closing(sqlite3.connect(self.path, timeout=1)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS samples(
                asset TEXT, start INTEGER, reason TEXT, side TEXT, signal_ms INTEGER,
                fill_ms INTEGER, cost REAL, winner TEXT, known INTEGER, checked INTEGER DEFAULT 0,
                PRIMARY KEY(asset,start))""")
            db.execute("DELETE FROM samples WHERE start<?", (start-2*DAY,))
            done = {a for a, in db.execute("SELECT asset FROM samples WHERE start=?", (start,))}
            pending = db.execute("""SELECT asset,start FROM samples WHERE start<? AND side IS NOT NULL
                AND known IS NULL ORDER BY checked,start DESC LIMIT 4""", (start,)).fetchall()
        return [a for a in ASSETS if a not in done], pending

    def save(self, rows, results, now):
        with closing(sqlite3.connect(self.path, timeout=1)) as db, db:
            db.executemany("""INSERT OR IGNORE INTO samples
                (asset,start,reason,side,signal_ms,fill_ms,cost) VALUES (?,?,?,?,?,?,?)""", rows)
            for asset, start, winner in results:
                if winner not in pair15.SIDES or now < start+WINDOW:
                    winner = None
                db.execute("""UPDATE samples SET checked=?,winner=?,known=?
                    WHERE asset=? AND start=? AND known IS NULL AND side IS NOT NULL""",
                           (now, winner, now if winner else None, asset, start))

    async def cycle(self, client, start):
        assets, pending = await asyncio.to_thread(self.work, start)
        if assets and OFFSET <= time.time()-start < OFFSET+30:
            data = await asyncio.gather(*(self.inspect(client, a, start) for a in assets))
            await asyncio.to_thread(self.save, [(a, start, *row) for a, row in zip(assets, data)],
                                    [], int(time.time()))
        results = []
        for asset, old in pending:
            try:
                winner = await lookup(client, asset, old, settle=True)
            except (httpx.HTTPError, KeyError, ValueError, TypeError, AttributeError, OverflowError, IndexError):
                winner = None
            results.append((asset, old, winner))
        if results:
            await asyncio.to_thread(self.save, [], results, int(time.time()))

    async def run(self):
        if not self.enabled:
            return
        async with httpx.AsyncClient(timeout=4, limits=httpx.Limits(max_connections=4)) as client:
            while True:
                now = time.time()
                start = int(now)//WINDOW*WINDOW
                if now-start >= OFFSET+30:
                    start += WINDOW
                await asyncio.sleep(max(0., start+OFFSET-now))
                try:
                    await self.cycle(client, start)
                    self.error = None
                except Exception as exc:
                    self.error = type(exc).__name__
                    log.warning("alt15: %s", self.error)
                await asyncio.sleep(max(1., start+WINDOW+OFFSET-time.time()))

    def report(self, now=None):
        now = int(time.time()) if now is None else int(now)
        end = now//WINDOW*WINDOW
        lines = ["SOL и DOGE · наблюдение 15m · 96 завершённых интервалов",
                 "Включено" if self.enabled else "Сбор выключен"]
        if self.enabled and not self.feed:
            lines.append("Нет подключения Chainlink TWAP. Только проверка данных Gamma.")
        if self.error:
            lines.append("Ошибка сбора · "+self.error)
        if not self.path.exists():
            return "\n".join(lines+["Журнал наблюдений пока пуст."])
        try:
            with closing(sqlite3.connect(self.path.resolve().as_uri()+"?mode=ro", uri=True, timeout=1)) as db:
                rows = db.execute("""SELECT asset,start,reason,side,winner,known,cost FROM samples
                    WHERE start>=? AND start<?""", (end-DAY,end)).fetchall()
        except sqlite3.Error:
            return "\n".join(lines+["Журнал наблюдений недоступен."])
        observed, fills, closed = set(), set(), set()
        for asset in ASSETS:
            reasons = Counter()
            count = entered = resolved = wins = 0
            net = 0.
            for a, start, why, side, winner, known, cost in rows:
                if a != asset:
                    continue
                observed.add((a,start))
                count += 1
                if why:
                    reasons[why] += 1
                    continue
                entered += 1
                fills.add((a,start))
                if known and start+WINDOW <= known <= now and winner in pair15.SIDES:
                    closed.add((a,start))
                    resolved += 1
                    wins += side == winner
                    net += capacity.STAKE*((side == winner)/cost-1)
            lines.append(f"{asset} · замеров {count}/96 · имитаций {entered} · исходов {resolved} · ждут {entered-resolved}")
            if resolved:
                lines.append(f"Побед {wins}/{resolved} · итог ${net:+.2f} · ROI {net/(capacity.STAKE*resolved):+.2%}")
            lines.extend(f"  {why} × {n}" for why,n in reasons.most_common())
        lines.append("Сравнение с одним PAPER Late15 TWAP")
        try:
            with closing(sqlite3.connect(self.base.resolve().as_uri()+"?mode=ro", uri=True, timeout=1)) as db:
                db.execute("BEGIN")
                checks = {(a,t//WINDOW*WINDOW) for a,t in db.execute(
                    "SELECT asset,stamp FROM late15_probe_checks WHERE stamp>=? AND stamp<?", (end-DAY,end))}
                base = {(a,t): k for a,t,k in db.execute("""SELECT asset,start,known FROM late15
                    WHERE model=? AND watch=0 AND status='paper' AND qty>0 AND start>=? AND start<?""",
                                                         (PROBE,end-DAY,end)) if a in BASE}
        except sqlite3.Error:
            lines.append("Журнал BTC/ETH недоступен. Прирост неизвестен.")
        else:
            for a in BASE:
                entries = [(t,k) for (asset,t),k in base.items() if asset == a]
                n = sum(k is not None and t+WINDOW <= k <= now for t,k in entries)
                lines.append(f"{a} · входов {len(entries)} · закрыто {n}")
            common = {t for t in range(end-DAY,end,WINDOW)
                      if all((a,t) in observed for a in ASSETS) and all((a,t) in checks for a in BASE)}
            lines.append(f"Общих интервалов с проверками всех четырёх активов {len(common)}/96")
            if common:
                busy = {t for a,t in base}
                # Fixed tie-break before observing outcomes. Never swap in a faster resolution.
                extra = {}
                for asset in ASSETS:
                    for t in common-busy:
                        if (asset,t) in fills:
                            extra.setdefault(t, asset)
                settled = {(a,t) for t,a in extra.items() if (a,t) in closed}
                lines.append(f"Имитаций SOL/DOGE в общих интервалах {sum(t in common for a,t in fills)}")
                lines.append(f"Новых интервалов без входов BTC/ETH +{len(extra)}, с исходом +{len(settled)}")
                for a in ASSETS:
                    lines.append(f"{a} · из них +{sum(x == a for x in extra.values())}, "
                                 f"с исходом +{sum(x == a for x,_ in settled)}")
            else:
                lines.append("Нет общей выборки для оценки прироста.")
        lines.append("Имитации вне счёта. Один кандидат на интервал, при совпадении приоритет у SOL.")
        return "\n".join(lines)
