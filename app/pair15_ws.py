"""Read-only 15m order-book monitor. Saves aggregates, never orders or balances."""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import closing
import json
import logging
import math
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .execution import fee_per_share
from .order_book_stream import URL, OrderBookStream
from .pair15 import EPS, LOT, RESERVE, fill, schedule
from .research15 import ASSETS, KEEP, WINDOW

FRESH_MS = 2000
FLUSH_S = 10
PHASES = ("raw", "fee", "net")
log = logging.getLogger(__name__)


REASONS = {
    "future": "метка времени из будущего",
    "pre_window": "метка до начала рынка",
    "stale": "задержка ≥2 с",
    "ask": "расхождение лучшей цены",
    "pong": "нет PONG",
    "socket": "сеть/WebSocket",
    "invalid": "некорректное сообщение",
}


class BookReject(ValueError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def reconnect_reason(exc):
    if isinstance(exc, BookReject):
        return exc.reason
    if isinstance(exc, (OSError, httpx.HTTPError, WebSocketException)):
        return "socket"
    return "invalid"


def now_ms():
    return time.time_ns() // 1_000_000


class Watch:
    def __init__(self, start, tokens, fee):
        self.start_ms, self.end_ms = start * 1000, (start + WINDOW) * 1000
        self.tokens = set(tokens)
        self.fee = fee
        self.books = {}
        self.ask_updates = {}
        self.costs = {}
        self.tallies = Counter()
        self.opened = {}
        self.cursor = self.start_ms
        self.until = None
        self.connected = False
        self.tallies["diagnostic_version"] = 1

    def begin(self, stamp):
        self.advance(stamp)
        self.connected = True

    def _close(self, phase, stamp, censored):
        if phase not in self.opened:
            return
        duration = stamp - self.opened.pop(phase)
        self.tallies[f"{phase}_max"] = max(self.tallies[f"{phase}_max"], duration)
        self.tallies[f"{phase}_cut"] += censored
        for threshold in (250, 1000, 5000):
            self.tallies[f"{phase}_{threshold}"] += duration >= threshold

    def advance(self, stamp):
        stamp = min(max(stamp, self.cursor), self.end_ms)
        if self.connected:
            self.tallies["connected_ms"] += stamp - self.cursor
        if self.until is not None:
            end = min(self.until, stamp)
            covered = max(0, end - self.cursor)
            self.tallies["covered_ms"] += covered
            if self.connected:
                self.tallies["connected_covered_ms"] += covered
            if stamp >= self.until:
                for phase in PHASES:
                    self._close(phase, end, True)
                self.until = None
        self.cursor = stamp

    def disconnect(self, stamp):
        self.advance(stamp)
        self.connected = False
        self.books.clear()
        self.ask_updates.clear()
        self.costs.clear()
        self.until = None
        for phase in PHASES:
            self._close(phase, self.cursor, True)

    def _book(self, event, token, stamp):
        levels = dict((p, n) for p, n in map(OrderBookStream.level, event["asks"]) if 0 < p < 1 and n)
        self.books[token] = (stamp, levels)
        self.ask_updates[token] = stamp
        self.costs.pop(token, None)

    def _change(self, change, token, stamp):
        old = self.books.get(token)
        if old is None or stamp < old[0]:
            return False
        side = change["side"]
        if side not in {"BUY", "SELL"}:
            raise ValueError("unknown book side")
        levels = old[1]
        if side == "SELL":
            p, n = OrderBookStream.level(change)
            if 0 < p < 1:
                self.ask_updates[token] = stamp
            if 0 < p < 1 and levels.get(p, 0) != n:
                self.costs.pop(token, None)
                if n:
                    levels[p] = n
                else:
                    levels.pop(p, None)
        # Validate the advertised ask after the whole update, not mid-batch.
        self.books[token] = (stamp, levels)
        return True

    def ingest(self, data, stamp):
        if not self.start_ms <= stamp < self.end_ms or stamp < self.cursor:
            return
        self.advance(stamp)
        touched = False
        events = data if isinstance(data, list) else [data]
        for event in events:
            kind = event.get("event_type")
            if kind not in {"book", "price_change"}:
                continue
            exchange_ms = int(event["timestamp"])
            # Never apply an old delta and then bless the book with a newer one.
            if exchange_ms < self.start_ms:
                raise BookReject("pre_window", "stale update before window")
            if exchange_ms > stamp:
                raise BookReject("future", "future order-book update")
            if stamp - exchange_ms >= FRESH_MS:
                raise BookReject("stale", "stale order-book update")
            if kind == "book":
                token = event["asset_id"]
                if token in self.tokens and exchange_ms >= self.books.get(token, (0,))[0]:
                    self._book(event, token, exchange_ms)
                    touched = True
            else:
                expected = {}
                for change in event["price_changes"]:
                    token = change["asset_id"]
                    if token in self.tokens and self._change(change, token, exchange_ms):
                        touched = True
                        if change.get("best_ask") is not None:
                            expected[token] = float(change["best_ask"])
                for token, best in expected.items():
                    if not math.isfinite(best):
                        raise ValueError("invalid best ask")
                    levels = self.books[token][1]
                    if 0 < best < 1 and (not levels or abs(min(levels) - best) > EPS):
                        raise BookReject("ask", "order-book ask mismatch")
                    if best == 1 and levels:
                        raise BookReject("ask", "expected no ask below $1")
        if touched:
            self._measure(stamp)

    def _measure(self, stamp):
        books = self.books
        if len(books) != 2 or any(stamp - ts >= FRESH_MS for ts in self.ask_updates.values()):
            self.until = None
            for phase in PHASES:
                self._close(phase, stamp, True)
            return
        self.until = min(self.end_ms, *(ts + FRESH_MS for ts in self.ask_updates.values()))
        self.tallies["updates"] += 1
        for token, (_, levels) in books.items():
            if token not in self.costs:
                ordered = sorted(levels.items())
                raw = fill(ordered, LOT)
                fee_cost = None if raw is None else fill(
                    ((p + fee_per_share(p, self.fee), n) for p, n in ordered), LOT)
                self.costs[token] = raw, fee_cost
        costs = self.costs.values()
        if any(raw is None for raw, _ in costs):
            states = (False, False, False)
        else:
            self.tallies["has_depth"] += 1
            gross = sum(raw for raw, _ in costs)
            cost = sum(net for _, net in costs)
            states = (gross < LOT - EPS, cost < LOT - EPS, cost + RESERVE < LOT - EPS)
        for phase, profitable in zip(PHASES, states):
            if profitable:
                self.tallies[f"{phase}_updates"] += 1
                if phase not in self.opened:
                    self.opened[phase] = stamp
                    self.tallies[f"{phase}_count"] += 1
            else:
                self._close(phase, stamp, False)


class Pair15WS:
    def __init__(self, research, *, enabled=True):
        self.research = research
        self.path = research.path.with_name("research15_ws.sqlite3")
        self.enabled = enabled
        self.run_id = uuid4().hex
        self.last = {}
        self.status = {}

    def save(self, asset, start, tallies):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS rollups (
                       asset TEXT NOT NULL, start INTEGER NOT NULL, run TEXT NOT NULL, payload TEXT NOT NULL,
                       PRIMARY KEY (start, asset, run))""")
            db.execute("DELETE FROM rollups WHERE start < ?", (int(time.time()) - KEEP,))
            db.execute("INSERT OR REPLACE INTO rollups VALUES (?,?,?,?)",
                       (asset, start, self.run_id, json.dumps(tallies, separators=(",", ":"))))

    async def _flush(self, asset, start, watch):
        try:
            await asyncio.to_thread(self.save, asset, start, dict(watch.tallies))
        except (OSError, sqlite3.Error) as exc:
            log.warning("15m pair WS journal %s: %s", asset, type(exc).__name__)

    async def _session(self, asset, start, watch):
        async with connect(URL, open_timeout=8, close_timeout=2, ping_interval=None, max_queue=16) as ws:
            await ws.send(json.dumps({"type": "market", "assets_ids": sorted(watch.tokens)}))
            watch.begin(now_ms())
            try:
                clock = asyncio.get_running_loop().time
                ping_at = clock() + 10
                pong_by = None
                flush_at = clock() + FLUSH_S
                while now_ms() < watch.end_ms:
                    stamp = now_ms()
                    now = clock()
                    watch.advance(stamp)
                    if pong_by is not None and now >= pong_by:
                        raise BookReject("pong", "No PONG")
                    if pong_by is None and now >= ping_at:
                        await ws.send("PING")
                        pong_by = now + 10
                    if now >= flush_at:
                        await self._flush(asset, start, watch)
                        flush_at = clock() + FLUSH_S
                    try:
                        message = await asyncio.wait_for(ws.recv(), timeout=min(
                            1., max(.001, (watch.end_ms - now_ms()) / 1000)))
                    except TimeoutError:
                        continue
                    if message in ("PONG", b"PONG"):
                        pong_by, ping_at = None, clock() + 10
                    else:
                        previous = watch.tallies["updates"]
                        stamp = now_ms()
                        watch.ingest(json.loads(message), stamp)
                        if watch.tallies["updates"] > previous:
                            self.last[asset] = stamp
                            self.status[asset] = "есть свежие котировки"
                    await asyncio.sleep(0)
            finally:
                watch.disconnect(now_ms())

    async def _flow(self, client, asset):
        start = None
        watch = None
        delay = 1
        try:
            while True:
                epoch = now_ms() // (WINDOW * 1000) * WINDOW
                if epoch != start:
                    if watch is not None:
                        watch.disconnect(now_ms())
                        await self._flush(asset, start, watch)
                    start, watch, delay = epoch, None, 1
                try:
                    if watch is None:
                        meta = await self.research.get_meta(client, asset, start)
                        fees = schedule(meta["fee"]) if meta and not meta["closed"] else None
                        if fees is None:
                            self.status[asset] = "нет рынка или известной комиссии"
                            await asyncio.sleep(5)
                            continue
                        watch = Watch(start, meta["tokens"].values(), fees)
                    self.status[asset] = "ждём свежие котировки"
                    prior = watch.tallies["updates"]
                    try:
                        await self._session(asset, start, watch)
                    finally:
                        watch.disconnect(now_ms())
                        await self._flush(asset, start, watch)
                        if watch.tallies["updates"] > prior:
                            delay = 1
                except (OSError, httpx.HTTPError, WebSocketException, ValueError, TypeError, AttributeError,
                        KeyError, OverflowError) as exc:
                    self.status[asset] = "переподключение"
                    if watch is not None:
                        watch.tallies["reconnects"] += 1
                        watch.tallies["reconnect_" + reconnect_reason(exc)] += 1
                        await self._flush(asset, start, watch)
                    log.debug("15m pair WS %s: %s", asset, reconnect_reason(exc))
                    remaining = max(.01, start + WINDOW - now_ms() / 1000)
                    await asyncio.sleep(min(delay, remaining))
                    delay = min(2 * delay, 15)
        finally:
            if watch is not None:
                watch.disconnect(now_ms())
                await self._flush(asset, start, watch)

    async def run(self):
        async with httpx.AsyncClient(timeout=4, limits=httpx.Limits(max_connections=2)) as client:
            await asyncio.gather(*(self._flow(client, asset) for asset in ASSETS))

    def report(self, now=None):
        now = time.time() if now is None else now
        mode = "включён" if self.enabled else "выключен"
        rows = {asset: Counter() for asset in ASSETS}
        markets = {asset: set() for asset in ASSETS}
        net_markets = {asset: set() for asset in ASSETS}
        try:
            uri = Path(self.path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                for asset, start, raw in db.execute(
                    "SELECT asset,start,payload FROM rollups WHERE start>=? AND start<=?",
                    (int(now - 86400), int(now)),
                ):
                    if asset in rows:
                        c = Counter(json.loads(raw))
                        if c["updates"]:
                            markets[asset].add(start)
                        if c["net_count"]:
                            net_markets[asset].add(start)
                        for k, v in c.items():
                            rows[asset][k] = max(rows[asset][k], v) if k.endswith("_max") else rows[asset][k] + v
        except sqlite3.Error:
            if self.path.exists():
                return "15m WebSocket PAPER: журнал пока недоступен."
        lines = [f"BTC + ETH · 15m WebSocket · сбор {mode} · PAPER",
                 f"Начавшиеся за 24 ч окна, {LOT} пар одного рынка. Глубина обеих сторон, обе комиссии, резерв ${RESERVE:.2f}.",
                 "Эпизод: непрерывный участок наблюдения. При устаревании или обрыве длительность обрезается."]
        for asset, s in rows.items():
            age = max(0, int(now - self.last[asset] / 1000)) if asset in self.last else None
            status = self.status.get(asset, "нет текущих данных")
            if age is not None:
                status += f"; последний свежий замер {age} с назад"
            lines.append(f"{asset} · рынков {len(markets[asset])}, покрытие {s['covered_ms']/60000:.1f} мин, переподключений {s['reconnects']}; {status}.")
            lines.append(f"  Замеров с глубиной {s['has_depth']}/{s['updates']}; дешевле $1: без расходов {s['raw_updates']}, с комиссиями {s['fee_updates']}, с комиссиями и резервом {s['net_updates']} ({len(net_markets[asset])} рынков).")
            if s["diagnostic_version"]:
                connected = s["connected_ms"]
                covered = s["connected_covered_ms"]
                lines.append(f"  После обновления: соединение {connected/60000:.1f} мин, обе стороны свежие "
                             f"{covered/60000:.1f} мин; без свежей пары {(connected-covered)/60000:.1f} мин.")
                reasons = [f"{label}: {s['reconnect_'+key]}" for key, label in REASONS.items()
                           if s["reconnect_"+key]]
                lines.append("  Причины переподключений после обновления: " + ("; ".join(reasons) if reasons else "нет") + ".")
            for phase, label in zip(PHASES, ("Без расходов", "С комиссиями", "С комиссиями и резервом")):
                if s[f"{phase}_count"]:
                    lines.append(f"  {label}: эпизодов {s[f'{phase}_count']}; ≥250 мс / ≥1 с / ≥5 с: "
                                 f"{s[f'{phase}_250']} / {s[f'{phase}_1000']} / {s[f'{phase}_5000']}; "
                                 f"макс. {s[f'{phase}_max']/1000:.2f} с; обрезано {s[f'{phase}_cut']}.")
        lines.append("Новые замеры требуют обновления asks обеих сторон за 2 с. Эпизоды не гарантируют исполнение. Счета, ордера и минутный журнал не меняются.")
        return "\n".join(lines)
