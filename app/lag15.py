"""Forward-only 48-hour PAPER experiment; no order client or main-account access."""
from collections import Counter
from contextlib import closing
from decimal import Decimal
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import sqlite3
import time

from . import pair15, unified15, loss_guard5
from .research15 import ASSETS, WINDOW, pair_ready

INITIAL = 300.
FRACTION = .03
RUN = 48 * 3600
DAY = 24 * 3600
FIRST = 600
LAST = 840
TZ = timezone(timedelta(hours=5))


def fmt(stamp):
    return datetime.fromtimestamp(stamp, TZ).strftime("%d.%m %H:%M")


def valid_price(price):
    return type(price) in (float, int) and math.isfinite(price) and price > 0


def spot(frame):
    ref = frame.get("reference_spot") if frame else None
    if not ref or ref.get("source") != "Binance aggTrade":
        return None
    ts, price = ref.get("ts"), ref.get("price")
    if valid_price(ts) and valid_price(price) and 0 <= frame["received_ms"]/1000-ts <= 2:
        return ts, price
    return None


def move_bps(price, threshold):
    # Compare as decimal cross-products, including the exact 2/5 bps boundaries.
    base = Decimal(str(threshold))
    return (Decimal(str(price)) - base) * 10000 / base


def candidate(start, threshold, prior, first):
    """Fixed threshold-crossing hypothesis, not a probability estimate."""
    if not valid_price(threshold):
        return "нет официального порога", None
    if not prior or not (45_000 <= first["received_ms"]-prior["received_ms"] <= 75_000):
        return "нет соседнего минутного снимка", None
    if not pair15.fresh(prior, start) or not pair15.fresh(first, start):
        return "нет свежих стаканов", None
    old, new = spot(prior), spot(first)
    if not old or not new or new[0] <= old[0]:
        return "нет свежей цены Binance", None
    a, b = move_bps(old[1], threshold), move_bps(new[1], threshold)
    side = "up" if a <= -2 and b >= 5 else "down" if a >= 2 and b <= -5 else None
    if side is None:
        return "нет перехода через порог", None
    p0, p1 = (min(f["books"][side]["asks"])[0] for f in (prior, first))
    if not 0 < p0 < 1 or not 0 < p1 < 1 or p1-p0 > .010000001:
        return "стакан уже отреагировал", None
    return "сигнал", side


def fill(start, side, threshold, fee, first, after, stake):
    if fee is None or not stake:
        return "нет комиссии или средств", None
    before_qty = unified15.shares(first, side, fee, stake, band=unified15.PAPER_BAND)
    if not before_qty or not .20-unified15.EPS <= stake/before_qty <= .65+unified15.EPS:
        return "нет глубины или цена вне 20–65¢", None
    if not pair_ready(first, after, fee) or not pair15.fresh(after, start):
        return "нет свежего стакана после 5–12 с", None
    tick, earlier = spot(after), spot(first)
    sign = 1 if side == "up" else -1
    if not tick or tick[0] <= earlier[0] or sign*move_bps(tick[1], threshold) < 5:
        return "импульс не подтвердился", None
    qty = unified15.shares(after, side, fee, stake, band=unified15.PAPER_BAND)
    if not qty or not .20-unified15.EPS <= stake/qty <= min(.65, stake/before_qty+.02)+unified15.EPS:
        return "цена или глубина ухудшились", None
    return "открыто", qty


class Lag15Wallet:
    def __init__(self, research):
        self.research = research
        self.path = Path(research.path).with_name("lag15_wallet.sqlite3")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=3)
        db.executescript("""
        CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1),
            started INTEGER NOT NULL, enabled INTEGER NOT NULL, cash REAL NOT NULL);
        INSERT OR IGNORE INTO state VALUES(1,0,0,300);
        CREATE TABLE IF NOT EXISTS observations(
            asset TEXT, start INTEGER, stamp INTEGER, reason TEXT, signal INTEGER,
            PRIMARY KEY(asset,start,stamp));
        CREATE TABLE IF NOT EXISTS fills(
            asset TEXT, start INTEGER, stamp INTEGER, side TEXT, stake REAL,
            qty REAL, winner TEXT, pnl REAL, known INTEGER, PRIMARY KEY(asset,start));
        """)
        return db

    def collecting(self, now):
        if not self.path.exists():
            return False
        with closing(self.connect()) as db:
            started, enabled = db.execute("SELECT started, enabled FROM state").fetchone()
        return bool(enabled and started <= now < started+RUN)

    def toggle(self, enabled, now=None):
        now = int(time.time() if now is None else now)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if enabled:
                # Single predeclared cohort: no resetting a losing test with /start.
                db.execute("UPDATE state SET started=?,enabled=1 WHERE started=0", (now,))
            else:
                db.execute("UPDATE state SET enabled=0")
        return self.report(now)

    def observe(self, asset, start, meta, prior, first, after):
        stamp = first["received_ms"]
        if asset not in ASSETS or not FIRST <= stamp/1000-start < LAST or not self.path.exists():
            return
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            since, enabled, cash = db.execute("SELECT started,enabled,cash FROM state").fetchone()
            decision_time = after["received_ms"]/1000 if after else stamp/1000
            if (not enabled or start < since or decision_time >= since+RUN
                    or db.execute("SELECT 1 FROM observations WHERE asset=? AND start=? AND stamp=?",
                                  (asset,start,stamp)).fetchone()
                    or db.execute("SELECT 1 FROM fills WHERE asset=? AND start=?", (asset,start)).fetchone()):
                return
            threshold = meta.get("official_threshold")
            reason, side = candidate(start, threshold, prior, first)
            if side:
                if db.execute("SELECT 1 FROM fills WHERE winner IS NULL").fetchone():
                    reason = "предыдущая позиция не рассчитана"
                elif decision_time >= loss_guard5.START and not self.loss_guard(db,int(decision_time*1000)).permits(int(decision_time*1000)):
                    reason = loss_guard5.REASON
                else:
                    stake = cash * FRACTION
                    reason, qty = fill(start, side, threshold, pair15.schedule(meta.get("fee")), first, after, stake)
                    if qty is not None:
                        db.execute("INSERT INTO fills(asset,start,stamp,side,stake,qty) VALUES(?,?,?,?,?,?)",
                                   (asset,start,after["received_ms"],side,stake,qty))
                        db.execute("UPDATE state SET cash=cash-?", (stake,))
            db.execute("INSERT INTO observations VALUES(?,?,?,?,?)", (asset,start,stamp,reason,int(side is not None)))

    @staticmethod
    def loss_guard(db,stamp):
        rows = db.execute("SELECT known*1000,pnl FROM fills WHERE winner IS NOT NULL AND known>=? AND known<=? ORDER BY known,asset,start", (loss_guard5.START,stamp//1000))
        return loss_guard5.from_closed(rows,stamp)

    def open_markets(self):
        if not self.path.exists():
            return []
        with closing(self.connect()) as db:
            return db.execute("SELECT asset,start FROM fills WHERE winner IS NULL").fetchall()

    def observe_batch(self, observations):
        # Earlier confirmations get priority. Break exact ties by asset symbol.
        def order(row):
            asset, _, _, _, first, after = row
            return (after or first)["received_ms"], asset
        for row in sorted(observations, key=order):
            self.observe(*row)

    def settle(self):
        if not self.path.exists() or not self.research.path.exists():
            return
        with closing(self.connect()) as db, db, closing(self.research.connect()) as src:
            db.execute("BEGIN IMMEDIATE")
            for asset,start,side,stake,qty in db.execute(
                    "SELECT asset,start,side,stake,qty FROM fills WHERE winner IS NULL").fetchall():
                result = src.execute("SELECT winner,known_ts FROM markets WHERE asset=? AND start=?",
                                     (asset,start)).fetchone()
                if not result or result[0] not in ("up","down") or result[1] is None or result[1]<start+WINDOW:
                    continue
                payout = qty if result[0] == side else 0.
                db.execute("UPDATE fills SET winner=?,pnl=?,known=? WHERE asset=? AND start=?",
                           (result[0],payout-stake,result[1],asset,start))
                db.execute("UPDATE state SET cash=cash+?", (payout,))

    def report(self, now=None):
        now = time.time() if now is None else now
        with closing(self.connect()) as db, db:
            since,enabled,cash = db.execute("SELECT started,enabled,cash FROM state").fetchone()
            outcomes = db.execute("SELECT asset,start,stamp,side,stake,winner,pnl FROM fills ORDER BY stamp").fetchall()
            counts = dict(db.execute("SELECT asset,COUNT(DISTINCT start) FROM observations GROUP BY asset"))
            reasons = Counter(dict(db.execute("SELECT reason,COUNT(*) FROM observations WHERE reason!='открыто' GROUP BY reason")))
            signals = db.execute("SELECT COALESCE(SUM(signal),0) FROM observations").fetchone()[0]
        run = "не запущен" if not since else "остановлен" if not enabled else "48 ч завершены" if now>=since+RUN else "включён"
        closed = [r for r in outcomes if r[5]]
        pnl, risk = sum(r[6] for r in closed), sum(r[4] for r in closed)
        lines = [f"BTC + ETH 15m · запаздывание стакана · PAPER · {run}",
                 f"Старт $300 · ставка 3% · свободно ${cash:.2f} · открыто {len(outcomes)-len(closed)}/1",
                 f"Оценено окон: BTC {counts.get('BTC',0)}, ETH {counts.get('ETH',0)}. Сигналов: {signals}.",
                 f"Закрыто {len(closed)} · побед {sum(r[3]==r[5] for r in closed)} · P/L ${pnl:+.2f} · ROI "
                 + (f"{pnl/risk:+.1%}" if risk else "не измерен")]
        if closed:
            lines.append(f"Без лучшей сделки: ${pnl-max(r[6] for r in closed):+.2f}.")
        if since:
            lines.append(f"Новые рынки с {fmt(since)} по {fmt(since+RUN)} UTC+5.")
            for i in range(2):
                start, end = since+i*DAY, since+(i+1)*DAY
                if now < start:
                    break
                rows = [r for r in outcomes if start <= r[2]/1000 < end]
                done = [r for r in rows if r[5]]
                lines.append(f"Сутки {i+1}{' (неполные)' if now<end else ''}: {len(rows)}/30 входов, "
                             f"{sum(r[3]==r[5] for r in done)}/{len(done)} побед, P/L ${sum(r[6] for r in done):+.2f}.")
        if reasons:
            lines.append("Пропуски: "+"; ".join(f"{r}: {n}" for r,n in reasons.most_common(5)))
        if outcomes:
            lines.append("Последние входы: "+"; ".join(
                f"{fmt(r[2]/1000)} {r[0]} {r[3].upper()} " + (f"${r[6]:+.2f}" if r[5] else "открыта")
                for r in outcomes[-3:]))
        lines.append("Binance — сигнал, не исход. Комиссия, +2¢, 5–12 с. Основной счёт не меняется.")
        return "\n".join(lines)
