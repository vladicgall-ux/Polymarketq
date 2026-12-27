"""A matched PAPER arm on the 5-minute-start strategy. No outcome is used by the gate."""
from collections import Counter
import json
import math

from . import pair15, loss_guard5
from .execution import PAPER_BAND, simulate_buy
from .research15 import pair_ready, WINDOW

MODEL = 5
DAY = 86400


def setup(db):
    db.execute("""CREATE TABLE IF NOT EXISTS late15_book (
        asset TEXT, start INTEGER, estimate REAL, reason TEXT, PRIMARY KEY(asset,start))""")


def market_probability(frame, side):
    """Use both midpoints. Require a consistent binary book with actual depth."""
    mids = {}
    for key in pair15.SIDES:
        book = frame["books"][key]
        if not book.get("asks") or not book.get("bids"):
            return None
        ask, size = min(book["asks"])
        bid, available = max(book["bids"])
        if not (0 < bid <= ask < 1 and ask-bid <= .03+1e-12
                and 0 < size < math.inf and 0 < available < math.inf):
            return None
        mids[key] = (ask+bid)/2
    total = sum(mids.values())
    if abs(total-1) > .03+1e-12:
        return None
    return mids[side]/total


def decision(first, after, side, p, initial, delayed, floor, edge):
    # The forecast uses the initial book only. The later book can only veto a fill.
    a = market_probability(first, side)
    b = market_probability(after, side)
    if a is None or b is None or not 0 <= p <= 1:
        return None, "нет согласованного стакана"
    estimate = (a+p)/2
    if min(a,b) <= .50:
        return estimate, "стакан не подтвердил сторону"
    if estimate < floor:
        return estimate, "оценка ниже порога"
    if estimate-max(initial,delayed) < edge:
        return estimate, "малый запас после расходов"
    return estimate, "вход"


def record(db, asset, start, first, after, signal, second, p, stake, initial, floor, edge):
    """Called only for a newly committed control fill, in the same transaction."""
    estimate, reason = decision(first, after, signal.side, p, signal.quote, second.quote, floor, edge)
    if reason == "вход" and after["received_ms"] >= loss_guard5.START*1000:
        stamp = after["received_ms"]
        rows = db.execute("SELECT known*1000,CASE WHEN won=1 THEN qty-? ELSE -? END FROM late15 WHERE model=? AND status='paper' AND qty>0 AND won IN (0,1) AND known>=? AND known<=? ORDER BY known,asset,start", (stake,stake,MODEL,loss_guard5.START,stamp//1000))
        if not loss_guard5.from_closed(rows,stamp).permits(stamp):
            reason = loss_guard5.REASON
    if reason == "вход":
        db.execute("INSERT OR IGNORE INTO late15_cash VALUES(?,?)", (MODEL,initial))
        if db.execute("SELECT cash FROM late15_cash WHERE model=?", (MODEL,)).fetchone()[0] < stake:
            reason = "нет средств"
    added = db.execute("INSERT OR IGNORE INTO late15_book VALUES(?,?,?,?)",
                       (asset,start,estimate,reason)).rowcount
    if not added or reason != "вход":
        return
    db.execute("""INSERT INTO late15
        (model,asset,start,signal_ms,fill_ms,side,raw,probability,quote,qty,status,watch)
        VALUES(?,?,?,?,?,?,?,?,?,?,'paper',0)""",
        (MODEL,asset,start,first["received_ms"],after["received_ms"],signal.side,
         signal.raw,estimate,second.quote,second.qty))
    db.execute("UPDATE late15_cash SET cash=cash-? WHERE model=?", (stake,MODEL))


class Stats:
    def __init__(self):
        self.n = self.wins = self.net = self.peak = self.dd = 0
        self.best = -math.inf

    def add(self, qty, won, stake):
        pnl = qty*won-stake
        self.n += 1
        self.wins += won
        self.net += pnl
        self.best = max(self.best,pnl)
        self.peak = max(self.net,self.peak)
        self.dd = max(self.dd,self.peak-self.net)

    def summary(self, stake):
        if not self.n:
            return "нет закрытых сделок"
        return (f"побед {self.wins} из {self.n} · ${self.net:+.2f} · ROI {self.net/(self.n*stake):+.2%}"
                f" · без лучшей ${self.net-self.best:+.2f} · просадка ${self.dd:.2f}")


def forward(db, control, now, stake, initial):
    base, selected = Stats(), Stats()
    cash = db.execute("SELECT cash FROM late15_cash WHERE model=?", (MODEL,)).fetchone()
    pending, reasons = 0, Counter()
    paired = 0
    original_error = mixed_error = 0.
    for reason, qty, won, known, p, mixed in db.execute("""SELECT b.reason,l.qty,l.won,l.known,l.probability,b.estimate
            FROM late15_book b JOIN late15 l USING(asset,start)
            WHERE l.model=? AND l.status='paper' AND l.fill_ms<=?
            ORDER BY l.known,l.start,l.asset""",(control,now*1000)):
        reasons[reason] += 1
        if known is None or known > now:
            pending += reason == "вход"
            continue
        base.add(qty, won, stake)
        if mixed is not None:
            paired += 1
            original_error += (p-won)**2
            mixed_error += (mixed-won)**2
        if reason == "вход":
            selected.add(qty, won, stake)
    lines = [f"TWAP + стакан · новые сигналы · свободно ${cash[0] if cash else initial:.2f} · открыто {pending}",
             "База с 5-й · " + base.summary(stake), "С фильтром · " + selected.summary(stake)]
    if base.n:
        lines.append(f"Разница по тем же рынкам ${selected.net-base.net:+.2f} · пропуск даёт $0")
    if paired:
        lines.append(f"Brier на {paired} общих прогнозах · TWAP {original_error/paired:.3f}"
                     f" · смесь {mixed_error/paired:.3f} · меньше лучше")
    if reasons:
        lines.append(" · ".join(f"{r} {n}" for r,n in reasons.most_common()))
    return lines


def replay_one(raw, start, stamp, fill_ms, side, p, qty, stake, floor, edge):
    payload = json.loads(raw)
    first, after = payload["first"], payload["after"]
    fees = pair15.schedule(payload["fee"])
    if (fees is None or not pair_ready(first, after, fees)
            or not pair15.fresh(first,start) or not pair15.fresh(after,start)
            or first["received_ms"] != stamp or after["received_ms"] != fill_ms
            or not (start+300)*1000 <= stamp < fill_ms <= (start+780)*1000):
        return None
    fills = [simulate_buy(frame["books"][side]["asks"],stake,0,.02,fees,band=PAPER_BAND)
             for frame in (first,after)]
    if not all(fills) or not math.isclose(fills[1]["shares"],qty,rel_tol=1e-8):
        return None
    before, delayed = (f["break_even"] for f in fills)
    if not (math.isfinite(p) and floor <= p <= 1 and p-max(before,delayed) >= edge-1e-10):
        return None
    if delayed > before+.02+1e-12:
        return None
    return decision(first,after,side,p,before,delayed,floor,edge)[1] == "вход"


def archive(db, model, now, stake, floor, edge):
    """Conditional replay of actual PAPER fills. No backfill into the forward accounts."""
    base, selected = Stats(), Stats()
    missing = 0
    rows = db.execute("""SELECT l.start,l.signal_ms,l.fill_ms,l.side,l.probability,l.qty,l.won,s.payload
        FROM late15 l LEFT JOIN snapshots s ON s.asset=l.asset AND s.start=l.start
          AND s.minute=CAST(l.signal_ms/60000 AS INTEGER) AND s.received_ms=l.signal_ms
        WHERE l.model=? AND l.status='paper' AND l.start>=? AND l.known>=l.start+?
          AND l.known<=? ORDER BY l.known,l.start,l.asset""",(model,now-14*DAY,WINDOW,now))
    for start, stamp, filled, side, p, qty, won, raw in rows:
        try:
            keep = replay_one(raw,start,stamp,filled,side,p,qty,stake,floor,edge)
        except (ValueError, KeyError, TypeError, IndexError, ArithmeticError):
            keep = None
        if keep is None:
            missing += 1
            continue
        base.add(qty,won,stake)
        if keep:
            selected.add(qty,won,stake)
    return [f"База · {base.summary(stake)}", f"С фильтром · {selected.summary(stake)}",
            f"Исключено без проверяемой пары {missing}"]
