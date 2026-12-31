"""BTC five-minute reversal. Isolated chronological PAPER comparisons only."""
from collections import Counter
from datetime import datetime
import math
import time

from . import adaptive5, chart5, loss_guard5, smart_window5, vol5
from .execution import simulate_buy, valid_fee_schedule
from .report_decode import decode

KEY = "_btc_turn5_start_v1"
AUDIT_END = int(datetime(2026, 12, 31, 22, 7, 45, tzinfo=vol5.LOCAL).timestamp())
LAG = "Задержка 1%"
BID = "Подтверждение bid 1%"
ONE = "Контроль 1%"


def register_trial(db, end):
    """First complete 5m epoch following installation. Preserve across restarts."""
    start = (int(time.time()) // 300 + 1) * 300
    if start < end and db.get_setting(KEY) is None:
        with db._tx() as conn:
            conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (KEY, str(start)))


def trial_epoch(conn, earliest, end):
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'").fetchone():
        return None
    row = conn.execute("SELECT value FROM settings WHERE key=?", (KEY,)).fetchone()
    if row and isinstance(row[0], str) and len(row[0]) == 10 and row[0].isascii() and row[0].isdigit():
        epoch = int(row[0])
        if earliest <= epoch < end and epoch % 300 == 0:
            return epoch
    return None


def _book(payload, stamp, earliest, fee, side):
    if payload.get("spot_guard") is not False:
        return None, "нет подтверждения источника"
    if not valid_fee_schedule(payload.get("fee_schedule")) or payload["fee_schedule"] != fee:
        return None, "неизвестная или изменённая комиссия"
    levels = smart_window5.frame(payload, stamp, earliest)
    if levels is None or any(asks[0][0]-bids[0][0] <= 1e-9 for asks,bids in levels.values()):
        return None, "устаревший или некорректный стакан"
    asks, bids = levels[side]
    ask, size = asks[0]
    bid = bids[0][0]
    if ask - bid > .02 + 1e-9:
        return None, "спред выше 2¢"
    return (ask, size, bid), None


def delayed(start, samples, pair, side, stake, *, require_bid):
    """The decision only uses t and u. Price exactly one later recorded frame."""
    t, u = pair
    try:
        first, second = (decode(samples[k]) for k in pair)
        fee = first.get("fee_schedule")
        a, why = _book(first, start+t, 0, fee, side)
        if why:
            return None, why
        b, why = _book(second, start+u, start+t+5000, fee, side)
        if why:
            return None, why
        # A higher ask alone can be caused by a wider spread.
        if require_bid and (b[2] <= a[2]+1e-9 or b[0]-b[2] > a[0]-a[2]+1e-9):
            return None, "bid не вырос или спред расширился"
        v = min((k for k in samples if 1000 <= k-u <= 7000), default=None)
        if v is None:
            return None, "нет кадра исполнения"
        c, why = _book(decode(samples[v]), start+v, start+u+250, fee, side)
        if why:
            return None, why
        ask, size, bid = c
        if bid < b[2]-.01-1e-9 or ask > min(b[0], a[0]+.02)+1e-9:
            return None, "изменение цены после решения"
        if size < vol5.SIZE:
            return None, "глубина ниже 9"
        fill = simulate_buy([(ask, size)], stake, 0., .02, fee, band=(.20, .70))
        if not fill or fill['break_even'] < chart5.MIN_COST-1e-12:
            return None, "глубина или цена с расходами"
        return (side, fill['shares'], start+v), None
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, ArithmeticError):
        return None, "повреждённый снимок"


class Portfolio:
    def __init__(self, label):
        self.label = label
        self.result = adaptive5.Result()
        self.streak = loss_guard5.LossGuard()
        self.entries = {}

    def settle(self, through):
        r = self.result
        # known_ts is rounded down to whole seconds. A label timestamped in
        # the decision second may not have been available at decision time.
        if r.opened and r.opened[4] is not None and (r.opened[4]+1)*1000 <= through:
            before = len(r.closed)
            r.settle(through)
            if len(r.closed) > before:
                stamp, _, pnl, _ = r.closed[-1]
                self.streak.settle(stamp, pnl)

    def visit(self, start, samples, pair, winner, known):
        decision = start + pair[1]
        r = self.result
        self.settle(decision)
        if r.opened:
            return "занято"
        r.guard.observe(decision, r.balance)
        # One percent of free USD, rounded down to whole cents.
        stake = math.floor(r.balance)/100
        if stake <= 0 or stake > r.balance:
            return "баланс"
        # Do not expose the later execution snapshot to the signal.
        trade, why = chart5.control(start, {t:samples[t] for t in pair}, stake)
        if trade is None:
            return why
        if not self.streak.permits(decision):
            return loss_guard5.REASON
        if not r.guard.permits(stake, r.balance):
            return "дневная защита 6%"
        side, shares, stamp, _ = trade
        if self.label in (LAG, BID):
            fill, why = delayed(start, samples, pair, side, stake, require_bid=self.label == BID)
            if fill is None:
                return why
            side, shares, stamp = fill
        r.balance -= stake
        r.opened = (side, shares, stake, winner, known, self.label)
        self.entries[start] = (stamp, side, stake, shares)
        return None


def next_book(conn):
    """Fixed insert ceiling, one indexed lookup per BTC window. No quote filtering."""
    ceiling = conn.execute("SELECT COALESCE(MAX(rowid),0) FROM market_log_fresh5").fetchone()[0]

    def read(start, u):
        epoch = start // 1000
        row = conn.execute("""SELECT observed_ms,snapshot FROM market_log_fresh5
            WHERE end_ts=? AND asset='BTC' AND slug=? AND rowid<=?
              AND observed_ms BETWEEN ? AND ?
            ORDER BY observed_ms,rowid LIMIT 1""",
            (epoch+300, f"btc-updown-5m-{epoch}", ceiling, start+u+1000,
             start+min(u+7000,94999))).fetchone()
        return (row[0]-start, row[1]) if row else None

    return read


def compare(rows, now, since, end, *, lookup=None):
    """Use the same closed cohorts for every arm, no mutable account data."""
    arms = {name: Portfolio(name) for name in (ONE, LAG, BID)}
    stats = Counter()
    last = -1
    for asset, start, raw, winner, known in rows:
        if asset != 'BTC' or not since*1000 <= start < end*1000 or start+95000 > now*1000:
            continue
        if start <= last or start % 300000:
            raise ValueError("Invalid BTC journal order")
        last = start
        stats["окна"] += 1
        samples = {t:v for t,v in raw.items() if 75000 <= t < 95000 and start+t <= now*1000}
        pair = vol5.select(sorted(samples))
        feat = chart5.feature_for(samples, start, now) if pair else None
        if not feat or feat.get('state') not in vol5.STATES or type(feat.get('body1')) not in (int,float):
            continue
        stats["пары"] += 1
        if lookup is not None:
            # Only add a frame AFTER the locked pair. The two signal frames
            # never change and an invalid earlier quote is never retried.
            extra = lookup(start, pair[1])
            if extra is not None:
                samples.setdefault(*extra)
        if not (winner in vol5.SIDES and type(known) is int and start//1000+300 <= known <= now):
            winner = known = None
        for arm in arms.values():
            why = arm.visit(start, samples, pair, winner, known)
            if why:
                arm.result.skips[why] += 1
    for arm in arms.values():
        arm.settle(now*1000)
    return arms, stats


def lines(rows, now, since, end, *, audit_start=None, lookup=None):
    arms, stats = compare(rows, now, since, end, lookup=lookup)
    label = lambda t: datetime.fromtimestamp(t, vol5.LOCAL).strftime("%d.%m %H:%M")
    out = ["BTC 5m · разворот первой минуты · PAPER",
           f"{label(since)} – {label(end)} UTC+5 · окон {stats['окна']}, пар {stats['пары']}.",
           "Отдельные $300, ставка 1% свободного баланса вниз до цента, дневная защита 6%, пауза после 5 потерь, одна позиция. "
           "Итог 27–70¢ с комиссией и +2¢. ROI по сумме закрытых ставок.",
           "Контроль по второму снимку. Задержка и bid используют первый снимок из двух журналов через 1–7с "
           "после решения и спред до 2¢. Bid требует роста цены покупателя без расширения спреда."]
    if audit_start is not None and audit_start < AUDIT_END <= min(now, since):
        archive, coverage = compare(rows, AUDIT_END, audit_start, end, lookup=lookup)
        out.append(f"Ретроспектива по текущему журналу до 31.12 22:07:45 · "
                   f"окон {coverage['окна']}/428, пар {coverage['пары']}. На этом срезе выбрана гипотеза.")
        for name, arm in archive.items():
            r = arm.result
            out.append(f"  {name} · {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} "
                       f"· просадка ${r.dd:.2f}")
    out.append(f"Независимая проверка с {label(since)} UTC+5. Результаты не складывать.")
    for name, arm in arms.items():
        r = arm.result
        out.append(f"{name} · {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} "
                   f"· просадка ${r.dd:.2f} · свободно ${r.balance:.2f}")
    lag, bid = arms[LAG], arms[BID]
    out.append(f"Окна с bid против задержки · общих {len(lag.entries.keys() & bid.entries.keys())}, "
               f"только bid {len(bid.entries.keys()-lag.entries.keys())}, "
               f"только задержка {len(lag.entries.keys()-bid.entries.keys())}.")
    for arm in (lag, bid):
        reasons = ", ".join(f"{why} {n}" for why,n in arm.result.skips.most_common())
        out.append(f"{arm.label} · пропуски · {reasons or 'нет'}")
    out.append("История до запуска и новые сделки разделены. При малом числе закрытий ROI ненадёжен.")
    return out
