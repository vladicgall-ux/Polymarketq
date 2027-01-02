"""Read-only PAPER trial using the standard timing and market journals."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict, deque
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
import gzip
import json
import math
from pathlib import Path
import sqlite3
from statistics import quantiles
import time

from . import adaptive5, execution, loss_guard5, smart_window5, vol5

START_CASH = 300.
SPAN = 300_000
MAX_DELAY = 12_000
WARMUP = 12 * 3_600_000
SETTLEMENT_GRACE = 15 * 60_000
ASSETS = ("ETH", "BTC")
ROUTES = tuple((asset, signal) for asset in ASSETS for signal in ("standard", "minute"))
BASE = ("ETH", "standard")
PLANS = ("ETH-revalidate", "BTC-ETH-rotation", "ETH-volatility", "ETH-standard")
TRIAL_START = "2027-01-01T05:30:00+05:00"
TRIAL_END = "2027-01-04T05:30:00+05:00"
CHALLENGER_START = "2027-01-01T15:00:00+05:00"
CHALLENGER = "BTC-ETH-rotation-guarded"
CHALLENGER_CONTROL = "ETH-standard-guarded-control"
ETH4_START = "2027-01-01T15:30:00+05:00"
ETH4_REPEAT = "ETH-4c-repeat"
ETH4_STABLE = "ETH-4c-stable"
ETH4_ARMS = (ETH4_REPEAT, ETH4_STABLE)
ETH55_START = "2027-01-02T21:30:00+05:00"
ETH55_CAP = "ETH-55c"
ETH55_STRESS = "ETH-55c-4c"
ETH55_CONTROL = "ETH-55c-control"
ETH55_ARMS = (ETH55_CAP, ETH55_STRESS, ETH55_CONTROL)


@dataclass(frozen=True)
class Quote:
    time: int
    probability: float | None
    payload: str

    @cached_property
    def data(self):
        # Most recorded frames are only needed for their timestamp. Preserve
        # their place in the sequence even when their payload would be invalid.
        try:
            decoded = json.loads(self.payload)
        except (ValueError, TypeError):
            return {}
        return decoded if isinstance(decoded, dict) else {}

    @property
    def fee(self):
        return self.data.get("fee_schedule")

    def book(self, earliest=0):
        if self.data.get("spot_guard") is not False or not execution.valid_fee_schedule(self.fee):
            return None
        return smart_window5.frame(self.data, self.time, earliest)


@dataclass(frozen=True)
class Signal:
    slug: str
    route: tuple[str, str]
    side: str
    decision: Quote
    frames: tuple[Quote, ...]

    def delayed(self, delay):
        earliest = self.decision.time + delay
        return next((q for q in self.frames
                     if earliest <= q.time <= self.decision.time + MAX_DELAY), None)


def numeric(value):
    return type(value) in (int, float) and math.isfinite(value)


def sigma(quote):
    value = quote.data.get("sigma_per_sec")
    return value if numeric(value) and value > 0 else None


def read_window(db, epoch, as_of):
    end = epoch + SPAN
    markets = defaultdict(list)
    first_min = {}
    recorded = {}
    rows = db.execute(
        "SELECT m.asset,m.slug,m.bucket,m.observed_ms,m.p_up,m.snapshot,"
        " t.entry_sec,t.side,t.threshold_sec FROM market_log AS m LEFT JOIN timing_entries AS t"
        " ON t.slug=m.slug AND t.variant='standard' AND t.asset=m.asset AND t.end_ts=m.end_ts"
        " WHERE m.end_ts=? AND m.observed_ms>=? AND m.observed_ms<? AND m.asset IN ('ETH','BTC')"
        " ORDER BY m.observed_ms", (end // 1000, epoch, min(end, as_of))
    ).fetchall()
    for asset, slug, bucket, observed, probability, payload, elapsed, side, threshold in rows:
        if slug != f"{asset.lower()}-updown-5m-{epoch // 1000}":
            continue
        quote = Quote(observed, probability, payload)
        markets[asset].append(quote)
        if elapsed is not None:
            recorded[asset] = (elapsed, side, threshold)
        if bucket == 15:
            first_min.setdefault(asset, quote)
    signals = []
    for asset, frames in markets.items():
        slug = f"{asset.lower()}-updown-5m-{epoch // 1000}"
        row = recorded.get(asset)
        if row:
            elapsed, side, threshold = row
            if threshold == 60 and numeric(elapsed) and 60 <= elapsed < 300 and side in ("Up", "Down"):
                observed = (end // 1000 - 300 + elapsed) * 1000
                stamps = [q.time for q in frames]
                idx = bisect_right(stamps, observed)
                if idx < len(stamps) and stamps[idx] - observed <= 6001:
                    signals.append(Signal(slug, (asset, "standard"), side.lower(), frames[idx], tuple(frames[idx+1:])))
        quote = first_min.get(asset)
        if quote:
            chart = quote.data.get("chart5")
            body = chart.get("body1") if isinstance(chart, dict) else None
            if numeric(body) and body:
                signals.append(Signal(slug, (asset, "minute"), "up" if body > 0 else "down",
                                      quote, tuple(f for f in frames if f.time > quote.time)))
    return sorted(signals, key=lambda s: (s.decision.time, s.route)), first_min, markets.keys()


def estimate(signal, stake, slippage, *, max_cost=execution.PAPER_BAND[1]):
    levels = signal.decision.book()
    if not levels:
        return None, "decision_book"
    asks, bids = levels[signal.side]
    if asks[0][0] - bids[0][0] > .020000001:
        return None, "decision_spread"
    if not execution.simulate_buy(asks, stake, 0, slippage, signal.decision.fee, band=(execution.PAPER_BAND[0], max_cost)):
        return None, "decision_price_depth"
    return asks[0][0], None


def execute(signal, quote, initial_ask, stake, slippage, *, revalidate=False, stable_probability=False, max_cost=execution.PAPER_BAND[1]):
    if quote is None:
        return None, "execution_missing"
    levels = quote.book(signal.decision.time + 1)
    if levels is None or quote.fee != signal.decision.fee:
        return None, "execution_book_source_fee"
    asks, bids = levels[signal.side]
    if max(asks[0][0] - bids[0][0], asks[0][0] - initial_ask) > .020000001:
        return None, "execution_spread_jump"
    fill = execution.simulate_buy(asks, stake, 0, slippage, quote.fee, band=(execution.PAPER_BAND[0], max_cost))
    if not fill:
        return None, "execution_price_depth"
    if revalidate:
        p = quote.probability
        if not numeric(p) or not 0 <= p <= 1:
            return None, "probability"
        p = p if signal.side == "up" else 1 - p
        if stable_probability:
            before = signal.decision.probability
            if not numeric(before) or not 0 <= before <= 1:
                return None, "probability"
            before = before if signal.side == "up" else 1 - before
            if p < before - .02:
                return None, "probability_dropped"
        edge = .07 if quote.data.get("regime") == "volatile" else .05
        if p < .55 or p - fill["break_even"] < edge:
            return None, "probability"
    return fill, None


def choose(epoch, shadows):
    rated = []
    for route in ROUTES:
        recent = sorted((t, ret) for t, ret in shadows[route] if epoch - WARMUP <= t < epoch)[-12:]
        if len(recent) >= 6:
            rated.append((sum(ret for _, ret in recent) / (len(recent) + 4), route))
    if not rated:
        return BASE
    score, route = max(rated, key=lambda x: x[0])
    return route if score > 0 else None


def choose_guarded(epoch, shadows):
    """Only switch away from standard ETH on evidence from settled fills."""
    scores = {}
    for route in ROUTES:
        recent = sorted((t, ret) for t, ret in shadows[route] if epoch - WARMUP <= t < epoch)[-12:]
        if len(recent) == 12:
            returns = [ret for _, ret in recent]
            scores[route] = (sum(returns) - max(0., *returns)) / len(returns)
    if BASE not in scores:
        return BASE
    route = max(scores, key=scores.get)
    return route if scores[route] > max(0., scores[BASE]) else BASE


@dataclass
class Portfolio:
    name: str
    delay: int = 5000
    slippage: float = .02
    max_cost: float = execution.PAPER_BAND[1]
    cash: float = START_CASH
    peak: float = START_CASH
    drawdown: float = 0.
    guard: adaptive5.DayGuard = field(default_factory=adaptive5.DayGuard)
    loss: loss_guard5.LossGuard = field(default_factory=loss_guard5.LossGuard)
    skipped: Counter = field(default_factory=Counter)
    closed: list = field(default_factory=list)
    reserved: tuple | None = None
    opened: tuple | None = None

    def advance(self, now, outcomes):
        if self.reserved and self.reserved[0] <= now:
            when, signal, quote, initial, stake = self.reserved
            self.reserved = None
            result, reason = execute(signal, quote, initial, stake, self.slippage,
                                     revalidate=self.name == "ETH-revalidate" or self.name in ETH4_ARMS,
                                     stable_probability=self.name == ETH4_STABLE,
                                     max_cost=self.max_cost)
            if reason:
                self.skipped[reason] += 1
            else:
                self.guard.observe(when, self.cash)
                if self.loss.permits(when) and self.guard.permits(stake, self.cash):
                    self.cash -= stake
                    self.opened = (signal, when, stake, result)
                else:
                    self.skipped["risk_stop"] += 1
        if not self.opened:
            return
        signal, when, stake, fill = self.opened
        outcome = outcomes.get(signal.slug)
        if not outcome or outcome[0] > now:
            return
        known, winner = outcome
        pnl = execution.settle_pnl(fill["shares"], stake, signal.side == winner)
        self.guard.observe(known, self.cash + stake)
        self.cash += stake + pnl
        self.guard.observe(known, self.cash)
        self.loss.settle(known, pnl)
        self.peak = max(self.peak, self.cash)
        self.drawdown = max(self.drawdown, self.peak - self.cash)
        self.closed.append(dict(slug=signal.slug, route="/".join(signal.route), side=signal.side,
                                decision_ms=signal.decision.time, fill_ms=when, known_ms=known, stake=stake,
                                pnl=pnl, all_in=fill["break_even"], fee=fill["fee"], balance=self.cash))
        self.opened = None

    def offer(self, signal, end):
        if self.reserved or self.opened:
            self.skipped["position_or_waiting"] += 1
            return
        stake = .01 * self.cash
        price, reason = estimate(signal, stake, self.slippage, max_cost=self.max_cost)
        if reason:
            self.skipped[reason] += 1
            return
        quote = signal.delayed(self.delay)
        when = quote.time if quote else min(end, signal.decision.time + MAX_DELAY)
        self.reserved = (when, signal, quote, price, stake)

    def report(self, as_of, ledger):
        net = sum(r["pnl"] for r in self.closed)
        stake = sum(r["stake"] for r in self.closed)
        shares = sum(r["stake"] / r["all_in"] for r in self.closed)
        winning_shares = sum(r["stake"] / r["all_in"] for r in self.closed if r["pnl"] > 0)
        rendered = dict(name=self.name, fills_closed=len(self.closed),
                        breakeven_pct=100 * stake / shares if shares else None,
                        realized_share_win_pct=100 * winning_shares / shares if shares else None,
                        wins=sum(r["pnl"] > 0 for r in self.closed), pnl=net,
                        roi_on_stakes=100 * net / stake if stake else None,
                        return_on_start=100 * net / START_CASH, max_drawdown=self.drawdown,
                        pnl_without_best=net - max([0.] + [r["pnl"] for r in self.closed]),
                        last_24h=sum(r["known_ms"] > as_of - 86_400_000 for r in self.closed),
                        routes=Counter(r["route"] for r in self.closed),
                        free_balance=self.cash, open=int(self.opened is not None),
                        waiting=int(self.reserved is not None), skips=self.skipped)
        if ledger:
            rendered["trades"] = self.closed
        return rendered


def run(db, start, end, as_of, *, ledger=False, deadline=None, challenger_start=None, eth4_start=None, eth55_start=None):
    horizon = min(as_of, end + SETTLEMENT_GRACE)
    warm = start - WARMUP
    outcomes = {}
    for slug, ends, known, winner in db.execute(
        "SELECT slug,end_ts,known_ts,winner FROM market_log_outcomes "
        "WHERE end_ts>? AND end_ts<=? AND known_ts>=end_ts AND known_ts<?",
        (warm // 1000, end // 1000, horizon // 1000),
    ).fetchall():
        if winner in ("Up", "Down") and slug in {f"{a.lower()}-updown-5m-{ends-300}" for a in ASSETS}:
            outcomes[slug] = ((known + 1) * 1000, winner.lower())
    portfolios = [Portfolio(name) for name in PLANS] + [Portfolio("ETH-revalidate", delay=10000)]
    if challenger_start is not None and start <= challenger_start < min(end, horizon):
        portfolios.extend((Portfolio(CHALLENGER), Portfolio(CHALLENGER_CONTROL)))
    if eth4_start is not None and start <= eth4_start < min(end, horizon):
        portfolios.extend(Portfolio(name, slippage=.04) for name in ETH4_ARMS)
    if eth55_start is not None and start <= eth55_start < min(end, horizon):
        portfolios.extend((
            Portfolio(ETH55_CAP, max_cost=.55),
            Portfolio(ETH55_STRESS, max_cost=.55, slippage=.04),
            Portfolio(ETH55_CONTROL),
        ))
    shadows = {route: [] for route in ROUTES}
    volatility = {a: deque(maxlen=48) for a in ASSETS}
    coverage = Counter()
    sources = Counter()
    current_epochs = 0
    for epoch in range(warm, min(end, horizon), SPAN):
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("PAPER adaptive report budget")
        signals, minute, assets = read_window(db, epoch, horizon)
        for route in ROUTES:
            shadows[route] = [row for row in shadows[route] if row[0] >= epoch - WARMUP]
        route = choose(epoch, shadows)
        guarded_route = choose_guarded(epoch, shadows) if challenger_start is not None and epoch >= challenger_start else BASE
        if epoch >= start:
            current_epochs += 1
            coverage.update(assets)
        prior = {a: [s for at,s in volatility[a] if at >= epoch - 4*3_600_000] for a in ASSETS}
        for signal in signals:
            if epoch >= start:
                sources.update(["/".join(signal.route)])
                for book in portfolios:
                    book.advance(signal.decision.time, outcomes)
                    if book.name in ETH55_ARMS and epoch < eth55_start:
                        continue
                    if book.name in ETH4_ARMS and epoch < eth4_start:
                        continue
                    if book.name in (CHALLENGER, CHALLENGER_CONTROL) and epoch < challenger_start:
                        continue
                    selected = {"BTC-ETH-rotation": route, CHALLENGER: guarded_route}.get(book.name, BASE)
                    if signal.route != selected:
                        continue
                    if book.name == "ETH-volatility":
                        level = sigma(signal.decision)
                        hist = prior[signal.route[0]]
                        if level is None or len(hist) < 12 or level > quantiles(hist, n=3, method="inclusive")[1]:
                            book.skipped["volatility"] += 1
                            continue
                    book.offer(signal, epoch + SPAN)
            outcome = outcomes.get(signal.slug)
            if outcome:
                price, reason = estimate(signal, 3., .02)
                if not reason:
                    filled, _ = execute(signal, signal.delayed(5000), price, 3., .02)
                    if filled:
                        known, winner = outcome
                        ret = execution.settle_pnl(filled["shares"], 3., signal.side == winner) / 3.
                        shadows[signal.route].append((known, ret))
        for asset, quote in minute.items():
            value = sigma(quote)
            if value and quote.data.get("spot_guard") is False:
                volatility[asset].append((epoch, value))
    for book in portfolios:
        book.advance(horizon, outcomes)
    return dict(status="observed" if coverage else "no_forward_data",
                window_start=render_time(start), window_end=render_time(end),
                as_of=render_time(horizon), elapsed_windows=current_epochs,
                windows_with_snapshots=coverage, standard_and_minute_signals=sources,
                portfolios=[dict(p.report(horizon, ledger), min_delay_ms=p.delay) for p in portfolios])


@contextmanager
def journal(path):
    if path.suffix == ".gz":
        # A gzip export is an offline artifact. Plain SQLite is opened read-only
        # and avoids unpacking the journal into RAM.
        with closing(sqlite3.connect(":memory:")) as db, gzip.open(path, "rb") as source:
            db.deserialize(source.read())
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            yield db
    else:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN")
            yield db


def parse_time(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("use ISO 8601 with a time zone")
    return int(dt.timestamp() * 1000)


def render_time(stamp):
    return datetime.fromtimestamp(stamp / 1000, vol5.LOCAL).isoformat()


REPORT_SECONDS = 8
REPORT_NAMES = {
    "ETH-revalidate": "ETH · повторная проверка",
    "BTC-ETH-rotation": "BTC/ETH · переключение",
    "ETH-volatility": "ETH · фильтр волатильности",
    "ETH-standard": "ETH · стандарт",
    CHALLENGER: "BTC/ETH · переключение после 12 закрытий",
    CHALLENGER_CONTROL: "ETH · стандарт с того же старта",
    ETH4_REPEAT: "ETH 4¢ · повторная проверка",
    ETH4_STABLE: "ETH 4¢ · защита от ослабления сигнала",
    ETH55_CAP: "ETH до 55¢ · резерв 2¢",
    ETH55_STRESS: "ETH до 55¢ · резерв 4¢",
    ETH55_CONTROL: "ETH до 70¢ · контроль с тем же стартом",
}
REASONS = {
    "decision_book": "первый стакан, источник или комиссия",
    "decision_spread": "широкий спред на сигнале",
    "decision_price_depth": "цена или глубина на сигнале",
    "position_or_waiting": "уже есть позиция или ожидание",
    "execution_missing": "нет кадра в интервале",
    "execution_book_source_fee": "стакан, источник или комиссия на входе",
    "execution_spread_jump": "спред или рост ask",
    "execution_price_depth": "цена или глубина на входе",
    "probability": "повторная проверка вероятности",
    "probability_dropped": "вероятность снизилась более чем на 2 п.п.",
    "risk_stop": "пауза или лимит потерь",
    "volatility": "волатильность или мало истории",
}


def report(path, now):
    """Render one report section without a long read transaction on BotHost."""
    start, end = parse_time(TRIAL_START), parse_time(TRIAL_END)
    header = ["Адаптивные BTC/ETH 5m · PAPER · 1% свободного баланса",
              "01.01–04.01 05:30 Челябинск · $300 на вариант · цена с расходами до 70¢."]
    if now * 1000 <= start:
        return "\n".join([*header, "Окно ещё не началось."])
    deadline = time.monotonic() + REPORT_SECONDS
    try:
        uri = Path(path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=.08, isolation_level=None)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA temp_store=MEMORY")
            db.set_progress_handler(lambda: time.monotonic() >= deadline, 10_000)
            result = run(db, start, end, now * 1000, deadline=deadline,
                         challenger_start=parse_time(CHALLENGER_START), eth4_start=parse_time(ETH4_START),
                         eth55_start=parse_time(ETH55_START))
    except TimeoutError:
        return "\n".join([*header, "Превышен лимит времени расчёта. Итог недоступен."])
    except sqlite3.OperationalError as exc:
        if (getattr(exc, "sqlite_errorcode", 0) & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return "\n".join([*header, "Журнал занят. Итог недоступен."])
        if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
            return "\n".join([*header, "Превышен лимит времени расчёта. Итог недоступен."])
        raise
    expected = result["elapsed_windows"]
    coverage = result["windows_with_snapshots"]
    phase = "Окно идёт" if now * 1000 < end else (
        "Ожидание последних исходов" if now * 1000 < end + SETTLEMENT_GRACE else "Окно завершено")
    lines = [*header, f"{phase}. Срез {result['as_of']} · покрытие BTC {coverage.get('BTC', 0)}/{expected}, "
                      f"ETH {coverage.get('ETH', 0)}/{expected}."]
    if result["status"] == "no_forward_data":
        return "\n".join([*lines, "В журнале нет снимков этого окна. Итог недоступен."])
    if min(coverage.get(a, 0) for a in ASSETS) < expected:
        lines.append("Покрытие неполное. Итоги относятся к имеющимся снимкам.")
    for p in result["portfolios"]:
        roi = "—" if p["roi_on_stakes"] is None else f"{p['roi_on_stakes']:+.2f}%"
        wins, closed, active = p["wins"], p["fills_closed"], p["open"]
        lines.append(f"{REPORT_NAMES[p['name']]} · от {p['min_delay_ms']//1000} с · входов {closed+active}, "
                     f"побед {wins}/{closed}, открыто {active} · P/L ${p['pnl']:+.2f} · ROI на ставку {roi} · "
                     f"просадка ${p['max_drawdown']:.2f} · без лучшей ${p['pnl_without_best']:+.2f}")
        if p["name"] == ETH4_REPEAT:
            lines.append("  Сравнение ETH 4¢ · отдельный старт 01.01 15:30 Челябинск · $300 на вариант.")
        if p["name"] in (CHALLENGER, CHALLENGER_CONTROL):
            routes = ", ".join(f"{route} {count}" for route, count in p["routes"].most_common()) or "пока нет"
            lines.append(f"  Отдельный старт 01.01 15:00 Челябинск · закрытия по сигналам {routes}")
        if p["name"] == ETH55_CAP:
            lines.append("  Сравнение ценовых лимитов · отдельный старт 02.01 21:30 Челябинск · $300 на вариант.")
        if p["name"] in ETH4_ARMS + ETH55_ARMS and p["breakeven_pct"] is not None:
            lines.append(f"  Доля выигравших контрактов {p['realized_share_win_pct']:.2f}% · "
                         f"безубыточность {p['breakeven_pct']:.2f}% (с весом по числу контрактов).")
        skips = ", ".join(f"{REASONS[key]} {num}" for key, num in p["skips"].most_common())
        if skips:
            lines.append(f"  Отказы · {skips}")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("--start", default=TRIAL_START)
    parser.add_argument("--end", default=TRIAL_END)
    parser.add_argument("--as-of")
    parser.add_argument("--challenger-start", help="explicit start of the separate guarded rotation")
    parser.add_argument("--eth4-start", help="explicit start of the separate ETH 4-cent comparison")
    parser.add_argument("--eth55-start", help="explicit start of the ETH price-limit comparison")
    parser.add_argument("--ledger", action="store_true")
    args = parser.parse_args(argv)
    try:
        start, end = parse_time(args.start), parse_time(args.end)
        now = int(time.time() * 1000)
        as_of = parse_time(args.as_of) if args.as_of else now
        if (start % SPAN or end % SPAN or not 0 < end-start <= 7*86_400_000 or as_of > now
                or as_of < start - WARMUP):
            raise ValueError("use aligned 5m boundaries, a trial of up to 7 days, and a valid as-of time")
        candidate_start = parse_time(args.challenger_start) if args.challenger_start else None
        eth4_start = parse_time(args.eth4_start) if args.eth4_start else None
        eth55_start = parse_time(args.eth55_start) if args.eth55_start else None
        if any(t is not None and (t % SPAN or not start <= t < end) for t in (candidate_start, eth4_start, eth55_start)):
            raise ValueError("each added comparison must start on a 5m boundary within the trial")
        with journal(args.journal) as db:
            result = run(db, start, end, as_of, ledger=args.ledger,
                         challenger_start=candidate_start, eth4_start=eth4_start, eth55_start=eth55_start)
    except (ValueError, sqlite3.Error, OSError) as exc:
        parser.exit(2, f"PAPER report error: {exc}\n")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "observed" else 3


if __name__ == "__main__":
    raise SystemExit(main())
