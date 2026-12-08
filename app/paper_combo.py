"""Read-only BTC+ETH portfolio replay of the early PAPER rule defaults."""
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sqlite3

from . import btc_filters as filters, config, edge, paper_learning

DAY = 86400
DAYS = 3
CASH = 300.
FRACTION = .03
EARLY = {"min_elapsed": 60, "min_seconds_left": 40, "min_edge": .06,
         "min_price": .10, "max_price": .90, "slippage": .01, "fee_pct": 1.}
ASSETS = ("BTC", "ETH")


@dataclass(frozen=True)
class Offer:
    asset: str
    slug: str
    timestamp: int
    release: int
    won: bool
    target: int
    quote: dict
    candidate: tuple


def candidate(window, asset):
    """First repeated 55%/edge candidate, re-priced on its own next fresh snapshot."""
    previous = None
    for i, row in enumerate(window):
        active = filters._input(row, EARLY)
        pick = filters._initial(active, .55) if active else None
        old, previous = previous, (row["observed_ms"], pick) if pick else None
        if not (pick and old and 0 < row["observed_ms"] - old[0] <= 15000
                and old[1][0].side == pick[0].side and old[1][1] != pick[1]):
            continue
        target, quote = filters.delayed_quote(row, window[i+1:], pick)
        if quote is None:
            return None
        won = row["winner"].lower() == pick[0].side
        return Offer(asset, row["slug"], quote["observed_ms"], (row["known_ts"] + 1)*1000,
                     won, target, quote, pick)
    return None


def simulate(offers):
    """One global slot; quotes can only fill when the last outcome was known."""
    fills, skips = [], Counter()
    cash, release = CASH, 0
    for offer in sorted(offers, key=lambda o: (o.timestamp, o.asset, o.slug)):
        if offer.timestamp < release:
            skips["занята общая позиция"] += 1
            continue
        stake = round(cash * FRACTION, 2)
        if stake < 5:
            skips["ставка ниже $5"] += 1
            continue
        fill, why = filters.delayed_fill(offer.quote, offer.target, offer.candidate, EARLY, stake=stake)
        if fill is None:
            skips[why] += 1
            continue
        pnl = (fill["shares"] if offer.won else 0) - stake
        cash += pnl
        release = offer.release
        fills.append((offer.asset, offer.won, pnl))
    return fills, skips


def report(path, now):
    shift = config.DAY_UTC_OFFSET * 3600
    end = (now + shift) // DAY * DAY - shift
    start = end - DAYS * DAY
    periods = [start + DAY*i for i in range(DAYS)]
    offers, coverage, fallback = defaultdict(list), defaultdict(set), defaultdict(set)
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as conn:
        conn.row_factory = sqlite3.Row
        for asset in ASSETS:
            # Load a bounded range with room for the current partial day as well.
            windows = paper_learning.windows_for(conn, asset, now, max_windows=(DAYS+1)*288)
            for window in windows:
                close = window[0]["end_ts"]
                opens = close - edge.WINDOW_SECONDS
                if not start <= opens < end:
                    continue
                day = start + (opens-start)//DAY*DAY
                valid = [r for r in window if filters._input(r, EARLY) is not None
                         and EARLY["min_elapsed"] <= r["features"]["elapsed"] <= edge.WINDOW_SECONDS-EARLY["min_seconds_left"]]
                if not valid:
                    continue
                coverage[day, asset].add(close)
                if any("regime" not in r["features"] for r in valid):
                    fallback[day].add((asset, close))
                chosen = candidate(window, asset)
                if chosen is not None:
                    offers[day].append(chosen)
    lines = [
        "BTC + ETH · ранние правила · общий PAPER-портфель",
        "Прежние значения по умолчанию: 55%, повторное подтверждение, преимущество +6 п.п., цена 10–90¢, окно 60–260 с.",
        "Каждые сутки отдельно: $300, ставка 3%, одна общая позиция до известного исхода, комиссия, 5 с/+2¢ сверх базового проскальзывания. Сигнал проверяется на $10, исполнение — на 3% от баланса. Стоп-серии и дневная авто-пауза не моделируются.",
    ]
    for day in periods:
        label = datetime.fromtimestamp(day, timezone(timedelta(seconds=shift))).strftime("%d.%m")
        fills, skips = simulate(offers[day])
        total = sum(f[2] for f in fills)
        wins = sum(f[1] for f in fills)
        counts = Counter(f[0] for f in fills)
        btc, eth = (len(coverage[day, asset]) for asset in ASSETS)
        line = f"{label}: {len(fills)} сделок, {wins} побед · BTC {counts['BTC']}, ETH {counts['ETH']} · P/L ${total:+.2f}"
        if fills:
            best = max(f[2] for f in fills)
            if best > 0:
                line += f" · без лучшей ${total-best:+.2f}" if len(fills) > 1 else " · без лучшей нет сделок"
        lines.extend((line, f"  Покрытие: BTC {btc}/288, ETH {eth}/288 · пропущено из-за открытой позиции: {skips['занята общая позиция']}."))
        if fallback[day]:
            lines.append(f"  Окон без режима рынка: {len(fallback[day])}; применён более строгий порог +2 п.п.")
        if btc == eth == 288 and len(fills) >= 30 and wins * 30 >= len(fills)*25 and total-best > 0:
            lines.append("  Цель достигнута в расчёте за этот день; это не подтверждение стабильности.")
    lines.append("Только исторический расчёт, не сделки счёта. Настройки и баланс не меняются.")
    return "\n".join(lines)
