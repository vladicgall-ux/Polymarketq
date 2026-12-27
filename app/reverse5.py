"""Forward PAPER-only portfolio reconstructed from timestamped market observations."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from . import vol5
from .execution import PAPER_BAND, simulate_buy

START = int(datetime(2026, 12, 17, 9, tzinfo=vol5.LOCAL).timestamp())
END = START + 2*86400
STAKE = 9.
BANK = 300.


def entry(start, samples, *, stake=STAKE):
    pair = vol5.select(sorted(samples))
    if not pair:
        return None, "нет пары снимков"
    t, u = pair
    try:
        first, second = decode_snapshot(samples[t]), decode_snapshot(samples[u])
        feat = first.get("vol5")
        if not feat:
            return None, "нет сигнала первой минуты"
        a = vol5._frame(first, start+t)
        b = vol5._frame(second, start+u, start+t+5000)
        fee = first.get("fee_schedule")
        if not a or not b or not fee or fee != second.get("fee_schedule"):
            return None, "стаканы или комиссия"
        result = vol5.entries(feat, a, b, fee).get(vol5.RULES[2])
        if not result:
            return None, "разворот не прошёл условия"
        side, _ = result
        i = 0 if side == "up" else 2
        # The entire stake must fit at the displayed best ask at both snapshots.
        buy = [simulate_buy([frame[i:i+2]], stake, 0., .02, fee, band=PAPER_BAND)
               for frame in (a, b)]
        if not all(buy) or not math.isfinite(buy[1]["shares"]):
            return None, "на $9 не хватает глубины" if stake == STAKE else "не хватает глубины на ставку"
        return (side, buy[1]["shares"], start+u), None
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        return None, "некорректный снимок"


def portfolio(rows, now):
    balance, high, drawdown = BANK, BANK, 0.
    opened, closed, skips, days = None, [], Counter(), Counter()

    def settle(through_ms):
        nonlocal opened, balance, high, drawdown
        if opened is None:
            return
        side, shares, stamp, winner, known = opened
        if winner not in vol5.SIDES or known is None or known*1000 > through_ms:
            return
        won = side == winner
        payout = shares if won else 0.
        balance += payout
        high = max(high, balance)
        drawdown = max(drawdown, high-balance)
        closed.append((won, payout-STAKE))
        day = datetime.fromtimestamp(known, vol5.LOCAL).strftime("%d.%m")
        days[day] += 1
        opened = None

    for asset, start, samples, winner, known in rows:
        if asset != "BTC" or not START*1000 <= start < END*1000:
            continue
        trade, reason = entry(start, samples)
        if trade is None:
            skips[reason] += 1
            continue
        side, shares, stamp = trade
        if stamp > now*1000:
            continue
        settle(stamp)
        if opened is not None:
            skips["предыдущая позиция не рассчитана"] += 1
        elif balance < STAKE:
            skips["не хватает виртуального баланса"] += 1
        else:
            balance -= STAKE
            opened = (side, shares, stamp, winner, known)
    settle(now*1000)
    return balance, opened, closed, drawdown, skips, days


def report(path, now):
    lines = ["BTC 5m · разворот · виртуальный PAPER-портфель",
             "17.12 09:00 — 19.12 09:00 Челябинск · $300 · $9 · одна позиция.",
             "Комиссия, +2¢, 5–12 с, максимум 70¢ после расходов. Правила зафиксированы."]
    if now < START:
        return "\n".join(lines + ["Старт в 09:00 по Челябинску."])
    if now >= START+13*86400:
        return "\n".join(lines + ["Расчёт недоступен: исходный журнал уже может быть очищен."])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True)) as db:
        rows = vol5._windows(db, now, since=START+300, until=END+1, include_known=True)
        balance, opened, closed, dd, skips, days = portfolio(rows, now)
    n = len(closed)
    pnl = sum(p for _, p in closed)
    lines += ["Новые входы завершены." if now >= END else "Принимаются новые окна.",
              f"Свободно ${balance:.2f} · открыто {int(opened is not None)}/1.",
              f"Закрыто {n} · побед {sum(w for w, _ in closed)} · P/L ${pnl:+.2f} · просадка ${dd:.2f}."]
    if n:
        lines.append(f"ROI {pnl/(STAKE*n):+.2%}.")
    if n > 1:
        lines.append(f"Без лучшей ${pnl-max(p for _, p in closed):+.2f}.")
    if days:
        lines.append("Закрыто по датам (Челябинск): " + "; ".join(f"{d}: {n}" for d, n in sorted(days.items())))
    if skips:
        lines.append("Пропуски: " + "; ".join(f"{why}: {n}" for why, n in skips.most_common()))
    lines.append("Баланс восстановлен по журналу в порядке событий. Основной счёт не меняется.")
    return "\n".join(lines)
