"""PAPER-only diagnostic over the existing 15-minute research journal."""
from __future__ import annotations

from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
import time

from .execution import fee_per_share
from .research15 import ASSETS, WINDOW, pair_ready

LOT = 9  # number of UP+DOWN pairs, not dollars
RESERVE = .05  # USD per operation: scenario assumption, not a measured network fee
SIDES = ("up", "down")
EPS = 1e-9


def schedule(raw):
    try:
        rate, exponent = map(float, raw)
        if 0 <= rate <= 1 and math.isfinite(exponent) and exponent > 0:
            return rate, exponent
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def fresh(frame, start):
    if not frame or not start * 1000 <= frame["received_ms"] < (start + WINDOW) * 1000:
        return False
    return all(
        (book := frame["books"].get(side)) and book.get("stamp_ms") is not None
        and 0 <= frame["received_ms"] - book["stamp_ms"] <= 2000 and book.get("asks")
        for side in SIDES
    )


def ladder(frame, side, fees, *, sell=False):
    levels = []
    for price, qty in frame["books"][side].get("bids" if sell else "asks", ()):
        if 0 < price < 1 and math.isfinite(qty) and qty > 0:
            levels.append((price, qty))
    for price, qty in sorted(levels, reverse=sell):
        fee = fee_per_share(price, fees)
        yield (price - fee if sell else price + fee), qty


def fill(levels, quantity):
    remaining, value = quantity, 0.
    for price, depth in levels:
        size = min(remaining, depth)
        value += price * size
        remaining -= size
        if remaining <= EPS:
            return value
    return None


def positive_depth(up, down):
    """Volume at paired levels with positive marginal gain, net of both fees."""
    up, down = iter(up), iter(down)
    a, b = next(up, None), next(down, None)
    volume = gross = 0.
    while a and b and a[0] + b[0] < 1 - EPS:
        size = min(a[1], b[1])
        volume += size
        gross += size * (1 - a[0] - b[0])
        a = (a[0], a[1] - size) if a[1] - size > EPS else next(up, None)
        b = (b[0], b[1] - size) if b[1] - size > EPS else next(down, None)
    return (volume, gross - RESERVE) if gross > RESERVE + EPS else (0., 0.)


def evaluate(start, payload):
    fees = schedule(payload.get("fee"))
    first, after = payload.get("first"), payload.get("after")
    if fees is None or not fresh(first, start):
        return None
    before = {side: list(ladder(first, side, fees)) for side in SIDES}
    volume, net = positive_depth(*(before[s] for s in SIDES))
    initial = {side: fill(before[side], LOT) for side in SIDES}
    signal = all(v is not None for v in initial.values()) and sum(initial.values()) + RESERVE < LOT - EPS
    delayed = fresh(after, start) and pair_ready(first, after, fees)
    persisted = False
    stress = {}
    if signal and delayed:
        later = {side: fill(ladder(after, side, fees), LOT) for side in SIDES}
        persisted = all(v is not None for v in later.values()) and sum(later.values()) + RESERVE < LOT - EPS
        for side, opposite in (("up", "down"), ("down", "up")):
            if later[opposite] is not None and initial[side] + later[opposite] + RESERVE < LOT - EPS:
                continue
            exit_value = fill(ladder(after, side, fees, sell=True), LOT)
            stress[side] = None if exit_value is None else exit_value - initial[side] - RESERVE
    return volume, net, signal, delayed, persisted, stress


def report(path, now=None):
    now = time.time() if now is None else now
    lines = ["BTC + ETH · парный арбитраж 15 минут · PAPER · последние 24 ч",
             f"UP + DOWN одного рынка: $1 за пару. Фиксированный тест: {LOT} пар. Комиссия каждой стороны по журналу, резерв ${RESERVE:.2f} на объединение или выход (допущение)."]
    stats = {asset: dict(rows=0, valid=0, paired=0, opportunities=0, markets=set(), depth=0., net=0.,
                         signals=0, delayed=0, kept=0, risk=0, no_exit=0, worst=None) for asset in ASSETS}
    try:
        uri = Path(path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
            for asset, start, raw in db.execute(
                "SELECT asset,start,payload FROM snapshots WHERE received_ms>=? AND received_ms<=?",
                (int((now - 86400) * 1000), int(now * 1000)),
            ):
                if asset not in stats:
                    continue
                row = stats[asset]
                row["rows"] += 1
                try:
                    result = evaluate(start, json.loads(raw))
                except (TypeError, ValueError, KeyError, OverflowError, IndexError, AttributeError):
                    continue
                if result is None:
                    continue
                volume, net, signal, delayed, persisted, stress = result
                row["valid"] += 1
                row["paired"] += bool(delayed)
                if volume:
                    row["opportunities"] += 1
                    row["markets"].add(start)
                    row["depth"] = max(row["depth"], volume)
                    row["net"] = max(row["net"], net)
                if signal:
                    row["signals"] += 1
                    row["delayed"] += bool(delayed)
                    row["kept"] += persisted
                for value in stress.values():
                    row["risk"] += 1
                    if value is None:
                        row["no_exit"] += 1
                    elif row["worst"] is None or value < row["worst"]:
                        row["worst"] = value
    except sqlite3.Error:
        return "\n".join([*lines, "Журнал 15 минут отсутствует или пока недоступен."])
    for asset, s in stats.items():
        lines.append(f"{asset} · пригодных исходных замеров {s['valid']}/{s['rows']}; с повторным стаканом {s['paired']}.")
        lines.append(f"  Пара дешевле $1 после расходов: {s['opportunities']} замеров, {len(s['markets'])} рынков.")
        if s["opportunities"]:
            lines.append(f"  Максимумы одного замера: {s['depth']:.2f} пар по глубине; ${s['net']:+.2f} расчётного итога.")
        lines.append(f"  Для {LOT} пар: сигналов {s['signals']}; проверено ≥5 с: {s['delayed']}; ещё выгодно {s['kept']}.")
        if s["risk"]:
            worst = "нет расчёта" if s["worst"] is None else f"${s['worst']:+.2f}"
            lines.append(f"  Куплена одна сторона, вторую невыгодно или нельзя взять: {s['risk']} сценариев; худший выход по bid: {worst}; не хватило глубины выхода: {s['no_exit']}.")
    lines += ["Это цены на снимках, не исполнения и не сплошное наблюдение. Снимки раз в минуту пропускают короткие возможности.",
              "При пропущенном повторном стакане риск одной стороны не рассчитан. Счета и настройки не меняются."]
    return "\n".join(lines)
