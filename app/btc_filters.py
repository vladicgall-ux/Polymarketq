"""PAPER-only snapshot replay of the two BTC filters in the daily report."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import sqlite3

from . import edge, paper_learning
from .execution import simulate_buy
from .strategy import AdaptiveStrategy, Snapshot

STAKE = 10.0
PROFILES = (("Без двух фильтров", 0., False), ("Только 55%", .55, False),
            ("Только подтверждение", 0., True), ("55% + подтверждение", .55, True))
DAY = 86400
MAX_WINDOWS = 450
STRATEGY = AdaptiveStrategy()
DELAY, EXTRA_SLIP = edge.PRIMARY_SCENARIO


def _input(row, cfg):
    f = row["features"]
    if f.get("spot_guard") is not False or edge.fee_schedule(row) is None:
        return None
    books = {s: edge.levels(row, s) for s in ("up", "down")}
    asks = {s: min(books[s])[0] if books[s] and edge.quote_is_fresh(row, s) else None for s in books}
    if all(p is None for p in asks.values()):
        return None
    # Old records lack regime. Use the stricter volatile surcharge and label the replay.
    regime = f.get("regime") or "volatile"
    snap = Snapshot(row.get("asset", "BTC"), row["slug"], row["p_up"], f["elapsed"],
                    row["end_ts"] - row["observed_ms"] / 1000, regime,
                    "up", "up", asks["up"], "down", "down", asks["down"])
    config = {**cfg, "fee_schedule": edge.fee_schedule(row), "slippage": f.get("slippage", cfg["slippage"])}
    fingerprint = (f.get("open_price"), f.get("spot"), tuple(books["up"]), tuple(books["down"]))
    return snap, config, books, fingerprint


def _initial(active, probability):
    snap, cfg, books, fingerprint = active
    dec = STRATEGY.evaluate(snap, {**cfg, "min_model_probability": probability})
    if dec.action != "BUY":
        return None
    fill = simulate_buy(books[dec.side], STAKE, 0, cfg["slippage"], cfg["fee_schedule"])
    if fill and fill["entry"] <= cfg["max_price"] and dec.p - fill["break_even"] >= dec.need:
        return dec, fingerprint, cfg["slippage"]
    return None


def delayed_quote(row, after, candidate):
    target = row["observed_ms"] + DELAY * 1000
    quote = next((r for r in after if r["observed_ms"] >= target), None)
    return (target, quote) if quote is not None and quote["observed_ms"] <= target + 7000 else (target, None)


def delayed_fill(quote, target, candidate, cfg, *, stake=STAKE, extra_slip=EXTRA_SLIP):
    dec, _, slippage = candidate
    if quote is None:
        return None, "нет снимка после задержки"
    if quote["end_ts"] - quote["observed_ms"] / 1000 < cfg["min_seconds_left"]:
        return None, "истёк период входа"
    if not edge.quote_is_fresh(quote, dec.side, not_before=target):
        return None, "нет свежего стакана"
    fee = edge.fee_schedule(quote)
    if quote["features"].get("spot_guard") is not False or fee is None:
        return None, "нет спот-проверки или комиссии"
    book = edge.levels(quote, dec.side)
    if not book or not cfg["min_price"] <= min(book)[0] <= cfg["max_price"]:
        return None, "цена вне диапазона"
    fill = simulate_buy(book, stake, 0, slippage + extra_slip, fee)
    if not fill or fill["entry"] > cfg["max_price"] or dec.p - fill["break_even"] < dec.need:
        return None, "недостаточно преимущества или глубины после расходов"
    return fill, None


def _execute(row, after, candidate, cfg):
    target, quote = delayed_quote(row, after, candidate)
    fill, reason = delayed_fill(quote, target, candidate, cfg)
    if fill is None:
        return None, reason
    won = row["winner"].lower() == candidate[0].side
    return (won, (fill["shares"] if won else 0) - STAKE), None


def compare(windows, cfg):
    coverage = set()
    fallback = 0
    results = [dict(signals=0, fills=[], misses=Counter()) for _ in PROFILES]
    seen = set()
    for window in windows:
        if not window or window[0]["slug"] in seen:
            continue
        seen.add(window[0]["slug"])
        state = [None] * len(PROFILES)
        done = set()
        used_fallback = False
        for i, row in enumerate(window):
            active = _input(row, cfg)
            if active is not None:
                snap = active[0]
                if snap.elapsed >= cfg["min_elapsed"] and snap.left >= cfg["min_seconds_left"]:
                    coverage.add(row["end_ts"])
                    used_fallback |= "regime" not in row["features"]
            candidates = {p: _initial(active, p) if active else None for p in (0., .55)}
            for j, (_, p, confirmation) in enumerate(PROFILES):
                if j in done:
                    continue
                candidate = candidates[p]
                previous = state[j]
                state[j] = None if candidate is None else (row["observed_ms"], candidate)
                if candidate is None:
                    continue
                if confirmation and not (previous and 0 < row["observed_ms"] - previous[0] <= 15000
                                         and previous[1][0].side == candidate[0].side
                                         and previous[1][1] != candidate[1]):
                    continue
                done.add(j)
                metric = results[j]
                metric["signals"] += 1
                fill, why = _execute(row, window[i+1:], candidate, cfg)
                if fill:
                    metric["fills"].append((row["end_ts"], *fill))
                else:
                    metric["misses"][why] += 1
            if len(done) == len(PROFILES):
                break
        fallback += used_fallback
    return coverage, fallback, results


def report(path, now, cfg):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as conn:
        conn.row_factory = sqlite3.Row
        coverage, fallback, results = compare(paper_learning.windows_for(conn, "BTC", now, max_windows=MAX_WINDOWS), cfg)
    latest = max(coverage, default=0)
    slots = sum(latest - DAY < end <= latest for end in coverage)
    local_date = datetime.fromtimestamp(latest, timezone.utc).strftime("%d.%m %H:%M UTC") if latest else "нет данных"
    lines = [
        "BTC · 4 варианта фильтров · PAPER",
        f"Проверено окон: {len(coverage)} · последние 24 ч до {local_date}: {slots}/288 окон.",
        "Ставка $10, комиссия рынка, +2¢ сверх обычного проскальзывания, первый свежий снимок после 5 с.",
        "Подтверждение воспроизводится на соседних снимках, а не на всех событиях. Остальные пороги — текущие настройки.",
    ]
    if fallback:
        lines.append(f"В {fallback} окнах не записан режим рынка: применён более строгий порог +2 п.п. к преимуществу.")
    for (label, _, _), r in zip(PROFILES, results):
        fills = r["fills"]
        wins = sum(won for _, won, _ in fills)
        pnl = sum(p for _, _, p in fills)
        line = f"{label}: {len(fills)}/{r['signals']} исполнений · {wins} побед · P/L ${pnl:+.2f}"
        if fills:
            best = max(p for _, _, p in fills)
            line += f" · ROI {pnl / (len(fills) * STAKE):+.1%}"
            if best > 0:
                line += f" · без лучшей ${pnl - best:+.2f}" if len(fills) > 1 else " · без лучшей нет сделок"
        lines.append(line)
        recent = [f for f in fills if latest - DAY < f[0] <= latest]
        count, won = len(recent), sum(f[1] for f in recent)
        day_pnl = sum(f[2] for f in recent)
        suffix = " · неполное покрытие" if slots < 288 else ""
        lines.append(f"  За последние 24 ч: {count} сделок, {won} побед · P/L ${day_pnl:+.2f}{suffix}.")
        if (slots == 288 and count >= 30 and won * 30 >= 25 * count and day_pnl > 0
                and day_pnl - max(f[2] for f in recent) > 0):
            lines.append("  Цель достигнута на этом отрезке; нужен повтор на новых окнах.")
    lines.append("Цель: 30 исполнений с долей побед от 25/30 и положительным итогом после расходов. Отчёт не меняет счета.")
    return "\n".join(lines)
