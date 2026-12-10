"""Read-only replay of early exits on the isolated ETH 15m PAPER ledger."""
import argparse
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3

from . import pair15, unified15
from .execution import fee_per_share
from .research15 import WINDOW, pair_ready

TARGET_RETURN = 0.05
SELL_SLIPPAGE = 0.02


def proceeds(frame, start, side, quantity, fee):
    if not frame or not start * 1000 <= frame["received_ms"] < (start + WINDOW) * 1000:
        return None
    book = frame["books"].get(side, {})
    stamp = book.get("stamp_ms")
    if stamp is None or not 0 <= frame["received_ms"] - stamp <= 2000:
        return None
    levels = []
    for bid, depth in sorted(book.get("bids", ()), reverse=True):
        price = bid - SELL_SLIPPAGE
        if 0 < price < 1 and math.isfinite(depth) and depth > 0:
            levels.append((price - fee_per_share(price, fee), depth))
    return pair15.fill(levels, quantity)


def replay(start, entry_stamp, side, stake, quantity, hold_pnl, snapshots):
    # The wallet stores the signal timestamp. Recover the actual simulated fill
    # timestamp from its delayed snapshot and verify it against the ledger.
    entry = next((p for p in snapshots if p["first"]["received_ms"] == entry_stamp), None)
    if entry is None:
        return None
    first, after = entry["first"], entry.get("after")
    fee = pair15.schedule(entry.get("fee"))
    if not pair_ready(first, after, fee) or not pair15.fresh(after, start):
        return None
    recorded_quantity = unified15.shares(after, side, fee, stake)
    if recorded_quantity is None or not math.isclose(recorded_quantity, quantity, rel_tol=1e-8):
        return None
    entry_time = after["received_ms"]
    target = stake * (1 + TARGET_RETURN)
    signal = checked = False
    for row in snapshots:
        primary, delayed = row["first"], row.get("after")
        if primary["received_ms"] <= entry_time:
            continue
        fees = pair15.schedule(row.get("fee"))
        if fees is None:
            continue
        initial = proceeds(primary, start, side, quantity, fees)
        if initial is None:
            continue
        checked = True
        if initial < target:
            continue
        signal = True
        if not pair_ready(primary, delayed, fees):
            continue
        later = proceeds(delayed, start, side, quantity, fees)
        if later is not None and later >= target:
            return later - stake, True, True
    if checked:
        return hold_pnl, signal, False
    return None


def readonly(path):
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2)


def report(journal, wallet):
    lines = ["ETH 15m · проверка раннего выхода · PAPER",
             "Фиксация +5% к ставке, продажа всей позиции по bids, комиссия и −2¢ на акцию.",
             "Повторная проверка через 5–12 с. Если цена или глубина не выдержали, позиция остаётся до итога или следующего сигнала."]
    try:
        with closing(readonly(wallet)) as ledger, closing(readonly(journal)) as source:
            trades = ledger.execute("""SELECT start,stamp,side,stake,qty,pnl FROM decisions
                WHERE side IN ('up','down') AND winner IN ('up','down') AND pnl IS NOT NULL
                  AND qty>0 AND stake>0 ORDER BY start""").fetchall()
            comparisons = []
            for start, stamp, side, stake, qty, pnl in trades:
                rows = source.execute("""SELECT payload FROM snapshots
                    WHERE asset='ETH' AND start=? AND received_ms>=? ORDER BY received_ms""", (start, stamp))
                try:
                    result = replay(start, stamp, side, stake, qty, pnl, [json.loads(row[0]) for row in rows])
                except (KeyError, ValueError, TypeError, ArithmeticError, AttributeError):
                    result = None
                if result is not None:
                    comparisons.append((stake, pnl, *result))
    except sqlite3.Error:
        return "\n".join([*lines, "Журнал или счёт ETH 15m пока недоступен."])
    lines.append(f"Сопоставимо {len(comparisons)}/{len(trades)} закрытых сделок. "
                 "Вне сравнения сделки без восстановленного входа или подходящего стакана на выход.")
    if not comparisons:
        return "\n".join(lines)
    stake = sum(row[0] for row in comparisons)
    hold = sum(row[1] for row in comparisons)
    early = sum(row[2] for row in comparisons)
    signals = sum(row[3] for row in comparisons)
    exited = sum(row[4] for row in comparisons)
    lines += [f"Удержание: P/L ${hold:+.2f} · ROI {hold/stake:+.1%}",
              f"Фиксация: P/L ${early:+.2f} · ROI {early/stake:+.1%}",
              f"Разница ${early-hold:+.2f} · выходов {exited}/{signals} сигналов.",
              "Отчёт моделирует выходы по записанным замерам. Виртуальный счёт и правила торговли не меняются."]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal", required=True)
    parser.add_argument("--wallet", required=True)
    args = parser.parse_args()
    print(report(args.journal, args.wallet))


if __name__ == "__main__":
    main()
