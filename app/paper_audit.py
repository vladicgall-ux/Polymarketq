"""Offline diagnostic for the strict PAPER replay. Never writes to SQLite."""
import argparse
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path

from .edge import LOOKBACK_DAYS, PRIMARY_SCENARIO, STAKE, evaluate, load_windows, market_records

SLOW = (10, .02)


def describe(records):
    if not records:
        return "0 входов · ROI не определён"
    total = peak = drawdown = 0.0
    for _, _, pnl in sorted(records):
        total += pnl
        peak = max(peak, total)
        drawdown = max(drawdown, peak - total)
    return (f"{len(records)} входов · P/L ${total:+.2f} · "
            f"ROI {total / (STAKE * len(records)):+.1%} · просадка ${drawdown:.2f}")


def report(db_path, now, assets):
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    out = [f"Диагностика строгой стратегии · PAPER · {LOOKBACK_DAYS} дней",
           "Ставка $10. Комиссия рынка и +2¢ сверх базового проскальзывания."]
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        for asset in assets:
            misses = defaultdict(Counter)

            def count(scenario, reason):
                misses[scenario][reason] += 1

            result = evaluate(load_windows(db, now, asset), on_strict_miss=count)
            out.append(f"\n{asset}")
            if not result or "strict_scores" not in result:
                out.append("Не хватает истории для проверки.")
                continue
            out.append(f"Проверено рынков: {result['validation']} · строгих сигналов: {result['strict_signals']}")
            groups = []
            for scenario in (PRIMARY_SCENARIO, SLOW):
                records = market_records(result["strict_scores"][scenario])
                groups.append({r[1]: r for r in records})
                out.append(f"{scenario[0]} с: {describe(records)}")
                counts = misses[scenario]
                if counts:
                    out.append("  Пропуски: " + "; ".join(f"{label}: {n}" for label, n in counts.most_common()))
            shared = sorted(groups[0].keys() & groups[1].keys())
            out.append(f"Оба сценария исполнились: {len(shared)} общих рынков "
                       f"(только 5 с: {len(groups[0]) - len(shared)}; только 10 с: {len(groups[1]) - len(shared)})")
            if shared:
                for scenario, group in zip((PRIMARY_SCENARIO, SLOW), groups):
                    out.append(f"  {scenario[0]} с на общих рынках: {describe([group[slug] for slug in shared])}")
    out.append("\nПо сохранённым снимкам, не по реальному исполнению. "
               "Сравнение общих рынков не учитывает пропуски вне этой группы.")
    return "\n".join(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Аудит PAPER по копии SQLite (только чтение).")
    parser.add_argument("--db", required=True, help="Путь к копии базы SQLite")
    parser.add_argument("--asset", action="append", choices=("BTC", "ETH"),
                        help="Актив; можно указать несколько раз (по умолчанию ETH)")
    parser.add_argument("--now", type=int, help="Момент отчёта, Unix UTC; по умолчанию сейчас")
    args = parser.parse_args(argv)
    try:
        print(report(args.db, int(time.time()) if args.now is None else args.now,
                     tuple(dict.fromkeys(args.asset or ("ETH",)))))
    except sqlite3.Error as exc:
        parser.exit(1, f"Не удалось прочитать журнал PAPER: {exc}\n")


if __name__ == "__main__":
    main()
