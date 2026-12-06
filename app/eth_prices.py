"""Read-only price attribution for the ETH historical threshold comparison."""
import argparse
import sqlite3
import time
from bisect import bisect_right
from contextlib import closing
from pathlib import Path

from . import eth_thresholds as replay, paper_learning

BOUNDS = (.20, .40, .60, .80)
LABELS = ("<20¢", "20–<40¢", "40–<60¢", "60–<80¢", "≥80¢")


def compare(windows):
    samples = replay._samples(windows)
    fills = {threshold: [] for threshold in replay.THRESHOLDS}
    checked = 0
    for sample, prob in replay._forecasts(samples):
        checked += 1
        for threshold, rows in fills.items():
            _, quoted, _, _ = replay._quote(sample, prob, threshold)
            if quoted is not None:
                fill, won = quoted
                rows.append((checked, fill["break_even"], replay.payout(fill, won) - replay.STAKE))
    return checked, fills


def _group(rows):
    groups = [[] for _ in LABELS]
    for row in rows:
        groups[bisect_right(BOUNDS, row[1])].append(row)
    return groups


def _roi(pnl, n):
    return f"{pnl / (n * replay.STAKE):+.1%}" if n else "нет входов"


def _describe(rows, checked):
    if not rows:
        return ["Нет исполнений."]
    lines = []
    top = max(rows, key=lambda row: row[2])
    if top[2] > 0:
        lines.append(f"Лучшая сделка: ${top[2]:+.2f}, цена {top[1] * 100:.2f}¢ с учётом комиссии.")
    for label, group in zip(LABELS, _group(rows)):
        if not group:
            continue
        pnls = [row[2] for row in group]
        total = sum(pnls)
        line = f"{label}: {len(group)} вх. · P/L ${total:+.2f} · ROI {_roi(total, len(group))}"
        if max(pnls) > 0:
            rest = total - max(pnls)
            line += f" · без лучшей ${rest:+.2f} ({_roi(rest, len(group) - 1)})" if len(group) > 1 else " · без лучшей нет входов"
        halves = [[row[2] for row in group if (row[0] <= checked // 2) == early]
                  for early in (True, False)]
        line += f"\n  Ранние / поздние окна: {' / '.join(_roi(sum(p), len(p)) for p in halves)}."
        lines.append(line)
    return lines


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        checked, fills = compare(paper_learning.windows_for(db, "ETH", now))
    lines = [f"ETH · разбивка по цене входа PAPER · общих окон: {checked}",
             "Цена за контракт при исполнении, с комиссией, задержкой 5 с и +2¢ сверх базового проскальзывания. Ставка $9."]
    for threshold, rows in fills.items():
        lines.append(f"\nПорог +{threshold * 100:.0f} п.п.")
        lines.extend(_describe(rows, checked))
    lines.append("Разбивка на истории, не новый фильтр. Счета и настройки не меняются.")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", help="Path to the bot SQLite database (read-only)")
    args = parser.parse_args()
    print(report(args.database, int(time.time())))
