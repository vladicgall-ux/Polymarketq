"""Read-only paired PAPER replay on closed ETH windows since the +4 wallet started."""
import argparse
import json
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from . import edge, eth_thresholds as replay, oracle_learning as learning, paper_learning
from .eth_wallet import PARALLEL_MIN_EDGE, _utc


def compare(windows, starts, frozen):
    samples = replay._samples(windows)
    results = []
    for sample, rolling in replay._forecasts(samples, since=starts):
        stamp, _, _, logit, features, up_won, _, _ = sample
        locked = learning.predict(logit, features, frozen)
        results.append((stamp, up_won, locked, rolling,
                        replay._simulate(sample, locked, PARALLEL_MIN_EDGE),
                        replay._simulate(sample, rolling, PARALLEL_MIN_EDGE)))
    return results


def _describe(name, results, index):
    forecasts = [row[index] for row in results]
    checks = [row[index + 2] for row in results]
    signals = sum(check[0][0] for check in checks)
    pnls = [check[0][1] for check in checks if check[0][1] is not None]
    misses = Counter(check[0][2] for check in checks if check[0][2])
    net = [check[1] for check in checks if check[1] is not None]
    brier = sum((p - row[1]) ** 2 for p, row in zip(forecasts, results)) / len(results)
    out = [replay._line(PARALLEL_MIN_EDGE, (signals, pnls, misses), name=name),
           f"  Brier {brier:.4f} (меньше лучше)."]
    if net:
        p50 = edge.percentile(net, .5)
        out.append(f"  Преимущество при сигнале: медиана {p50 * 100:+.2f}, максимум {max(net) * 100:+.2f} п.п.")
    else:
        out.append("  Нет цены и глубины для оценки преимущества.")
    return out


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='eth_wallet4'").fetchone():
            return "Для сравнения сначала запусти отдельный тест +4 п.п.: /ethpaper4_start."
        session = db.execute("SELECT starts,weights FROM eth_wallet4 WHERE id=1").fetchone()
        if session is None:
            return "Для сравнения сначала запусти отдельный тест +4 п.п.: /ethpaper4_start."
        starts = session["starts"]
        windows = list(paper_learning.windows_for(db, "ETH", now))
    results = compare(windows, starts, json.loads(session["weights"]))
    lines = [f"ETH · сравнение моделей PAPER +4 п.п. · с запуска {_utc(starts)}",
             f"Общих закрытых окон: {len(results)}. Ставка $9, комиссия, 5 с/+2¢ сверх базового проскальзывания."]
    if results:
        lines.append(f"Фактические снимки: {_utc(results[0][0] / 1000)} — {_utc(results[-1][0] / 1000)}.")
        lines.extend(_describe("Зафиксирована при запуске", results, 2))
        lines.extend(_describe("Переобучается на уже известных исходах", results, 3))
    if len(results) < learning.MIN_TEST:
        lines.append(f"Мало окон для вывода: {len(results)}/{learning.MIN_TEST}.")
    lines.append("Расчёт по журналу, не баланс счёта. Стратегия и настройки не меняются.")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", help="Path to the bot SQLite database (read-only)")
    args = parser.parse_args()
    print(report(args.database, int(time.time())))
