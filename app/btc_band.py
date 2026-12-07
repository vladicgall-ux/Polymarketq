"""Read-only BTC replay: the ETH +2 execution rules, with BTC-only Chainlink training."""
import argparse
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from . import edge, eth_thresholds as replay, eth_wallet, oracle_learning, paper_learning

MAX_HISTORY = 450
DAY = 86400
SLOTS_PER_DAY = DAY // edge.WINDOW_SECONDS


def compare(windows):
    # Keep only the first signal snapshot and its possible delayed execution snapshots.
    samples = replay._samples(windows, snapshot_fn=oracle_learning.snapshot,
                              keep_ms=edge.PRIMARY_SCENARIO[0] * 1000 + 7000)
    rows = []
    for sample, prob in replay._forecasts(samples):
        _, _, _, market, _, won, window, i = sample
        implied = oracle_learning.predict(market, (), ())
        signal, quoted, reason, _ = replay._quote(sample, prob, eth_wallet.BAND_MIN_EDGE)
        pnl = None
        if quoted is not None:
            fill, win = quoted
            if eth_wallet.BAND[0] <= fill["break_even"] < eth_wallet.BAND[1]:
                pnl = replay.payout(fill, win) - replay.STAKE
            else:
                reason = "цена с комиссией вне 40–<60¢"
        rows.append((window[i]["end_ts"], (implied - won) ** 2, (prob - won) ** 2, signal, pnl, reason))
    return len(samples), rows


def _stats(rows):
    return (sum(row[3] for row in rows), [row[4] for row in rows if row[4] is not None],
            Counter(row[5] for row in rows if row[5]))


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as conn:
        conn.row_factory = sqlite3.Row
        eligible, rows = compare(paper_learning.windows_for(conn, "BTC", now, max_windows=MAX_HISTORY))

    lines = [
        f"BTC +2 · историческая проверка PAPER · пригодных рынков: {eligible} · проверено: {len(rows)}.",
        "Отдельная модель BTC: стакан + Chainlink. Поток сделок Binance из модели ETH здесь не используется.",
        "Один вход на рынок, ставка $9, преимущество ≥2 п.п., цена 40–<60¢ с комиссией, задержка 5 с и +2¢ сверх базового проскальзывания."
    ]
    if rows:
        n = len(rows)
        lines.append(f"Brier: стакан {sum(r[1] for r in rows)/n:.4f} · модель {sum(r[2] for r in rows)/n:.4f} (меньше лучше).")
        lines.append(replay._line(eth_wallet.BAND_MIN_EDGE, _stats(rows), name="BTC +2"))
        latest = max(r[0] for r in rows)
        day = [r for r in rows if latest - DAY < r[0] <= latest]
        slots = len({r[0] for r in day if (latest - r[0]) % edge.WINDOW_SECONDS == 0})
        day_fills = len(_stats(day)[1])
        lines.append(f"Последние 24 ч до крайнего проверенного окна: покрыто {slots}/{SLOTS_PER_DAY} окон · исполнений {day_fills} из цели 30.")
        if slots < SLOTS_PER_DAY:
            lines.append("Покрытие неполное; результат не пересчитывается на полные сутки.")
    if len(rows) < oracle_learning.MIN_TEST:
        lines.append(f"Мало данных: нужно минимум {oracle_learning.MIN_TRAIN} ранее известных исходов и {oracle_learning.MIN_TEST} проверочных окон.")
    lines.append("Без лимитов портфеля; модель использует только уже известные на момент сигнала исходы. BTC-счёт не запускается.")
    return "\n".join(lines)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("database", help="SQLite journal path (read-only)")
    print(report(cli.parse_args().database, int(time.time())))
