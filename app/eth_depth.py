"""Paired forward PAPER replay: ETH trade-flow model with and without near-ask depth."""
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from . import edge, eth_thresholds as replay, eth_wallet, oracle_learning, paper_learning

FORWARD_START = int(datetime(2026, 12, 7, 19, tzinfo=timezone.utc).timestamp())
NEAR = .02
MAX_HISTORY = 450


def imbalance(row):
    totals = []
    for side in ("up", "down"):
        levels = edge.levels(row, side)
        if not levels:
            return None
        best = min(p for p, _ in levels)
        totals.append(sum(size for price, size in levels if price - best <= NEAR + 1e-12))
    up, down = totals
    return (up - down) / (up + down)


def _result(sample, prob):
    signal, quote, why, _ = replay._quote(sample, prob, eth_wallet.BAND_MIN_EDGE)
    if quote is not None:
        fill, won = quote
        if eth_wallet.BAND[0] <= fill["break_even"] < eth_wallet.BAND[1]:
            return signal, replay.payout(fill, won) - replay.STAKE, None
        why = "цена с комиссией вне 40–<60¢"
    return signal, None, why


def compare(windows, since=FORWARD_START):
    base, augmented = [], []
    for sample in replay._samples(windows, keep_ms=edge.PRIMARY_SCENARIO[0] * 1000 + 7000):
        value = imbalance(sample[6][sample[7]])
        if value is None:
            continue
        base.append(sample)
        augmented.append((*sample[:4], (*sample[4], value), *sample[5:]))
    pairs = []
    for (sample, p), (_, q) in zip(replay._forecasts(base, since=since),
                                  replay._forecasts(augmented, since=since), strict=True):
        _, _, _, _, _, won, window, i = sample
        pairs.append((window[i]["end_ts"], (p - won) ** 2, (q - won) ** 2,
                      _result(sample, p), _result(sample, q)))
    return len(base), pairs


def _stats(values):
    return (sum(signal for signal, _, _ in values), [pnl for _, pnl, _ in values if pnl is not None],
            Counter(why for _, _, why in values if why))


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as conn:
        conn.row_factory = sqlite3.Row
        eligible, pairs = compare(paper_learning.windows_for(conn, "ETH", now, max_windows=MAX_HISTORY))
    start = datetime.fromtimestamp(FORWARD_START, timezone.utc).strftime("%d.%m %H:%M UTC")
    n = len(pairs)
    lines = [
        f"ETH +2 · глубина стакана PAPER · новые окна с {start}",
        f"Пригодно для обучения и проверки: {eligible} · общих проверочных окон: {n}.",
        "Признак: разница объёмов UP/DOWN в пределах 2¢ от лучшей цены каждой стороны.",
        "Одна выборка и одинаковые правила: $9, +2 п.п., 40–<60¢ с комиссией, 5 с/+2¢ сверх базового проскальзывания.",
    ]
    if n:
        lines.append(f"Brier: база {sum(row[1] for row in pairs)/n:.4f} · с глубиной {sum(row[2] for row in pairs)/n:.4f} (меньше лучше).")
        base, depth = (_stats([row[i] for row in pairs]) for i in (3, 4))
        lines.append(replay._line(eth_wallet.BAND_MIN_EDGE, base, name="Текущий сигнал"))
        lines.append(replay._line(eth_wallet.BAND_MIN_EDGE, depth, name="С глубиной"))
        lines.append(f"Разница на общих окнах (с глубиной минус база): "
                     f"{len(depth[1]) - len(base[1]):+d} исполнений · P/L ${sum(depth[1]) - sum(base[1]):+.2f}.")
    if n < oracle_learning.MIN_TEST:
        lines.append(f"Мало новых окон для первого сравнения: {n}/{oracle_learning.MIN_TEST}.")
    lines.append("Обучение только на исходах, известных до сигнала. Это расчёт по журналу без лимитов портфеля; счёт не меняется.")
    return "\n".join(lines)
