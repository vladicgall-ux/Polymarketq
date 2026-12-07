"""Read-only comparison of ETH PAPER fill frequency, changing one rule at a time."""
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from . import edge, eth_thresholds as replay, eth_wallet, paper_learning

SCENARIOS = (
    ("База: 5 с, 40–<60¢", edge.PRIMARY_SCENARIO[0], eth_wallet.BAND),
    ("Быстрее: 1 с, 40–<60¢", 1, eth_wallet.BAND),
    ("Шире: 5 с, 35–<65¢", edge.PRIMARY_SCENARIO[0], (.35, .65)),
)
TARGET = 30


def compare(windows):
    signals = 0
    results = [(name, [], Counter()) for name, _, _ in SCENARIOS]
    starts = []
    for sample, prob in replay._forecasts(replay._samples(windows)):
        _, _, _, _, _, up_won, window, i = sample
        starts.append(window[i]["end_ts"] - edge.WINDOW_SECONDS)
        candidate, _, _ = edge.signal_diagnostics(
            window[i], lambda _: prob, stake=replay.STAKE, min_edge=eth_wallet.BAND_MIN_EDGE)
        if candidate is None:
            continue
        signals += 1
        _, side, chance = candidate
        for (_, delay, band), (_, pnls, misses) in zip(SCENARIOS, results):
            fill, reason = edge.replay_fill(window, i, side, chance, delay, edge.PRIMARY_SCENARIO[1],
                                             stake=replay.STAKE, min_edge=eth_wallet.BAND_MIN_EDGE)
            if fill is None:
                misses[reason] += 1
            elif not band[0] <= fill["break_even"] < band[1]:
                misses["цена с комиссией вне диапазона"] += 1
            else:
                pnls.append(replay.payout(fill, up_won == (side == "up")) - replay.STAKE)
    seconds = (max(starts) - min(starts) + edge.WINDOW_SECONDS) if starts else 0
    return len(starts), seconds, signals, results


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        n, seconds, signals, results = compare(paper_learning.windows_for(db, "ETH", now))
    lines = ["ETH +2 · частота входов PAPER",
             f"Общих закрытых окон: {n} · сигналов: {signals} · охваченный период: {seconds / 3600:.1f} ч.",
             "Одна модель и одни сигналы для всех вариантов. Ставка $9, комиссия, +2¢ сверх базового проскальзывания."]
    for name, pnls, misses in results:
        lines.append(replay._line(eth_wallet.BAND_MIN_EDGE, (signals, pnls, misses), name=name))
        if seconds:
            label = "Темп по периоду" if seconds >= 86400 else "Пересчёт короткого периода"
            lines.append(f"  {label}: {len(pnls) * 86400 / seconds:.1f}/сутки (цель {TARGET}).")
    if seconds < 24 * 3600:
        lines.append("Для оценки цели 30 входов/сутки нужно не менее суток проверочных окон.")
    lines.append("Берётся первый доступный снимок после задержки. Если снимки редкие, 1 с и 5 с могут дать одну цену.")
    lines.append("Исторический расчёт без лимитов портфеля; счёт, пауза и настройки не меняются.")
    return "\n".join(lines)
