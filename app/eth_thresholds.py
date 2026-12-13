"""Read-only comparison of fixed PAPER thresholds on identical ETH windows."""
import argparse
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from . import edge, flow_learning, oracle_learning, paper_learning

THRESHOLDS = (0.02, 0.04, edge.MIN_EDGE)
STAKE = 9.0  # Initial 3% of $300, fixed here to compare thresholds fairly.


def _samples(windows, *, snapshot_fn=flow_learning.btc_snapshot, keep_ms=17_000):
    samples = {}
    for window in windows:
        found = snapshot_fn(window)
        if found is None:
            continue
        i, row, market, features = found
        if keep_ms is not None:
            until = row["observed_ms"] + keep_ms
            window = [r for r in window[i:] if r["observed_ms"] <= until]
            i = 0
        sample = (row["observed_ms"], row["known_ts"], row["slug"],
                  oracle_learning.market_logit(market), features[:4], row["winner"].lower() == "up", window, i)
        previous = samples.get(row["slug"])
        if previous is None or sample[0] < previous[0]:
            samples[row["slug"]] = sample

    return sorted(samples.values(), key=lambda s: (s[0], s[2]))


def _forecasts(ordered, *, since=0):
    """Fit only against labels already available at the time of each prediction."""
    resolved = sorted(ordered, key=lambda s: (s[1], s[2]))
    weights = None
    prior = None
    for sample in ordered:
        stamp, _, slug, market, features, _, window, i = sample
        if window[i]["end_ts"] - edge.WINDOW_SECONDS < since:
            continue
        # Labels available strictly before the prediction, including whole-second guard.
        history = tuple(row[2:6] for row in resolved
                        if (row[1] + 1) * 1000 <= stamp and row[0] < stamp and row[2] != slug)
        history = history[-oracle_learning.TRAIN_LIMIT:]
        if history != prior:
            weights = oracle_learning.fit([row[1:] for row in history])
            prior = history
        if weights is None:
            continue
        yield sample, oracle_learning.predict(market, features, weights)


def _quote(sample, prob, threshold):
    """The same accepted entry quote for all read-only ETH reports."""
    _, _, _, _, _, up_won, window, i = sample
    candidate, _, net = edge.signal_diagnostics(window[i], lambda _: prob, stake=STAKE, min_edge=threshold)
    if not candidate:
        return False, None, None, net
    _, side, chance = candidate
    fill, reason = edge.replay_fill(window, i, side, chance, *edge.PRIMARY_SCENARIO,
                                  stake=STAKE, min_edge=threshold)
    return True, (fill, up_won == (side == "up")) if fill is not None else None, reason, net


def _simulate(sample, prob, threshold):
    signal, quoted, reason, net = _quote(sample, prob, threshold)
    pnl = None if quoted is None else payout(*quoted) - STAKE
    return (signal, pnl, reason), net


def payout(fill, won):
    return fill["shares"] if won else 0.0


def compare(windows):
    samples = _samples(windows)
    results = [{threshold: _simulate(sample, prob, threshold)[0] for threshold in THRESHOLDS}
               for sample, prob in _forecasts(samples)]
    return len(samples), results


def _metrics(results, threshold):
    values = [row[threshold] for row in results]
    signals = sum(signal for signal, _, _ in values)
    pnls = [pnl for _, pnl, _ in values if pnl is not None]
    misses = Counter(reason for _, _, reason in values if reason)
    return signals, pnls, misses


def _line(threshold, values, *, name=None):
    signals, pnls, misses = values
    name = name or f"+{threshold * 100:.0f} п.п."
    label = f"{name}: {len(pnls)}/{signals} исполнений"
    if pnls:
        total = peak = drawdown = 0.0
        for pnl in pnls:
            total += pnl
            peak = max(peak, total)
            drawdown = max(drawdown, peak - total)
        label += f" · P/L ${total:+.2f} · ROI {total / (STAKE * len(pnls)):+.1%} · просадка ${drawdown:.2f}"
        best = max(pnls)
        if len(pnls) > 1 and best > 0:
            rest = total - best
            label += f" · без лучшей ${rest:+.2f} ({rest / (STAKE * (len(pnls) - 1)):+.1%})"
        elif best > 0:
            label += " · без лучшей нет исполнений"
    if misses:
        reason, count = misses.most_common(1)[0]
        label += f"\n  Частый пропуск: {reason} ({count})"
    return label


def report(path, now):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        n, results = compare(paper_learning.windows_for(db, "ETH", now))
    split = len(results) // 2
    lines = [
        f"ETH без импульса BTC · пороги PAPER · пригодно {n} · проверено {len(results)} общих окон",
        "Один вход на рынок. Ставка $9, комиссия, 5 с/+2¢ сверх базового проскальзывания.",
        "Модель обучается на известных к каждому окну исходах; расчёт не воспроизводит текущий баланс.",
    ]
    if len(results) < oracle_learning.MIN_TEST:
        lines.append(f"Мало проверочных окон: {len(results)}/{oracle_learning.MIN_TEST}.")
    for threshold in THRESHOLDS:
        lines.append(_line(threshold, _metrics(results, threshold)))
        if split:
            parts = [_metrics(part, threshold)[1] for part in (results[:split], results[split:])]
            text = " / ".join(
                f"{len(pnls)} вх., {sum(pnls) / (len(pnls) * STAKE):+.1%}" if pnls else "нет входов"
                for pnls in parts)
            lines.append(f"  Ранняя / поздняя половина: {text}")
    lines.append("Исторический тест, не доказательство прибыли и не симуляция портфеля. Настройки не меняются.")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", help="Path to the bot SQLite database (read-only)")
    args = parser.parse_args()
    print(report(args.database, int(time.time())))
