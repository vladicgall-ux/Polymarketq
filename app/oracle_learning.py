"""Experimental, market-anchored Chainlink correction. No orders or runtime side effects."""
from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import islice
from operator import mul

from . import edge

MIN_TRAIN = 50
MIN_TEST = 30
TRAIN_LIMIT = 120
MIN_PAST_SECONDS = 5
MAX_PAST_SECONDS = 30
RIDGE = .08
MAX_LOG_ODDS_CORRECTION = .90
# Pre-registered start for the ETH forward cohort; do not move after seeing results.
ETH_FORWARD_START = int(datetime(2026, 12, 5, 10, tzinfo=timezone.utc).timestamp())


def clip(value, bound):
    return min(bound, max(-bound, value))


def spot_prices(row):
    x = row["features"]
    op, spot = x.get("open_price"), x.get("spot")
    if x.get("source") != "Chainlink" or not all(
        isinstance(p, (float, int)) and math.isfinite(p) and p > 0 for p in (op, spot)
    ):
        return None
    return op, spot


def snapshot(window):
    """First executable-data snapshot with enough strictly earlier oracle context."""
    previous = []
    for i, row in enumerate(window):
        prices = spot_prices(row)
        if prices is None:
            continue
        op, spot = prices
        ms = row["observed_ms"]
        previous = [v for v in previous if 0 < ms - v[0] <= MAX_PAST_SECONDS * 1000]
        prior = next((v for v in reversed(previous)
                      if ms - v[0] >= MIN_PAST_SECONDS * 1000 and v[1] == op), None)
        previous.append((ms, op, spot))
        fs = row["features"]
        if prior is None or not edge.usable(row) or fs.get("spot_guard") is not False or edge.fee_schedule(row) is None:
            continue
        if not all(edge.quote_is_fresh(row, side) for side in ("up", "down")):
            continue
        up, down = edge.levels(row, "up"), edge.levels(row, "down")
        if not up or not down:
            continue
        ask_up, ask_down = min(up)[0], min(down)[0]
        market = ask_up / (ask_up + ask_down)
        move = 1e4 * (math.log(spot) - math.log(op))
        speed = 1e4 * (math.log(spot) - math.log(prior[2])) / ((ms - prior[0]) / 1000)
        left = (row["end_ts"] * 1000 - ms) / 1000
        if not 0 < left <= 300:
            continue
        # The time interaction allows the same price move to mean more near expiry.
        dist = clip(move / 20, 2)
        return i, row, market, (1.0, dist, clip(speed / 2, 2), dist * (1 - 2 * left / 300))
    return None


def market_logit(prob):
    prob = min(.995, max(.005, prob))
    return math.log(prob / (1 - prob))


def predict(offset, x, weights, *, limited=True):
    correction = sum(map(mul, x, weights))
    if limited:
        correction = clip(correction, MAX_LOG_ODDS_CORRECTION)
    return 1 / (1 + math.exp(-(offset + correction)))


def fit(training):
    # Logistic residual on top of fixed market log-odds. Shrink toward no correction.
    if len(training) < MIN_TRAIN:
        return None
    width = len(training[0][1])
    weights = [0.0] * width
    count = len(training)
    columns = range(width)
    for _ in range(24):
        grad = [RIDGE * w for w in weights]
        for offset, x, won in training:
            # Same summation and update order as predict(..., limited=False).
            logit = offset + sum(map(mul, x, weights))
            err = (1 / (1 + math.exp(-logit)) - won) / count
            for j in columns:
                grad[j] += err * x[j]
        for j in range(width):
            weights[j] = clip(weights[j] - .40 * grad[j], 1)
    return tuple(weights)


@dataclass(frozen=True)
class Prepared:
    """Features computed once from the entire original market, before trimming."""
    rows: list
    market: float
    features: tuple

    @classmethod
    def select(cls, window, fn):
        found = fn(window)
        if found is None:
            return None
        index, _, market, features = found
        return cls(edge.replay_window(window, index), market, features)


def weights_as_of(windows, now):
    samples = []
    for window in windows:
        sample = window if isinstance(window, Prepared) else Prepared.select(window, snapshot)
        if sample is None:
            continue
        row, market, features = sample.rows[0], sample.market, sample.features
        if row["known_ts"] + 1 <= now and row["observed_ms"] < now * 1000:
            samples.append((row["known_ts"], row["slug"], market_logit(market), features,
                            row["winner"].lower() == "up"))
    return fit([item[2:] for item in sorted(samples)[-TRAIN_LIMIT:]])


def evaluate(windows, *, forward_since=None, snapshot_fn=snapshot, candidate_gate=None,
             baseline_features=None):
    samples = []
    for window in windows:
        sample = window if isinstance(window, Prepared) else Prepared.select(window, snapshot_fn)
        if sample is None:
            continue
        window, i = sample.rows, 0
        row, market, x = window[0], sample.market, sample.features
        samples.append((row["observed_ms"], row["known_ts"], row["slug"],
                        market, x, row["winner"].lower() == "up", window, i))
    samples.sort(key=lambda v: (v[0], v[2]))
    resolved = sorted(samples, key=lambda v: (v[1], v[2]))
    scores = [{"brier": 0.0, "signals": 0, "scenarios": {k: [] for k in edge.SCENARIOS}} for _ in range(2)]
    if forward_since is not None:
        for metrics in scores:
            metrics["forward_losses"] = []
            metrics["forward_pnl"] = []
            metrics["forward_signals"] = 0
            metrics["forward_misses"] = Counter()
    checked = index = 0
    cohort = ()
    weights = baseline_weights = None
    for stamp, _, slug, market, x, won, window, i in samples:
        while index < len(resolved) and (resolved[index][1] + 1) * 1000 <= stamp:
            index += 1
        # Production labels always follow their market, but enforce sample-time exclusion too.
        earlier = tuple(reversed(tuple(islice(
            (resolved[j] for j in range(index - 1, -1, -1)
             if resolved[j][0] < stamp and resolved[j][2] != slug), TRAIN_LIMIT
        ))))
        if earlier != cohort:
            cohort = earlier
            training = [(market_logit(v[3]), v[4], v[5]) for v in cohort]
            weights = fit(training)
            if baseline_features is not None:
                baseline_weights = fit([(logit, x[:baseline_features], y) for logit, x, y in training])
        if weights is None:
            continue
        checked += 1
        forward = forward_since is not None and window[i]["end_ts"] - edge.WINDOW_SECONDS >= forward_since
        logit = market_logit(market)
        baseline = (predict(logit, x[:baseline_features], baseline_weights)
                    if baseline_weights is not None else market)
        for variant, (prob, metrics) in enumerate(zip((baseline, predict(logit, x, weights)), scores)):
            loss = (prob - won) ** 2
            metrics["brier"] += loss
            if forward:
                metrics["forward_losses"].append(loss)
            if variant and candidate_gate is not None and not candidate_gate(window[i], market):
                continue
            signal = edge.select_signal(window[i], lambda _: prob)
            if signal is None:
                continue
            _, side, chance = signal
            metrics["signals"] += 1
            if forward:
                metrics["forward_signals"] += 1
                pnl, reason = edge.replay_outcome(window, i, side, chance, *edge.PRIMARY_SCENARIO)
                if pnl is not None:
                    metrics["forward_pnl"].append(pnl)
                else:
                    metrics["forward_misses"][reason] += 1
            for scenario, outcomes in metrics["scenarios"].items():
                pnl = edge.replay(window, i, side, chance, *scenario)
                if pnl is not None:
                    outcomes.append((window[i]["known_ts"], slug, pnl))
    return len(samples), checked, scores


def forward_report(results, since):
    market, corrected = results
    losses_market = market["forward_losses"]
    losses_corrected = corrected["forward_losses"]
    count = len(losses_market)
    stamp = datetime.fromtimestamp(since, tz=timezone.utc).strftime("%d.%m %H:%M UTC")
    lines = [f"ETH · новые окна с {stamp} · парных прогнозов: {count}"]
    if count < MIN_TEST:
        lines.append(f"Мало новых окон ({count}/{MIN_TEST}), вывода нет.")
    else:
        baseline = sum(losses_market) / count
        candidate = sum(losses_corrected) / count
        lines.append(f"Brier: стакан {baseline:.4f} · стакан + Chainlink {candidate:.4f} "
                     f"· разница {candidate - baseline:+.4f} (меньше лучше).")
    lines.append("Исполнение: 5 с/+2¢ сверх базового проскальзывания, с комиссией.")
    for name, result in zip(("Стакан", "Стакан + Chainlink"), results):
        pnls = result["forward_pnl"]
        text = f"{name}: {len(pnls)}/{result['forward_signals']} входов"
        if pnls:
            text += f" · P/L ${sum(pnls):+.2f} · ROI {sum(pnls)/(edge.STAKE*len(pnls)):+.1%}"
        lines.append(text)
        if result["forward_misses"]:
            reasons = "; ".join(f"{reason}: {n}" for reason, n in sorted(
                result["forward_misses"].items(), key=lambda item: (-item[1], item[0])
            ))
            lines.append(f"  Причины пропуска по журналу: {reasons}.")
    return lines


def report(windows, *, forward_since=None):
    total, checked, results = evaluate(windows, forward_since=forward_since)
    lines = [f"Chainlink · годных окон {total} · проверка {checked}."]
    if checked < MIN_TEST:
        lines.append(f"Мало данных: нужно {MIN_TRAIN} ранних окон и ≥{MIN_TEST} проверочных.")
        return lines if forward_since is None else lines + forward_report(results, forward_since)
    for name, result in zip(("Стакан на тех же окнах", "Стакан + Chainlink"), results):
        lines.append(f"{name}: ошибка {result['brier']/checked:.3f} · сигналов {result['signals']}.")
        for (delay, adverse), rows in result["scenarios"].items():
            total = drawdown = peak = 0.0
            pnl_values = [pnl for _, _, pnl in sorted(rows)]
            for pnl in pnl_values:
                total += pnl
                peak = max(peak, total)
                drawdown = max(drawdown, peak - total)
            label = f"{delay} с/+{adverse*100:.0f}¢: {len(rows)} входов"
            if rows:
                losses = sum(pnl < 0 for pnl in pnl_values)
                label += f" · убытков {losses} · P/L ${total:+.2f} · ROI {total/(edge.STAKE*len(rows)):+.1%} · просадка ${drawdown:.2f}"
            lines.append(label)
    return lines if forward_since is None else lines + forward_report(results, forward_since)
