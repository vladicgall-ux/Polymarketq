"""Automatic walk-forward learning from the PAPER journal, never used to place orders."""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from . import edge, flow_learning, oracle_learning

log = logging.getLogger("paper_learning")
INTERVAL = 5 * 60
MIN_TRAIN = 50
TRAIN_LIMIT = 120
MIN_CHECK = 30
MAX_WINDOWS = 300
# Penalize departures from the market baseline; choose the simpler weight on ties.
WEIGHTS = (0.0, .25, .50, .75, 1.0)
PENALTY = .002
PROFILES = ("Рынок", "Старая модель", "Рынок + обучение")


def windows_for(db, asset, now, *, max_windows=MAX_WINDOWS):
    yield from edge.Journal(db, asset, now - 7 * 86400, now, max_windows, settled_only=True)


def matched(window):
    """First shared snapshot; the same as-of sample is used by every profile."""
    for i, row in enumerate(window):
        if not edge.usable(row) or edge.fee_schedule(row) is None or row["features"].get("spot_guard") is not False:
            continue
        if not all(edge.quote_is_fresh(row, side) for side in ("up", "down")):
            continue
        up, down = edge.levels(row, "up"), edge.levels(row, "down")
        if up and down:
            hi, lo = min(up)[0], min(down)[0]
            p_market = hi / (hi + lo)
            return i, row, p_market
    return None


def mix(market, model, weight):
    return market + weight * (model - market)


def fit(samples):
    if len(samples) < MIN_TRAIN:
        return None

    def loss(w):
        return sum((mix(market, model, w) - won) ** 2 for market, model, won in samples) / len(samples) + PENALTY * w

    return min(WEIGHTS, key=loss)


def evaluate(windows, now):
    return evaluate_samples(matched_samples(windows), now)


def matched_samples(windows):
    samples = []
    for window in windows:
        found = matched(window)
        if found is not None:
            i, row, market = found
            samples.append((row["observed_ms"], row["known_ts"], row["slug"], market, row["p_up"],
                            row["winner"].lower() == "up", edge.replay_window(window, i), 0))
    return samples


def evaluate_samples(samples, now):
    samples.sort(key=lambda s: (s[0], s[2]))
    # known_ts is stored at whole-second precision. Wait until its entire second
    # has passed before making that outcome available to the learner.
    available = sorted(samples, key=lambda s: (s[1], s[2]))
    seen, index = [], 0
    checks = []
    for stamp, _, slug, market, model, result, window, i in samples:
        while index < len(available) and (available[index][1] + 1) * 1000 <= stamp:
            seen.append(available[index])
            index += 1
        training = [(s[3], s[4], s[5]) for s in seen if s[0] < stamp and s[2] != slug][-TRAIN_LIMIT:]
        weight = fit(training)
        if weight is not None:
            checks.append((window, i, result, (market, model, mix(market, model, weight))))
    latest = [(s[3], s[4], s[5]) for s in available if s[1] + 1 <= now][-TRAIN_LIMIT:]
    result = {"sample": len(samples), "train": len(latest), "weight": fit(latest), "checks": len(checks)}
    if len(checks) < MIN_CHECK:
        return result

    scores = []
    for j in range(len(PROFILES)):
        brier, signals = 0.0, 0
        scenario_pnl = {scenario: [] for scenario in edge.SCENARIOS}
        for window, i, won, probabilities in checks:
            p = probabilities[j]
            brier += (p - won) ** 2
            signal = edge.select_signal(window[i], lambda _raw: p)
            if signal is None:
                continue
            _, side, chance = signal
            signals += 1
            for scenario, output in scenario_pnl.items():
                pnl = edge.replay(window, i, side, chance, *scenario)
                if pnl is not None:
                    row = window[i]
                    output.append((row["known_ts"], row["slug"], pnl))
        scores.append((brier / len(checks), signals, scenario_pnl))
    result["scores"] = scores
    return result


def summarize(path, now, assets, *, return_weights=False):
    weights = None
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    out = ["Самообучение · PAPER", "Один общий снимок на рынок; проверка только на следующих окнах."]
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        for asset in assets:
            selectors = [oracle_learning.snapshot]
            if asset == "ETH":
                selectors.extend((flow_learning.snapshot, flow_learning.btc_snapshot))
            selected = {fn: [] for fn in selectors}
            matched_rows = []
            for window in windows_for(db, asset, now):
                matched_rows.extend(matched_samples((window,)))
                for fn in selectors:
                    prepared = oracle_learning.Prepared.select(window, fn)
                    if prepared is not None:
                        selected[fn].append(prepared)
            result = evaluate_samples(matched_rows, now)
            windows = selected[oracle_learning.snapshot]
            weight = result["weight"]
            out.append(f"\n{asset} · годных рынков {result['sample']} · обучение {result['train']} · "
                       f"проверка {result['checks']}")
            if weight is not None:
                out.append(f"Текущая смесь: рынок {1-weight:.0%}, старая модель {weight:.0%}.")
            if "scores" not in result:
                out.append(f"Нужно хотя бы {MIN_TRAIN} окон для обучения и {MIN_CHECK} для проверки.")
            else:
                for profile, (brier, signals, scenarios) in zip(PROFILES, result["scores"]):
                    out.append(f"{profile}: ошибка {brier:.3f} · сигналов {signals}.")
                    for (delay, slip), values in scenarios.items():
                        label = f"{delay} с/+{slip*100:.0f}¢"
                        if not values:
                            out.append(f"{label}: 0 входов")
                            continue
                        total = peak = drawdown = 0.0
                        losses = 0
                        for _, _, pnl in sorted(values):
                            losses += pnl < 0
                            total += pnl
                            peak = max(peak, total)
                            drawdown = max(drawdown, peak - total)
                        out.append(f"{label}: {len(values)} входов · убытков {losses} · "
                                   f"ROI {total/(edge.STAKE*len(values)):+.1%} · просадка ${drawdown:.2f}")
            forward_since = oracle_learning.ETH_FORWARD_START if asset == "ETH" else None
            out.extend(oracle_learning.report(windows, forward_since=forward_since))
            if asset == "ETH":
                out.extend(flow_learning.report(selected[flow_learning.snapshot]))
                out.extend(flow_learning.btc_report(selected[flow_learning.btc_snapshot]))
            if return_weights and asset == "ETH":
                weights = oracle_learning.weights_as_of(windows, now)
    out.append("\nСтавка $10 на сигнал. Не симуляция портфеля; сделки и пауза не меняются.")
    output = "\n".join(out)
    return (output, weights) if return_weights else output


class PaperLearner:
    def __init__(self, path, settings):
        self.path, self.settings = path, settings
        self.latest = None
        self.failed = False

    def refresh(self):
        now = int(time.time())
        assets = self.settings.get("assets").split(",")
        output, weights = summarize(self.path, now, assets, return_weights=True)
        return now, output, weights

    async def run(self):
        while True:
            try:
                self.latest = await asyncio.to_thread(self.refresh)
                self.failed = False
            except (sqlite3.Error, ValueError, KeyError, TypeError):
                self.failed = True
                log.exception("Не удалось обновить отчёт самообучения PAPER")
            await asyncio.sleep(INTERVAL)

    def eth_weights(self):
        if not self.latest or time.time() - self.latest[0] > INTERVAL * 2:
            return None
        return self.latest[2]

    def report(self):
        if self.latest is None:
            return ("Самообучение: обновление не удалось; повторю в фоне." if self.failed
                    else "Самообучение: первый расчёт идёт в фоне.")
        now, output, *_ = self.latest
        stamp = time.strftime("%d.%m %H:%M UTC", time.gmtime(now))
        status = " · последнее обновление не удалось" if self.failed else ""
        return f"Пересчёт: {stamp}{status}\n{output}"
