"""Chronological PAPER replay. Never sends orders or modifies the local database."""
import json
import math
import random
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from .config import WINDOW_SECONDS
from .execution import PAPER_BAND, simulate_buy

STAKE = 10.0
MIN_TRAIN = 30
MIN_TEST = 30
LOOKBACK_DAYS = 14
MAX_WINDOWS = LOOKBACK_DAYS * 86400 // WINDOW_SECONDS
MIN_VERDICT_MARKETS = 1000
BOOTSTRAP_ROUNDS = 2000
BOOTSTRAP_SEED = 42
MIN_EDGE = 0.06
BASE_SLIP = 0.01
STRICT_MIN_PROBABILITY = 0.65
STRICT_MIN_EDGE = 0.08
STRICT_ELAPSED = (90, 210)
# delays are minimum delays; the log observes approximately once every five seconds.
SCENARIOS = ((0, 0), (5, 0.01), (10, 0.02))
PRIMARY_SCENARIO = (5, 0.02)
EDGE_SCENARIOS = (PRIMARY_SCENARIO, *SCENARIOS[1:], SCENARIOS[0])



def percentile(items, fraction):
    if not items:
        return None
    return sorted(items)[max(0, math.ceil(len(items) * fraction) - 1)]


def levels(row, side):
    return [(p, n) for p, n in row["features"].get(f"{side}_asks", [])
            if math.isfinite(p) and math.isfinite(n) and 0 < p < 1 and n > 0]


def usable(row):
    return 60 <= row["features"]["elapsed"] <= 240 and 0 <= row["p_up"] <= 1


def fit(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[min(int(row["p_up"] * 5), 4)].append(row["winner"] == "Up")

    totals = [(sum(groups[i]), len(groups[i])) for i in range(5)]

    def adjusted(prob):
        wins, count = totals[min(int(prob * 5), 4)]
        return (wins + 20 * prob) / (count + 20)

    return adjusted


def fee_schedule(row):
    s = row["features"].get("fee_schedule")
    if s and len(s) == 2 and 0 <= s[0] <= 1 and 0 < s[1] and all(map(math.isfinite, s)):
        return s
    return None


def fill(row, side, slip, *, stake=STAKE, band=None):
    fee = fee_schedule(row)
    if fee is None or row["features"].get("spot_guard") is not False:
        return None
    return simulate_buy(levels(row, side), stake, 0, slip, fee, band=band)


def quote_is_fresh(row, side, *, not_before=None):
    seen = (row["features"].get("book_seen_ms") or {}).get(side)
    if not isinstance(seen, (float, int)) or not 0 <= row["observed_ms"] - seen <= 2000:
        return False
    return not_before is None or seen >= not_before


def in_entry_window(row, strict):
    if not usable(row):
        return False
    return not strict or STRICT_ELAPSED[0] <= row["features"]["elapsed"] <= STRICT_ELAPSED[1]


def select_signal(row, adjusted, *, strict=False, stake=STAKE):
    return signal_diagnostics(row, adjusted, strict=strict, stake=stake)[0]


def signal_diagnostics(row, adjusted, *, strict=False, stake=STAKE, min_edge=None, band=None):
    """Same signal selection, plus the furthest filter reached and best net edge."""
    if not in_entry_window(row, strict):
        return None, "снимок вне периода входа", None
    p = adjusted(row["p_up"])
    best = None
    best_net = None
    stage = 0
    reasons = ("вероятность ниже порога", "нет свежего стакана", "недостаточная глубина для ставки",
               "расчётная цена вне 10–90¢", "недостаточное преимущество после расходов")
    if band:
        reasons = (*reasons[:2], "мало глубины в пределах 20–70¢ с расходами", *reasons[3:])
    threshold = (STRICT_MIN_EDGE if strict else MIN_EDGE) if min_edge is None else min_edge
    for side, probability in (("up", p), ("down", 1 - p)):
        raw = row["p_up"] if side == "up" else 1 - row["p_up"]
        if strict and min(raw, probability) < STRICT_MIN_PROBABILITY:
            continue
        stage = max(stage, 1)
        if not quote_is_fresh(row, side) or (band and not quote_is_fresh(row, "down" if side == "up" else "up")):
            continue
        stage = max(stage, 2)
        sim = fill(row, side, BASE_SLIP, stake=stake, band=band)
        if sim is None:
            continue
        stage = max(stage, 3)
        if not 0.10 <= sim["entry"] <= 0.90:
            continue
        stage = 4
        net = probability - sim["break_even"]
        if best_net is None or net > best_net:
            best_net = net
        if net >= threshold and (best is None or net > best[0]):
            best = (net, side, probability)
    return best, None if best is not None else reasons[stage], best_net


def replay(window, signal_index, side, probability, delay, adverse, *, strict=False):
    pnl, _ = replay_outcome(window, signal_index, side, probability, delay, adverse, strict=strict)
    return pnl


def replay_outcome(window, signal_index, side, probability, delay, adverse, *, strict=False):
    sim, reason = replay_fill(window, signal_index, side, probability, delay, adverse, strict=strict)
    if sim is None:
        return None, reason
    won = window[signal_index]["winner"].lower() == side
    return (sim["shares"] if won else 0) - STAKE, None


def replay_fill(window, signal_index, side, probability, delay, adverse, *, strict=False, stake=STAKE, min_edge=None, band=None):
    """Price/depth test independent of the market's eventual outcome."""
    signal = window[signal_index]
    ts = signal["observed_ms"]
    target = ts + delay * 1000
    candidate = signal if delay == 0 else next(
        (r for r in window[signal_index + 1:] if r["observed_ms"] >= target), None)
    if candidate is None or candidate["observed_ms"] > target + 7000:
        return None, "нет снимка в срок"
    if not in_entry_window(candidate, strict):
        return None, "снимок вне окна входа или непригоден"
    required = ("up", "down") if band else (side,)
    if not all(quote_is_fresh(candidate, s, not_before=target if delay else None) for s in required):
        return None, "нет свежего стакана после задержки"
    if fee_schedule(candidate) is None:
        return None, "нет известной комиссии"
    if candidate["features"].get("spot_guard") is not False:
        return None, "спот-фильтр или нет его замера"
    sim = fill(candidate, side, BASE_SLIP + adverse, stake=stake, band=band)
    if not sim:
        return None, "мало глубины в пределах 20–70¢ с расходами" if band else "нет исполнимой глубины по этой цене"
    if sim["entry"] > 0.90:
        return None, "цена выше лимита"
    threshold = (STRICT_MIN_EDGE if strict else MIN_EDGE) if min_edge is None else min_edge
    if probability - sim["break_even"] < threshold:
        return None, "эдж после расходов ниже порога"
    return {**sim, "observed_ms": candidate["observed_ms"]}, None


def evaluate(windows, *, on_strict_miss=None):
    # Split by whole market windows, ordered in time, not by individual snapshots.
    if isinstance(windows, Journal):
        cut = len(windows) * 3 // 5
        if not windows:
            return None
        cutoff = windows.keys[cut]["end_ts"] - WINDOW_SECONDS
        training = (windows.rows(key) for key in windows.keys[:cut] if key["known_ts"] < cutoff)
        validation = (list(windows.rows(key)) for key in windows.keys[cut:])
    else:
        windows = sorted((w for w in windows if w), key=lambda w: (w[0]["end_ts"], w[0]["slug"]))
        if not windows:
            return None
        cut = len(windows) * 3 // 5
        cutoff = windows[cut][0]["end_ts"] - WINDOW_SECONDS
        training, validation = windows[:cut], windows[cut:]
    n_validation = len(windows) - cut
    train = []
    for window in training:
        row = next((r for r in window if usable(r)), None)
        if row and row["known_ts"] < cutoff:
            train.append({"p_up": row["p_up"], "winner": row["winner"]})
    if len(train) < MIN_TRAIN or n_validation < MIN_TEST:
        return {"train": len(train), "validation": n_validation}

    adjusted = fit(train)
    p_losses = []
    scores = {scenario: [] for scenario in EDGE_SCENARIOS}
    strict_scores = {scenario: [] for scenario in EDGE_SCENARIOS}
    events = []
    signals = strict_signals = 0
    fresh_windows = 0
    for window in validation:
        if any(usable(r) and fee_schedule(r) is not None
               and (quote_is_fresh(r, "up") or quote_is_fresh(r, "down")) for r in window):
            fresh_windows += 1
        for row in window:
            if usable(row):
                event = row["features"].get("event_ms")
                if isinstance(event, (int, float)) and math.isfinite(event) and event >= 0:
                    events.append(event)

        # Compare probability estimates at the first shared snapshot with quotes on both sides.
        for row in window:
            if not usable(row):
                continue
            up, down = levels(row, "up"), levels(row, "down")
            if up and down:
                p = row["p_up"]
                market = up[0][0] / (up[0][0] + down[0][0])
                y = row["winner"] == "Up"
                p_losses.append(((p - y) ** 2, (adjusted(p) - y) ** 2, (market - y) ** 2))
                break

        # Both tactics use the same test markets and execution assumptions.
        for strict, records in ((False, scores), (True, strict_scores)):
            for index, row in enumerate(window):
                signal = select_signal(row, adjusted, strict=strict)
                if signal is None:
                    continue
                _, side, chance = signal
                if strict:
                    strict_signals += 1
                else:
                    signals += 1
                for scenario in EDGE_SCENARIOS:
                    pnl, reason = replay_outcome(window, index, side, chance, *scenario, strict=strict)
                    if strict and reason is not None and on_strict_miss is not None:
                        on_strict_miss(scenario, reason)
                    if pnl is not None:
                        records[scenario].append((row["known_ts"], row["slug"], pnl))
                break

    return {"train": len(train), "validation": n_validation, "fresh": fresh_windows,
            "brier": [sum(column) / len(p_losses) for column in zip(*p_losses)],
            "paired": len(p_losses), "scores": scores, "signals": signals, "events": events,
            "strict_scores": strict_scores, "strict_signals": strict_signals}


def market_records(records):
    unique = {}
    for record in records:
        unique.setdefault(record[1], record)
    return list(unique.values())


def roi_interval(records):
    values = [pnl / STAKE for _, _, pnl in market_records(records)]
    n = len(values)
    if not n:
        return None
    rng = random.Random(BOOTSTRAP_SEED)
    distribution = [sum(rng.choices(values, k=n)) / n for _ in range(BOOTSTRAP_ROUNDS)]
    return percentile(distribution, .025), percentile(distribution, .975)


def edge_verdict(records, interval):
    n = len(market_records(records))
    if n < MIN_VERDICT_MARKETS:
        return f"данных мало ({n} из {MIN_VERDICT_MARKETS}), вывода нет"
    if interval is not None and interval[0] > 0:
        return "эдж подтверждён на задержке 5 с"
    return "эдж не подтверждён"


class Journal:
    """Only keys live for the full scan. Read one market via the slug index."""
    def __init__(self, db, asset, since, now, limit, *, settled_only=False):
        self.db = db
        filters = " AND o.known_ts>=o.end_ts AND lower(o.winner) IN ('up','down')" if settled_only else ""
        self.keys = list(db.execute("""
            SELECT o.slug,o.end_ts,o.winner,o.known_ts FROM market_log_outcomes o
            WHERE o.end_ts>=? AND o.known_ts<=? AND EXISTS
            (SELECT 1 FROM market_log f WHERE f.slug=o.slug AND f.asset=?)""" +
            filters + " ORDER BY o.end_ts DESC,o.slug LIMIT ?", (since, now, asset, limit)))
        self.keys.sort(key=lambda k: (k["end_ts"], k["slug"]))

    def __len__(self):
        return len(self.keys)

    def rows(self, key):
        for row in self.db.execute("SELECT * FROM market_log WHERE slug=? ORDER BY observed_ms",
                                   (key["slug"],)):
            data = dict(row)
            data["features"] = json.loads(data.pop("snapshot"))
            data.update(winner=key["winner"], known_ts=key["known_ts"])
            yield data

    def __iter__(self):
        for key in self.keys:
            window = list(self.rows(key))
            if window:
                yield window


def load_windows(db, now, asset):
    return Journal(db, asset, now - LOOKBACK_DAYS * 86400, now, MAX_WINDOWS)


def replay_window(window, index):
    """Keep the original first quote at each tested delay, even if it is unusable."""
    signal = window[index]
    kept = [signal]
    cursor = index + 1
    for delay in sorted({s[0] for s in EDGE_SCENARIOS if s[0]}):
        target = signal["observed_ms"] + delay*1000
        while cursor < len(window) and window[cursor]["observed_ms"] < target:
            cursor += 1
        if cursor < len(window) and window[cursor] is not kept[-1]:
            kept.append(window[cursor])
    return kept


def report(db_path, now, assets):
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    out = [f"/edge · проверка PAPER за {LOOKBACK_DAYS} дней",
           "Обучение на ранних окнах, проверка на следующих. Ставка $10 на сигнал; без лимитов портфеля.",
           "Основной сценарий: минимум 5 с / +2¢ к цене сверх базового проскальзывания."]
    verdicts = []
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        db.row_factory = sqlite3.Row
        for asset in assets:
            windows = load_windows(db, now, asset)
            result = evaluate(windows)
            out.append(f"\n{asset} · закрытых рынков: {len(windows)}")
            if not result or "scores" not in result:
                train, validation = (result["train"], result["validation"]) if result else (0, 0)
                out.append(f"Данных пока мало: обучение {train}/{MIN_TRAIN}, проверка {validation}/{MIN_TEST}.")
                verdicts.append(f"{asset}: {edge_verdict([], None)}")
                continue
            out.append(f"Обучение {result['train']} · проверка {result['validation']} · "
                       f"со свежими стаканами и известной комиссией {result['fresh']} · сигналов {result['signals']}")
            if result["paired"]:
                raw, learned, market = result["brier"]
                out.append(f"Ошибка прогноза (ниже лучше, n={result['paired']}): "
                           f"модель {raw:.3f} · калибровка {learned:.3f} · рынок {market:.3f}")
            if result["events"]:
                out.append(f"Событие → анализ: типично {percentile(result['events'], .50)} мс; "
                           f"95% до {percentile(result['events'], .95)} мс")
            for strict, heading in ((False, "Базовая проверка /edge"),
                                    (True, "Строгая: 90–210 с, две оценки ≥65%, edge ≥8 п.п.")):
                scores = result["strict_scores" if strict else "scores"]
                signals = result["strict_signals" if strict else "signals"]
                out.append(heading)
                for (delay, adverse), records in scores.items():
                    records = market_records(records)
                    scenario = (delay, adverse)
                    label = f"{delay} с / +{adverse*100:.0f}¢"
                    ci = ""
                    if scenario == PRIMARY_SCENARIO:
                        label = "Основной: " + label
                        if not strict:
                            interval = roi_interval(records)
                            if interval is not None:
                                ci = f" · 95% ДИ ROI [{interval[0]:+.1%}; {interval[1]:+.1%}]"
                            verdicts.append(f"{asset}: {edge_verdict(records, interval)}")
                    elif delay == 0:
                        label = "Оптимистичный: " + label
                    if not records:
                        out.append(f"{label}: 0/{signals} исполнений")
                        continue
                    total = peak = drawdown = 0.0
                    for _, _, pnl in sorted(records):
                        total += pnl
                        peak = max(peak, total)
                        drawdown = max(drawdown, peak - total)
                    out.append(f"{label}: {len(records)}/{signals} входов · P/L ${total:+.2f} · "
                               f"ROI {total / (STAKE * len(records)):+.1%} · просадка ${drawdown:.2f}{ci}")
    out.append("\nЗадержка округлена по снимкам журнала. Нет свежей котировки или комиссии → нет исполнения.")
    out.append("Сравнение не переключает бота. Даже плюс здесь не доказывает реальную доходность.")
    out.append("ВЕРДИКТ: " + ("; ".join(verdicts) if verdicts else "нет активов для проверки"))
    return "\n".join(out)
