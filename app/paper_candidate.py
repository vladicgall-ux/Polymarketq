"""Separate, read-only prospective research for BTC/ETH market probabilities."""
from itertools import groupby
from datetime import datetime, timezone

from . import config, edge, oracle_learning as lr, paper_combo, paper_signal

FORWARD = int(datetime(2026, 12, 8, 10, 25, tzinfo=timezone.utc).timestamp())
STAKE = 9.
MIN_EDGE = .02
PRICE_MIN, PRICE_MAX = .40, .60
MIN_FILLS = 30
NAMES = ("Калибровка стакана", "Калибровка + движение котировок")


def market_prob(row):
    if not all(edge.quote_is_fresh(row, side) for side in ("up", "down")):
        return None
    a, b = [edge.levels(row, side) for side in ("up", "down")]
    if not a or not b:
        return None
    up, down = min(a)[0], min(b)[0]
    return up / (up + down)


def snapshot(window):
    early = None
    for i, row in enumerate(window):
        elapsed = row["features"].get("elapsed", -1)
        if not 60 <= elapsed <= 190:
            continue
        market = market_prob(row)
        if market is None:
            continue
        stamp = row["observed_ms"]
        if elapsed <= 105:
            early = stamp, market
        elif (elapsed >= 120 and early is not None and 15_000 <= stamp-early[0] <= 130_000
              and edge.usable(row) and row["features"].get("spot_guard") is False
              and edge.fee_schedule(row) is not None):
            offset = lr.market_logit(market)
            movement = offset - lr.market_logit(early[1])
            return i, offset, (1., lr.clip(offset, 2.), lr.clip(movement, 2.)), market
    return None


def samples(windows):
    seen = set()
    for window in windows:
        row = window[0]
        if row["slug"] in seen:
            continue
        seen.add(row["slug"])
        match = snapshot(window)
        if match is not None:
            i, offset, x, market = match
            yield window, i, offset, x, market, int(window[i]["winner"].lower() == "up")


def opens(sample):
    return sample[0][0]["end_ts"] - edge.WINDOW_SECONDS


def training(data, start, cutoff):
    return [s for s in data if start <= opens(s) < cutoff
            and s[0][s[1]]["observed_ms"] < cutoff * 1000
            and s[0][s[1]]["known_ts"] + 1 <= cutoff]


def execution(window, i, p, won):
    signal, _, _ = edge.signal_diagnostics(window[i], lambda _: p, stake=STAKE, min_edge=MIN_EDGE)
    if signal is None:
        return False, None
    _, side, probability = signal
    fill, _ = edge.replay_fill(window, i, side, probability, *edge.PRIMARY_SCENARIO,
                               stake=STAKE, min_edge=MIN_EDGE)
    if fill is None or not PRICE_MIN <= fill["break_even"] < PRICE_MAX:
        return True, None
    return True, ((fill["shares"] if ((side == "up") == bool(won)) else 0) - STAKE)


def evaluate(train, check):
    weights = [lr.fit([(off, x[:width], won) for _, _, off, x, _, won in train])
               for width in (2, 3)]
    if any(w is None for w in weights):
        return None
    results = [{"pairs": [], "fills": [], "signals": 0} for _ in weights]
    for window, i, offset, x, market, won in sorted(check, key=opens):
        stamp = window[i]["observed_ms"]
        for w, r in zip(weights, results):
            p = lr.predict(offset, x[:len(w)], w)
            r["pairs"].append((stamp // 3_600_000, p, market, won))
            signal, pnl = execution(window, i, p, won)
            r["signals"] += signal
            if pnl is not None:
                r["fills"].append(pnl)
    return results


def passes(result):
    fills = result["fills"]
    if len(fills) < MIN_FILLS:
        return False
    mid = len(fills) // 2
    bounds = paper_signal.interval(result["pairs"])
    return (bounds is not None and bounds[1] < 0
            and sum(fills) - max(fills) > 0 and sum(fills[:mid]) > 0 and sum(fills[mid:]) > 0)


def lines_for(train, check, *, forward):
    lines = [f"Обучение {len(train)} · проверка {len(check)} общих окон."]
    outcomes = evaluate(train, check)
    if outcomes is None or not check:
        lines.append(f"Нужно {lr.MIN_TRAIN} известных исходов для обучения и закрытые окна для проверки.")
        return lines
    for name, r in zip(NAMES, outcomes):
        model, book = paper_signal.scores(r["pairs"])
        fills = r["fills"]
        line = (f"{name}: Brier {model:.4f} / стакан {book:.4f} · {len(fills)}/{r['signals']} входов")
        if fills:
            pnl = sum(fills)
            line += f" · {sum(p > 0 for p in fills)} побед · ROI {pnl/(STAKE*len(fills)):+.1%} · P/L ${pnl:+.2f}"
            if len(fills) > 1:
                line += f" · без лучшей ${pnl-max(fills):+.2f}"
        if forward:
            line += " · критерии пройдены" if passes(r) else " · подтверждения нет"
        lines.append(line)
    return lines


def report(path, now):
    day = paper_combo.DAY
    shift = config.DAY_UTC_OFFSET * 3600
    end = (FORWARD + shift) // day * day - shift
    start = end - 3 * day
    split = end - day
    source = paper_combo._windows(path, now, max_windows=7*288+1)
    by_asset = {}
    for asset, group in groupby(source, key=lambda item: item[0]):
        selected = by_asset.setdefault(asset, [])
        for window, i, offset, x, market, won in samples(w for _, w in group):
            selected.append((edge.replay_window(window, i), 0, offset, x, market, won))
    lines = [
        "BTC + ETH · два новых кандидата · PAPER",
        "База: две свежие котировки. Кандидаты проверяют, смещены ли вероятности стакана и помогает ли их раннее изменение.",
        "Один снимок на рынок; обе модели учатся на всех пригодных исходах до контрольной даты, включая проигрыши.",
        "Исполнение: $9, ≥2 п.п. после расходов, 40–<60¢ по цене безубыточности, комиссия и 5 с/+2¢ сверх базового проскальзывания.",
    ]
    stamp = datetime.fromtimestamp(FORWARD, timezone.utc).strftime("%d.%m %H:%M UTC")
    for asset in paper_combo.ASSETS:
        data = by_asset.get(asset, [])
        lines.append(f"{asset} · история: обучение 05–06.12, проверка 07.12 (ориентир)")
        lines += lines_for(training(data, start, split), [s for s in data if split <= opens(s) < end],
                           forward=False)
        lines.append(f"{asset} · новые окна с {stamp}; веса не меняются")
        lines += lines_for(training(data, start, end), [s for s in data if opens(s) >= FORWARD],
                           forward=True)
    lines.append("Для подтверждения в новых окнах: точнее стакана по 95% интервалу по часам, ≥30 исполнений, плюс в обеих половинах и без лучшей сделки.")
    lines.append("Это проверка сигналов, не портфель и не 30 сделок/сутки. Счета, пауза и правила бота не меняются.")
    return "\n".join(lines)
