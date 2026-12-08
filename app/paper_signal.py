"""Read-only skill check at the first confirmed early PAPER signal per market."""
from collections import defaultdict
from datetime import datetime, timezone
from random import Random

from . import config, edge, paper_combo

# Fixed before observing results. Use market opening time, not outcome arrival.
FORWARD_START = int(datetime(2026, 12, 8, 10, 10, tzinfo=timezone.utc).timestamp())
MIN_PAIRS = 30
MIN_HOURS = 10


def pair(row, decision):
    # Compare probabilities of the same side at the exact signal snapshot.
    sides = ("up", "down")
    if decision.side not in sides or not all(edge.quote_is_fresh(row, side) for side in sides):
        return None
    books = [edge.levels(row, side) for side in sides]
    if not all(books):
        return None
    up, down = (min(book)[0] for book in books)
    p_market = (up if decision.side == "up" else down) / (up + down)
    won = row["winner"].lower() == decision.side
    return row["observed_ms"] // 3_600_000, decision.p, p_market, int(won)


def cohort(window, history_start, history_end):
    opens = window[0]["end_ts"] - edge.WINDOW_SECONDS
    if history_start <= opens < history_end:
        return "history"
    if opens >= FORWARD_START:
        return "forward"
    return None


def scores(pairs):
    n = len(pairs)
    squared_model = sum((p - y) ** 2 for _, p, _, y in pairs)
    squared_book = sum((p - y) ** 2 for _, _, p, y in pairs)
    return squared_model / n, squared_book / n


def interval(pairs):
    """Resample paired errors in hour blocks rather than treating 5-min windows as independent."""
    groups = defaultdict(list)
    for hour, p, m, y in pairs:
        groups[hour].append((p - y) ** 2 - (m - y) ** 2)
    if len(pairs) < MIN_PAIRS or len(groups) < MIN_HOURS:
        return None
    blocks = [(sum(g), len(g)) for _, g in sorted(groups.items())]
    rng = Random(42)
    estimates = []
    for _ in range(2000):
        sample = rng.choices(blocks, k=len(blocks))
        estimates.append(sum(s for s, _ in sample) / sum(n for _, n in sample))
    estimates.sort()
    return estimates[49], estimates[1949]


def describe(label, pairs, signals, *, forward=False):
    n = len(pairs)
    hours = len({hour for hour, *_ in pairs})
    lines = [f"{label}: {n}/{signals} пар · часов с парами: {hours}."]
    if n:
        model, market = scores(pairs)
        means = [sum(p[j] for p in pairs) / n for j in (1, 2, 3)]
        lines.append(f"  Brier: модель {model:.4f}, стакан {market:.4f}, разница {model-market:+.4f}.")
        lines.append("  Средний прогноз победы: модель {:.1%}, стакан {:.1%}; факт {:.1%}.".format(*means))
    if forward:
        bounds = interval(pairs)
        if bounds is None:
            lines.append(f"  Пока рано: нужно {MIN_PAIRS} пар и {MIN_HOURS} разных часов.")
        else:
            lo, hi = bounds
            result = "модель точнее" if hi < 0 else "стакан точнее" if lo > 0 else "разница неясна"
            lines.append(f"  Разница Brier, 95% ДИ по часам [{lo:+.4f}; {hi:+.4f}]: {result}.")
    return lines


def report(path, now):
    day = paper_combo.DAY
    shift = config.DAY_UTC_OFFSET * 3600
    history_end = (FORWARD_START + shift) // day * day - shift
    history_start = history_end - paper_combo.DAYS * day
    samples, signals = defaultdict(list), defaultdict(int)
    for asset, window in paper_combo._windows(path, now, max_windows=7*288+1):
        group = cohort(window, history_start, history_end)
        if group is None:
            continue
        signal = paper_combo.first_signal(window)
        if signal is None:
            continue
        _, row, pick = signal
        key = (asset, group)
        signals[key] += 1
        sample = pair(row, pick[0])
        if sample is not None:
            samples[key].append(sample)
    start = datetime.fromtimestamp(FORWARD_START, timezone.utc).strftime("%d.%m %H:%M UTC")
    lines = [
        "BTC + ETH · точность на сигналах · PAPER",
        "Первый подтверждённый сигнал по ранним правилам на каждый рынок. Один снимок, одна сторона, две свежие цены. Стакан = цена этой стороны / сумма цен Up и Down.",
        "Меньше Brier — точнее. Сравнение до исполнения, не P/L. Окна без пары цен не оцениваются.",
    ]
    for asset in paper_combo.ASSETS:
        lines += describe(f"{asset} · история 05–07.12 (ориентир)", samples[asset, "history"], signals[asset, "history"])
        lines += describe(f"{asset} · новые окна с {start}", samples[asset, "forward"], signals[asset, "forward"], forward=True)
    lines.append("На исходах этой проверки ничего не обучается. Счета и настройки не меняются.")
    return "\n".join(lines)
