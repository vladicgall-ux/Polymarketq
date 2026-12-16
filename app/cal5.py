"""Frozen out-of-sample 5m PAPER replay; no account or order access."""
from collections import Counter, defaultdict
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3

from . import vol5
from .execution import PAPER_BAND, fee_per_share, in_band

START = vol5.FORWARD_START
DAY = 86400
TRAIN = 2 * DAY
MIN_COUNT = 25
PRIOR = 25
EDGE = .02


def inputs(samples, start):
    """The signal is frozen before looking at the confirmation frame."""
    t = min((t for t in samples if 75000 <= t < 80000), default=None)
    if t is None:
        return
    try:
        data = json.loads(samples[t])
        _, move = data["vol5"]
        if move not in vol5.SIDES:
            return
        a = vol5._frame(data, start+t)
        if not a:
            return
        up, _, down, _ = a
        if not (0 < up < 1 and 0 < down < 1 and 1-1e-9 <= up+down <= 1.03+1e-9):
            return
        raw = up/(up+down)
        return t, a, data.get("fee_schedule"), raw, (int(raw*5), move)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError):
        return


def calibrated(book, stats):
    n, residual = stats
    if n < MIN_COUNT:
        return None
    return min(.99, max(.01, book+residual/(n+PRIOR)))


def execute(samples, start, signal, forecast):
    t, a, fee, _, _ = signal
    try:
        if not fee:
            return None, "нет комиссии"
        rate, exponent = fee
        if not (0 <= rate <= 1 and 0 < exponent < math.inf):
            return None, "нет комиссии"
        chosen = []
        for i, side in enumerate(vol5.SIDES):
            ask, size = a[2*i:2*i+2]
            price = ask+.02
            if price >= 1:
                continue
            cost = price+fee_per_share(price, fee)
            p = forecast if i == 0 else 1-forecast
            if vol5.SIZE <= size < math.inf and in_band(ask, cost, PAPER_BAND) and p-cost >= EDGE-1e-12:
                chosen.append((p-cost, p, side))
        if not chosen:
            return None, "нет входа после расходов на первом снимке"
        _, p, side = max(chosen)
        pair = vol5.select(sorted(samples))
        if not pair:
            return None, "нет повторного снимка"
        _, u = pair
        confirm = json.loads(samples[u])
        b = vol5._frame(confirm, start+u, start+t+5000)
        if not b or confirm.get("fee_schedule") != fee:
            return None, "повторный стакан или комиссия"
        trade = vol5.entries(("high", side), a, b, fee).get(vol5.RULES[1])
        if not trade or p-trade[1] < EDGE-1e-12:
            return None, "вход не подтвердился после задержки"
        return trade, None
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        return None, "некорректный снимок"


def report(path, now):
    now = int(now)
    lines = ["BTC + ETH 5m · поправка стакана · PAPER",
             "Веса заморожены по исходам, известным до 17.12 00:00 UTC+5.",
             "Проверка 17.12 · 9 контрактов · 5–12 с · +2¢, комиссия, предел 70¢."]
    if now < START:
        return "\n".join(lines + ["Проверочные окна ещё не начались."])
    if now >= START+11*DAY:
        return "\n".join(lines + ["Фиксированный срез устарел; не пересчитывается на усечённом журнале."])

    train = defaultdict(lambda: [0, 0.])
    score, reasons = defaultdict(vol5.Score), defaultdict(Counter)
    paired = defaultdict(lambda: [0, 0., 0.])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True)) as db:
        for asset, start, samples, winner in vol5._windows(db, START, since=START-TRAIN+300, until=START+1):
            signal = inputs(samples, start)
            if signal and start < START*1000 and winner in vol5.SIDES:
                p, bucket = signal[-2:]
                agg = train[asset, bucket]
                agg[0] += 1
                agg[1] += int(winner == "up")-p
        for asset, start, samples, winner in vol5._windows(db, now, since=START+300, until=START+DAY+1):
            signal = inputs(samples, start)
            if not signal:
                reasons[asset]["нет исходного снимка или движения"] += 1
                continue
            p, bucket = signal[-2:]
            forecast = calibrated(p, train.get((asset, bucket), (0, 0.)))
            if forecast is None:
                reasons[asset]["мало обучающих исходов в группе"] += 1
                continue
            if winner in vol5.SIDES:
                target = int(winner == "up")
                pair = paired[asset]
                pair[0] += 1
                pair[1] += (p-target)**2
                pair[2] += (forecast-target)**2
            trade, reason = execute(samples, start, signal, forecast)
            if trade:
                score[asset].add(trade, winner)
            else:
                reasons[asset][reason] += 1
    for asset in ("BTC", "ETH"):
        fitted = sum(n for (name, _), (n, _) in train.items() if name == asset)
        n, book, model = paired[asset]
        metric = f" · Brier стакан {book/n:.4f}, модель {model/n:.4f}" if n else ""
        s = score[asset]
        trimmed = f" · без лучшей ${vol5.SIZE*s.wins-s.spent-s.best:+.2f}" if s.n > 1 else ""
        lines += [f"{asset} · обучение {fitted} · закрытых пар прогнозов {n}{metric}",
                  s.line()+trimmed]
        if reasons[asset]:
            lines.append("Пропуски: " + "; ".join(f"{key}: {value}" for key, value in reasons[asset].most_common()))
    lines.append(f"Закрыто по двум активам: {sum(s.n for s in score.values())}/30.")
    lines.append("Расчёт по журналу, без общего лимита позиций. Счета и пауза не меняются.")
    return "\n".join(lines)
