"""Read-only, predeclared ETH 15m PAPER comparison."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import time

from . import unified15 as u

# Fixed before inspecting any evaluation windows. Do not slide this boundary.
START = 1796818500  # 2026-12-09 12:15 UTC
WEIGHT = .25
VARIANTS = ("Стакан", "Прежняя модель", "Стакан + 25% поправки")


def evaluate(samples, cutoff=START):
    results = [{"scores": [], "signals": 0, "fills": []} for _ in VARIANTS]
    for start, known, winner, stamp, market, x, payload in samples:
        if start < cutoff:
            continue
        earlier = sorted((r for r in samples if r[0] < start and (r[1]+1)*1000 <= stamp),
                         key=lambda r: r[1])[-u.lr.TRAIN_LIMIT:]
        train = [(u.lr.market_logit(r[4]), (r[5][0], r[5][2]), r[2]=="up") for r in earlier]
        weights = u.lr.fit(train)
        if weights is None:
            continue
        model = u.lr.predict(u.lr.market_logit(market), (x[0], x[2]), weights)
        for p, r in zip((market, model, market + WEIGHT*(model-market)), results):
            r["scores"].append((stamp//3600000, p, market, winner=="up"))
            signal, pnl = u.execution(start, payload, p, winner)
            r["signals"] += signal
            if pnl is not None:
                r["fills"].append((stamp, pnl))
    return results


def report(path, now=None):
    now = time.time() if now is None else now
    groups = defaultdict(list)
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=2)) as db:
            rows = db.execute("""SELECT m.start,m.known_ts,m.winner,s.payload
                FROM markets m JOIN snapshots s USING(asset,start)
                WHERE m.asset='ETH' AND m.winner IN ('up','down')
                  AND m.known_ts<=? AND m.known_ts>=m.start+900
                ORDER BY m.start,s.received_ms""", (now,))
            for start, known, winner, raw in rows:
                groups[start, known, winner].append(json.loads(raw))
    except sqlite3.OperationalError:
        return "ETH 15m PAPER: журнал недоступен."
    samples = []
    for key, frames in groups.items():
        row = u.sample(key[0], frames)
        if row:
            samples.append((*key, *row))
    results = evaluate(samples)
    cutoff = datetime.fromtimestamp(START, timezone(timedelta(hours=5))).strftime("%d.%m %H:%M")
    n = len(results[0]["scores"])
    eligible = sum(r[0] >= START for r in samples)
    lines = [f"ETH 15m · ослабленная поправка · PAPER · с {cutoff} UTC+5",
             f"Пригодных закрытых окон после отсечки: {eligible}; общих проверено: {n}.",
             "Один прогноз на рынок, на отметке 5 минут после открытия (300–359 с). "
             "К прогнозу стакана добавляется четверть разницы между моделью и стаканом.",
             "$9 на сигнал, комиссия, 5–12 с, +2¢, преимущество ≥2 п.п. до и после задержки."]
    if n:
        for name, r in zip(VARIANTS, results):
            brier = sum((p-y)**2 for _, p, _, y in r["scores"])/n
            lines.append(f"{name}: Brier {brier:.4f}; {len(r['fills'])}/{r['signals']} исполнений; {u.metrics(r['fills'])}")
        scores = results[2]["scores"]
        bounds = u.paper_signal.interval(scores)
        delta = sum((p-y)**2-(m-y)**2 for _, p, m, y in scores)/n
        hours = len({h for h, *_ in scores})
        lines.append(f"Поправка 25% минус стакан: Brier {delta:+.4f} (меньше лучше). " +
                     (f"95% ДИ по часам [{bounds[0]:+.4f}; {bounds[1]:+.4f}]." if bounds else
                      f"Для ДИ: {n}/{u.paper_signal.MIN_PAIRS} окон, {hours}/{u.paper_signal.MIN_HOURS} часов."))
    else:
        lines.append(f"Нужно новое закрытое пригодное окно и минимум {u.lr.MIN_TRAIN} ранее известных исходов.")
    lines.append("Порог и вес фиксированы. Модель учится только на исходах, известных до прогноза. "
                 "Это расчёт по журналу, не портфель; счета и настройки не меняются.")
    return "\n".join(lines)
