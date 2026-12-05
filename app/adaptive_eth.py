"""Conservative ETH filter trained on completed one-second shadow executions."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time

from .config import ETH_TRAIN_DAYS, ETH_TRAIN_SECONDS

log = logging.getLogger("adaptive_eth")
VERSION = "eth-risk-v1"
INTERVAL = 300
MIN_GROUP = 20
MAX_GROUP = 80
MARGIN = .03
Z = 1.645  # Conservative Wilson score adjustment, not an independence guarantee.


def bucket(prob):
    return min(3, max(0, int((prob - .50) / .125)))


def lower_score(wins, n):
    rate = wins / n
    z2 = Z**2
    return (rate + z2/(2*n) - Z*math.sqrt(rate*(1-rate)/n + z2/(4*n*n))) / (1 + z2/n)


def fit(rows, now):
    groups = {}
    for row in sorted(rows, key=lambda r: (r["known_ts"] or 0, r["slug"])):
        if not row["winner"] or row["known_ts"] is None or row["known_ts"] + 1 > now:
            continue
        execution = json.loads(row["fills"]).get("1000", {})
        if execution.get("status") != "fill":
            continue
        key = (row["side"], bucket(row["probability"]))
        groups.setdefault(key, []).append(row["winner"].lower() == row["side"])
    return {key: (len(history[-MAX_GROUP:]), sum(history[-MAX_GROUP:])) for key, history in groups.items()}


class AdaptiveEth:
    def __init__(self, db):
        self.db = db
        self.snapshot = None

    def refresh(self):
        now = int(time.time())
        return now, fit(self.db.eth_fast_rows(now - ETH_TRAIN_SECONDS), now)

    async def run(self):
        while True:
            try:
                self.snapshot = await asyncio.to_thread(self.refresh)
            except Exception:
                log.exception("Не удалось обновить фильтр ETH PAPER")
            await asyncio.sleep(INTERVAL)

    def training_status(self):
        if self.snapshot is None:
            return f"История {ETH_TRAIN_DAYS} дней: первый пересчёт ещё не завершён."
        stamp, groups = self.snapshot
        sizes = [n for n, _ in groups.values()]
        status = " · пересчёт устарел" if time.time() - stamp > INTERVAL * 2 else ""
        return (f"История {ETH_TRAIN_DAYS} дней: {sum(sizes)} пригодных примеров в модели, "
                f"групп с достаточной историей {sum(n >= MIN_GROUP for n in sizes)}. "
                f"Самая полная группа: {max(sizes, default=0)}/{MIN_GROUP} минимум{status}.")

    def plan(self, side, probability):
        # Freeze the calibration before the signal; the later price is the only new input.
        info = {"version": VERSION, "trained_at": None, "n": 0, "floor": None}
        if self.snapshot is None or time.time() - self.snapshot[0] > INTERVAL * 2:
            return info
        stamp, groups = self.snapshot
        n, wins = groups.get((side, bucket(probability)), (0, 0))
        return {**info, "trained_at": stamp, "n": n,
                "floor": min(probability, lower_score(wins, n)) if n >= MIN_GROUP else None}


def decide(plan, execution, stake):
    if execution.get("status") != "fill":
        return "no_fill"
    floor = plan["floor"]
    if floor is None:
        return "insufficient"
    shares = execution.get("stress_shares")
    if not shares or floor - stake / shares < MARGIN:
        return "cost_or_risk"
    return "keep"


def summary(rows, stake):
    audited = []
    skipped = {"insufficient": 0, "cost_or_risk": 0, "no_fill": 0}
    total = 0
    for row in rows:
        fills = json.loads(row["fills"])
        audit = fills.get("_adaptive", {})
        if audit.get("version") != VERSION:
            continue
        total += 1
        decision = audit["decision"]
        if decision in skipped:
            skipped[decision] += 1
        execution = fills["1000"]
        if row["winner"] and execution["status"] == "fill":
            won = row["winner"].lower() == row["side"]
            base = (execution["shares"] if won else 0) - stake
            counterfactual = ((execution["stress_shares"] if won else 0) - stake
                              if decision == "keep" else None)
            audited.append((base, counterfactual))
    out = ["Адаптивный фильтр ETH · новые сигналы · 1 с",
           f"Замеров {total}; мало истории {skipped['insufficient']}, не прошли риск/цену {skipped['cost_or_risk']}, "
           f"не исполнены {skipped['no_fill']}."]
    if not audited:
        return out + ["Закрытых исполнений для сравнения пока нет."]
    kept = [v for _, v in audited if v is not None]

    def metrics(values):
        peak = drawdown = pnl = 0.0
        for value in values:
            pnl += value
            peak = max(peak, pnl)
            drawdown = max(drawdown, peak - pnl)
        losses = sum(v < 0 for v in values)
        common = f"{len(values)} входов · убытков {losses}"
        return (f"{common} · P/L ${pnl:+.2f} · ROI {pnl/(stake*len(values)):+.1%} · просадка ${drawdown:.2f}"
                if values else common + " · ROI не определён")

    out.append("База на новых сигналах: " + metrics([v for v, _ in audited]))
    out.append("После фильтра на той же цене: " + metrics([base for base, v in audited if v is not None]))
    out.append("После фильтра и ещё +1¢: " + metrics(kept))
    rejected = [v for v, good in audited if good is None]
    out.append(f"Пропущено прибыльных {sum(v>0 for v in rejected)}, убыточных {sum(v<0 for v in rejected)}.")
    mid = len(audited) // 2
    halves = [[v for _, v in part if v is not None] for part in (audited[:mid], audited[mid:])]
    segments = " / ".join(f"{sum(v)/(stake*len(v)):+.1%} (n={len(v)})" if v else "нет входов" for v in halves)
    out.append(f"ROI по половинам: {segments}. Прогресс: {len(kept)}/50.")
    return out
