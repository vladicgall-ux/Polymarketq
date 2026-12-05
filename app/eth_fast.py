"""Measure ETH Chainlink shadow fills on fresh WS books after real elapsed delays."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import Counter

from . import adaptive_eth, edge, oracle_learning
from .execution import simulate_buy

log = logging.getLogger("eth_fast")
DELAYS = (0, 500, 1000, 2000)
GRACE = .25
POLL = .025
LABELS = {0: "Исходная цена", 500: "0,5 с", 1000: "1 с", 2000: "2 с"}
MIN_EXECUTIONS = 50


def delayed_book(quote, target, now):
    return quote is not None and target <= quote[0] <= min(now, target + GRACE)


def execute(asks, probability, fee):
    result = simulate_buy(asks, edge.STAKE, 0, edge.BASE_SLIP, fee)
    if not result:
        return {"status": "depth"}
    if not .10 <= result["entry"] <= .90 or probability - result["break_even"] < edge.MIN_EDGE:
        return {"status": "price"}
    stress = simulate_buy(asks, edge.STAKE, 0, edge.BASE_SLIP + .01, fee)
    stressed_shares = stress["shares"] if stress and stress["entry"] <= .90 else None
    return {"status": "fill", "entry": result["entry"], "shares": result["shares"],
            "stress_shares": stressed_shares}


async def capture(frame, token, started, probability, fee, deadline=None):
    """Use the first observed post-target frame, even when it fails execution."""
    results = {}
    for delay in DELAYS[1:]:
        target = started + delay / 1000
        await asyncio.sleep(max(0, target - time.monotonic()))
        results[delay] = {"status": "no_quote"}
        while (now := time.monotonic()) <= target + GRACE:
            if deadline is not None and now >= deadline:
                results[delay] = {"status": "late"}
                break
            quote = frame("ETH").get(token)
            if delayed_book(quote, target, time.monotonic()):
                results[delay] = {**execute(quote[1], probability, fee),
                                  "observed_ms": round((quote[0] - started) * 1000)}
                break
            await asyncio.sleep(POLL)
    return results


class EthFast:
    def __init__(self, db, learner, frame, adaptive=None):
        self.db, self.learner, self.frame = db, learner, frame
        self.adaptive = adaptive
        self.slug = None
        self.history = []
        self.evaluated = False
        self.tasks = set()
        self.windows = 0

    def observe(self, snap, cfg, end_ts, observed, blocked, details):
        if snap.asset != "ETH":
            return
        if self.slug != snap.slug:
            self.slug, self.history, self.evaluated = snap.slug, [], False
        if self.evaluated or details["source"] != "Chainlink" or snap.elapsed > 240:
            return
        ms = int(observed * 1000)
        if self.history and ms - self.history[-1]["observed_ms"] < 1000:
            return
        row = {"end_ts": end_ts, "observed_ms": ms, "p_up": snap.p_up,
               "features": {"elapsed": snap.elapsed, "spot_guard": blocked,
                            "fee_schedule": cfg.get("fee_schedule"), "source": "Chainlink",
                            "open_price": details["open_price"], "spot": details["spot"],
                            "book_seen_ms": details["book_seen_ms"],
                            "up_asks": details["up_asks"][:12], "down_asks": details["down_asks"][:12]}}
        self.history = [r for r in self.history if ms - r["observed_ms"] <= 30000]
        self.history.append(row)
        weights = self.learner.eth_weights()
        if weights is None or snap.elapsed < 60:
            return
        sample = oracle_learning.snapshot(self.history)
        if sample is None:
            return
        self.evaluated = True
        self.windows += 1
        _, data, market, features = sample
        # The sampler never retroactively trades a price from a previous snapshot.
        if data is not row:
            return
        probability = oracle_learning.predict(oracle_learning.market_logit(market), features, weights)
        signal = edge.select_signal(row, lambda _raw: probability)
        if signal is None:
            return
        _, side, chance = signal
        fee = edge.fee_schedule(row)
        initial = execute(edge.levels(row, side), chance, fee)
        if initial["status"] != "fill":
            return
        token = snap.up_token if side == "up" else snap.dn_token
        plan = self.adaptive.plan(side, chance) if self.adaptive else None
        started = time.monotonic()
        remaining = end_ts - observed - 60  # Same final entry boundary as /learn.
        task = asyncio.create_task(self.measure(snap.slug, end_ts, ms, side, chance, token, fee,
                                                initial, started, started + max(0, remaining), plan))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def measure(self, slug, end, ms, side, chance, token, fee, initial, started, deadline, plan=None):
        try:
            fills = {0: initial, **await capture(self.frame, token, started, chance, fee, deadline)}
            if plan is not None:
                fills["_adaptive"] = {**plan, "decision": adaptive_eth.decide(plan, fills[1000], edge.STAKE)}
            await asyncio.to_thread(self.db.record_eth_fast, slug, end, ms, side, chance, json.dumps(fills))
        except Exception:
            log.exception("Не удалось записать замер ETH PAPER")

    async def stop(self):
        for task in tuple(self.tasks):
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


def report(rows, windows, ready):
    out = ["ETH Chainlink · замер WebSocket · PAPER",
           f"Модель: {'готова' if ready else 'ждёт истории или пересчёта'}. "
           f"Оценённых окон с запуска: {windows}.",
           f"За 7 дней: {len(rows)} сигналов, исход известен у {sum(bool(r['winner']) for r in rows)}.",
           "Ставка $10, комиссия рынка +1¢ проскальзывания. Только свежий стакан после заданного времени."]
    samples = [(r, json.loads(r["fills"])) for r in rows]
    half = len([r for r in rows if r["winner"]]) // 2
    for delay in DELAYS:
        settled = []
        missed = Counter()
        for row, fills in samples:
            f = fills[str(delay)]
            if f["status"] != "fill":
                missed[f["status"]] += 1
            if row["winner"]:
                settled.append((f["shares"] - edge.STAKE if row["winner"].lower() == row["side"]
                                else -edge.STAKE) if f["status"] == "fill" else None)
        pnl = [p for p in settled if p is not None]
        total = peak = drawdown = 0.0
        for p in pnl:
            total += p
            peak = max(peak, total)
            drawdown = max(drawdown, peak - total)
        line = f"{LABELS[delay]}: исполнений с исходом {len(pnl)}"
        if pnl:
            line += (f" · убытков {sum(p < 0 for p in pnl)} · P/L ${total:+.2f}"
                     f" · ROI {total/(edge.STAKE*len(pnl)):+.1%} · просадка ${drawdown:.2f}")
        out.append(line)
        if missed:
            out.append(f"  Не исполнились: нет свежей цены {missed['no_quote']}, "
                       f"цена/edge {missed['price']}, глубина {missed['depth']}, поздно {missed['late']}.")
        if delay == 1000:
            halves = [[p for p in side if p is not None] for side in (settled[:half], settled[half:])]
            text = " / ".join(f"{sum(s)/(edge.STAKE*len(s)):+.1%} (n={len(s)})" if s else "нет входов"
                              for s in halves)
            out.append(f"  Две половины по времени: {text}. Прогресс: {len(pnl)}/{MIN_EXECUTIONS}.")
    out.append("Не открывает сделок, не меняет баланс или паузу.")
    return "\n".join(out)
