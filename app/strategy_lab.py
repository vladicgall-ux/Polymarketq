"""Approval-gated experiment runner. Never writes trades or touches the engine."""
import asyncio
import html
import json
import logging
import sqlite3
import time

import httpx

from . import edge, flow_learning, groq_review, oracle_learning, paper_learning

log = logging.getLogger(__name__)
INTERVAL = 300
DURATION = 12 * 3600
SETTLEMENT_GRACE = 900
PROPOSAL_TTL = 24 * 3600
# Stable IDs and immutable rules: an API response can only choose between these values.
PROFILES = {
    "neutral_v1": ("Нейтральный стакан", .42, .58, .25, 60, 240),
    "strong_flow_v1": ("Сильный поток сделок", .30, .70, .60, 60, 240),
    "later_v1": ("Подтверждение ближе к закрытию", .35, .65, .35, 155, 220),
}
REASONS = {
    "neutral_v1": "Проверка: добавляет ли поток информацию, когда стакан близок к 50/50.",
    "strong_flow_v1": "Проверка: устойчив ли сигнал при заметном перевесе объёма.",
    "later_v1": "Проверка: помогает ли поток в более поздней части окна.",
}
SCHEMA = {"type": "json_schema", "json_schema": {"name": "paper_hypothesis", "strict": True,
          "schema": {"type": "object", "properties": {
              "profile": {"type": "string", "enum": list(PROFILES)}},
              "required": ["profile"], "additionalProperties": False}}}


def decode(result, eligible):
    content = result["choices"][0]["message"]["content"]
    if not isinstance(content, str) or len(content) > 400:
        raise ValueError("invalid proposal")
    obj = json.loads(content)
    if not isinstance(obj, dict) or set(obj) != {"profile"}:
        raise ValueError("invalid proposal")
    profile = obj["profile"]
    if not isinstance(profile, str) or profile not in eligible or profile not in PROFILES:
        raise ValueError("unknown hypothesis")
    return profile


def rules(profile):
    title, lo, hi, imbalance, start, end = PROFILES[profile]
    return (f"{title}: вероятность стакана {lo:.0%}–{hi:.0%}, "
            f"|перевес потока| ≥ {imbalance:.0%}, {start}–{end} с от открытия.")


def gate(profile):
    _, lo, hi, imbalance, start, end = PROFILES[profile]

    def allowed(row, market):
        f = row["features"]
        return lo <= market <= hi and start <= f["elapsed"] <= end and abs(f["binance_flow"]["imbalance"]) >= imbalance

    return allowed


class LabStore:
    def __init__(self, db):
        self.db = db
        with db._tx() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS paper_lab (
                id INTEGER PRIMARY KEY AUTOINCREMENT, day INTEGER NOT NULL UNIQUE,
                profile TEXT NOT NULL, reason TEXT NOT NULL, created INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending', start INTEGER, stop INTEGER,
                notice INTEGER NOT NULL DEFAULT 0, report TEXT)""")
            c.execute("CREATE UNIQUE INDEX IF NOT EXISTS paper_lab_one_current ON paper_lab ((1)) "
                      "WHERE status IN ('pending', 'active')")

    def current(self):
        with self.db._ro() as c:
            return c.execute("SELECT * FROM paper_lab ORDER BY id DESC LIMIT 1").fetchone()

    def expire(self, now):
        with self.db._tx() as c:
            c.execute("UPDATE paper_lab SET status='expired' WHERE status='pending' AND created<=?",
                      (now - PROPOSAL_TTL,))

    def eligible(self, now):
        with self.db._ro() as c:
            if c.execute("SELECT 1 FROM paper_lab WHERE day=? OR status IN ('pending','active')",
                         (now // 86400,)).fetchone():
                return []
            recent = {r[0] for r in c.execute("SELECT profile FROM paper_lab ORDER BY id DESC LIMIT 2")}
            return [p for p in PROFILES if p not in recent]

    def propose(self, profile, reason, now):
        with self.db._tx() as c:
            c.execute("INSERT OR IGNORE INTO paper_lab (day,profile,reason,created) VALUES (?,?,?,?)",
                      (now // 86400, profile, reason, now))

    def approve(self, ident, now):
        start = (now // edge.WINDOW_SECONDS + 1) * edge.WINDOW_SECONDS
        with self.db._tx() as c:
            return c.execute("UPDATE paper_lab SET status='active', start=?, stop=? "
                             "WHERE id=? AND status='pending' AND created>?",
                             (start, start + DURATION, ident, now - PROPOSAL_TTL)).rowcount == 1

    def stop(self, ident):
        with self.db._tx() as c:
            return c.execute("UPDATE paper_lab SET status='stopped' "
                             "WHERE id=? AND status IN ('pending','active')", (ident,)).rowcount == 1

    def finish(self, ident, summary):
        with self.db._tx() as c:
            c.execute("UPDATE paper_lab SET status='done', report=?, notice=0 WHERE id=? AND status='active'",
                      (summary, ident))

    def notified(self, ident, status):
        with self.db._tx() as c:
            c.execute("UPDATE paper_lab SET notice=1 WHERE id=? AND status=?", (ident, status))


def summary(db, row, now):
    # Once finished, keep an immutable report; allow 15 min for official outcomes.
    view_ts = min(now, row["stop"] + SETTLEMENT_GRACE)
    with db._ro() as c:
        windows = [sample for window in paper_learning.windows_for(c, "ETH", view_ts)
                   if window[0]["end_ts"] <= row["stop"]
                   and (sample := oracle_learning.Prepared.select(window, flow_learning.snapshot)) is not None]
    _, _, (market, candidate) = oracle_learning.evaluate(
        windows, snapshot_fn=flow_learning.snapshot, forward_since=row["start"],
        candidate_gate=gate(row["profile"]))
    count = len(market["forward_losses"])
    out = [f"Эксперимент #{row['id']} · PAPER · {rules(row['profile'])}",
           f"Окон после одобрения с парным прогнозом: {count}.",
           "Симуляция: $10, 5 с и +2¢ сверх базового проскальзывания, с комиссией."]
    if count >= oracle_learning.MIN_TEST:
        out.append(f"Brier на тех же окнах: стакан {sum(market['forward_losses'])/count:.4f}, "
                   f"прогноз с потоком {sum(candidate['forward_losses'])/count:.4f}. Меньше лучше.")
    else:
        out.append(f"Для первого сравнения прогноза нужно {oracle_learning.MIN_TEST} таких окон.")
    pnls = candidate["forward_pnl"]
    out.append(f"Исполнения: {len(pnls)}/{candidate['forward_signals']}.")
    if pnls:
        total = peak = drawdown = 0.0
        for pnl in pnls:
            total += pnl
            peak = max(peak, total)
            drawdown = max(drawdown, peak - total)
        out.append(f"P/L ${total:+.2f} · ROI {total/(edge.STAKE*len(pnls)):+.1%} · просадка ${drawdown:.2f}.")
        if len(pnls) < 30:
            out.append("Исполнений пока мало для вывода о доходности.")
    out.append("Не меняет основную стратегию, паузу и баланс.")
    return "\n".join(out)


def proposal_message(row):
    return (f"Groq · предложение #{row['id']} · ETH PAPER\n{rules(row['profile'])}\n"
            f"Гипотеза Groq: {row['reason']}\n"
            f"Одобрить 12-часовой тест: /lab_approve {row['id']}\n"
            f"Отклонить: /lab_stop {row['id']}\n"
            "До одобрения тест не начнётся. Сделок на балансе не будет.")


class StrategyLab:
    def __init__(self, db, key, notify, *, transport=None):
        self.store = LabStore(db)
        self.db, self.key, self.notify, self.transport = db, key, notify, transport
        self.retry_after = 0

    async def request(self, client, eligible):
        data = {p: rules(p) for p in eligible}
        async with asyncio.timeout(12):
            response = await client.post(groq_review.URL, json={
                "model": groq_review.MODEL, "reasoning_effort": "low", "max_completion_tokens": 700,
                "response_format": SCHEMA, "messages": [
                    {"role": "system", "content": "Выбери один из присланных профилей для теста ETH PAPER. "
                     "Выбирай проверяемую гипотезу, без предположений о гарантированной доходности."},
                    {"role": "user", "content": json.dumps(data, ensure_ascii=False)},
                ]})
            response.raise_for_status()
            return decode(response.json(), eligible)

    async def update(self, client, now):
        row = await asyncio.to_thread(self.store.current)
        if row and row["status"] == "pending" and row["created"] + PROPOSAL_TTL <= now:
            await asyncio.to_thread(self.store.expire, now)
            row = await asyncio.to_thread(self.store.current)
        if row and row["status"] == "active" and now >= row["stop"] + SETTLEMENT_GRACE:
            result = await asyncio.to_thread(summary, self.db, row, now)
            await asyncio.to_thread(self.store.finish, row["id"], result)
            row = await asyncio.to_thread(self.store.current)
        if row and row["status"] in ("pending", "done") and not row["notice"]:
            message = proposal_message(row) if row["status"] == "pending" else "Тест завершён\n" + row["report"]
            if await self.notify(html.escape(message)):
                await asyncio.to_thread(self.store.notified, row["id"], row["status"])
            return
        if now < self.retry_after:
            return
        eligible = await asyncio.to_thread(self.store.eligible, now)
        if eligible:
            self.retry_after = now + 3600
            profile = await self.request(client, eligible)
            await asyncio.to_thread(self.store.propose, profile, REASONS[profile], now)
            row = await asyncio.to_thread(self.store.current)
            if row["status"] == "pending" and not row["notice"]:
                if await self.notify(html.escape(proposal_message(row))):
                    await asyncio.to_thread(self.store.notified, row["id"], row["status"])

    async def status(self):
        row = await asyncio.to_thread(self.store.current)
        if row is None:
            return "PAPER-лаборатория: первого предложения пока нет."
        if row["status"] == "pending":
            return proposal_message(row)
        if row["status"] == "active":
            return await asyncio.to_thread(summary, self.db, row, int(time.time()))
        if row["status"] == "done":
            return "Тест завершён\n" + row["report"]
        return f"Эксперимент #{row['id']}: " + ("остановлен." if row["status"] == "stopped" else "срок одобрения истёк.")

    async def run(self):
        async with httpx.AsyncClient(headers={"Authorization": f"Bearer {self.key}"},
                                     timeout=10, trust_env=False, transport=self.transport) as client:
            while True:
                try:
                    await self.update(client, int(time.time()))
                except (httpx.HTTPError, TimeoutError, ValueError, KeyError, TypeError, IndexError, sqlite3.Error) as exc:
                    log.warning("Groq PAPER lab: %s", type(exc).__name__)
                await asyncio.sleep(INTERVAL)
