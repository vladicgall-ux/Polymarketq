"""Optional, read-only Groq opinion on the filtered PAPER experiment."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time

import httpx

from statistics import median

from .execution import simulate_buy

log = logging.getLogger("groq_review")
URL = "https://api.groq.com/openai/v1/chat/completions"
MODEL = "openai/gpt-oss-20b"
VERSION = "paper-v3"
LEGACY_VERSIONS = ("paper-v1", "paper-v2")
REPRICE_SECONDS = 1.0
EPS = 1e-9
TIMEOUT = 4
MAX_QUOTE_AGE_MS = 2000
MAX_QUEUE_AGE = 5

PROMPT = """Роль: профессиональный трейдер и риск-аналитик Gallyam AI PolyMarket, только PAPER.
Проверяй уже сформированный сигнал по входному JSON. Не открывай сделки, не меняй сторону,
ставку, пороги или паузу. Не придумывай новости, цены, исходы и вероятности.
p_model — оценка выбранной стороны, а не наблюдаемый факт. break_even — цена безубыточности
с учётом комиссии, проскальзывания и глубины. edge_after_costs = p_model − break_even,
а expected_roi_model = p_model / break_even − 1. Не вычитай комиссию повторно.
Сначала проверь качество данных, возраст котировки, глубину, время до закрытия, источник цены
и целевые пороги. Если обязательных данных не хватает — SKIP/BAD_DATA, если нарушен порог —
SKIP/BELOW_THRESHOLD. Порог включительный: равенство допускается. Сравнивай полные числа,
не округляй перед проверкой. LOW_DEPTH и STALE_QUOTE используй только по данным.
Для неопределённости оцени волатильность, расстояние до открытия и источник цены. Не приписывай
споту точность Chainlink. Объясняй конкретный риск значениями из JSON, а не общими фразами.
Если данных достаточно, пороги выполнены и нет конкретной причины отказа, верни PASS_TO_PAPER/OK.
Не пропускай качественный сигнал просто ради осторожности, но не стремись к квоте по входам.
Не выдавай положительный расчётный ROI за гарантию прибыли. Верни только JSON по схеме."""


ENUMS = {
    "decision": ("SKIP", "PASS_TO_PAPER"),
    "regime": ("CALM", "TRENDING", "VOLATILE", "UNKNOWN"),
    "reason_code": ("BAD_DATA", "STALE_QUOTE", "LOW_DEPTH", "BELOW_THRESHOLD", "UNRELIABLE_SIGNAL", "OK"),
}
SCHEMA = {
    "type": "json_schema",
    "json_schema": {
        "name": "paper_signal_review", "strict": True,
        "schema": {
            "type": "object", "additionalProperties": False,
            "properties": {**{k: {"type": "string", "enum": list(v)} for k, v in ENUMS.items()},
                           "reason_ru": {"type": "string"}},
            "required": [*ENUMS, "reason_ru"],
        },
    },
}


def decode(body):
    review = json.loads(body["choices"][0]["message"]["content"])
    if not isinstance(review, dict) or set(review) != {*ENUMS, "reason_ru"}:
        raise ValueError("Invalid response shape")
    if any(review[k] not in allowed for k, allowed in ENUMS.items()):
        raise ValueError("Invalid response value")
    if (review["decision"] == "PASS_TO_PAPER") != (review["reason_code"] == "OK"):
        raise ValueError("Inconsistent response")
    reason = review["reason_ru"]
    if not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 280:
        raise ValueError("Invalid response reason")
    return review["decision"], review["regime"], review["reason_code"], " ".join(reason.split())


def threshold_conflict(result, payload):
    if result[2] != "BELOW_THRESHOLD":
        return False
    limits = payload["thresholds"]
    return (payload["p_model"] + EPS >= limits["min_probability"]
            and payload["edge_after_costs"] + EPS >= limits["min_edge"]
            and payload["seconds_left"] + EPS >= limits["min_seconds_left"])


async def reprice(frame, payload, local, end_ts, after):
    """First fresh WS book after the answer; no extra network calls."""
    deadline = after + REPRICE_SECONDS
    min_left = payload["thresholds"]["min_seconds_left"]
    while time.monotonic() <= deadline:
        if end_ts - time.time() < min_left:
            return "TOO_LATE", None, None
        quote = frame(payload["asset"]).get(local["token"]) if frame else None
        if quote is not None and after < quote[0] <= min(time.monotonic(), deadline):
            fill = simulate_buy(quote[1], local["stake"], 0, local["slippage"], local["fee_schedule"])
            if not fill:
                return "LOW_DEPTH", None, None
            if (not local["min_price"] <= fill["entry"] <= local["max_price"]
                    or payload["p_model"] - fill["break_even"] + EPS < payload["thresholds"]["min_edge"]):
                return "NO_EDGE_OR_PRICE", fill["entry"], None
            return "FILLED", fill["entry"], fill["shares"]
        if not frame:
            break
        await asyncio.sleep(.025)
    return "NO_FRESH_BOOK", None, None


class GroqReviewer:
    def __init__(self, db, key, *, transport=None, frame=None):
        self.db = db
        self.key = key
        self.transport = transport
        self.frame = frame
        self.queue = asyncio.Queue(maxsize=12)
        self.dropped = 0
        self.retry_after = 0.0

    def observe(self, payload, end_ts, *, local=None):
        try:
            self.queue.put_nowait((time.monotonic(), end_ts, payload, local))
        except asyncio.QueueFull:
            self.dropped += 1

    async def run(self):
        async with httpx.AsyncClient(
            headers={"Authorization": f"Bearer {self.key}"},
            timeout=TIMEOUT, transport=self.transport, trust_env=False,
            follow_redirects=False,
        ) as client:
            while True:
                queued, end_ts, payload, local = await self.queue.get()
                started = time.monotonic()
                result = await self.review(client, queued, end_ts, payload)
                after = time.monotonic()
                conflict = result[0] != "UNAVAILABLE" and threshold_conflict(result, payload)
                price_result = ("NO_REVIEW", None, None)
                if local is not None and result[0] != "UNAVAILABLE" and not conflict:
                    price_result = await reprice(self.frame, payload, local, end_ts, after)
                try:
                    await asyncio.to_thread(self.db.record_groq_review, payload["market_id"], VERSION,
                                            MODEL, *result, int(time.time()), round((after - started) * 1000),
                                            replay=(json.dumps(payload, allow_nan=False), int(conflict),
                                                    round((after - queued) * 1000),
                                                    local["entry"] if local else None, *price_result))
                except Exception:
                    # No payloads, response bodies, or headers in logs.
                    log.warning("Не удалось записать результат Groq в SQLite")

    async def review(self, client, queued, end_ts, payload):
        def unavailable(code):
            return "UNAVAILABLE", "UNKNOWN", code, ""

        if end_ts <= time.time() or time.monotonic() - queued > MAX_QUEUE_AGE:
            return unavailable("EXPIRED")
        if not payload["market_fee_known"]:
            return unavailable("UNKNOWN_FEE")
        age = payload["quote_age_ms"]
        if age is None or not 0 <= age <= MAX_QUOTE_AGE_MS:
            return unavailable("STALE_QUOTE")
        if time.monotonic() < self.retry_after:
            return unavailable("BACKOFF")
        try:
            async with asyncio.timeout(TIMEOUT):
                response = await client.post(URL, json={
                    "model": MODEL, "reasoning_effort": "low", "max_completion_tokens": 768,
                    "response_format": SCHEMA,
                    "messages": [{"role": "system", "content": PROMPT},
                                 {"role": "user", "content": json.dumps(payload, allow_nan=False)}],
                })
            if response.status_code in (401, 403, 429):
                wait = 300 if response.status_code in (401, 403) else 60
                if response.status_code == 429:
                    header = response.headers.get("retry-after", "")
                    if header.isdecimal() and len(header) <= 6:
                        wait = max(1, int(header))
                self.retry_after = time.monotonic() + wait
                return unavailable("RATE_LIMIT" if response.status_code == 429 else "AUTH")
            if response.status_code != 200:
                return unavailable("HTTP_ERROR")
            result = decode(response.json())
            return result if time.time() < end_ts else unavailable("EXPIRED")
        except (TimeoutError, httpx.TimeoutException):
            return unavailable("TIMEOUT")
        except httpx.HTTPError:
            return unavailable("NETWORK")
        except (ValueError, KeyError, IndexError, TypeError):
            return unavailable("INVALID_RESPONSE")


def report(rows, active, dropped, *, legacy_count=0):
    status = "наблюдение включено" if active else "выключено (GROQ_SHADOW=1 + ключ)"
    lines = [f"Groq · PAPER · {status}", f"Модель: {MODEL} · {VERSION}",
             f"За 7 дней: {len(rows)} записей; очередь переполнена: {dropped} с запуска."]
    if legacy_count:
        lines.append(f"История предыдущих версий сохранена: {legacy_count} записей.")
    if not rows:
        return "\n".join(lines + ["Пока нет проверенных сигналов. Сбор работает и на паузе PAPER."])
    for asset in sorted({r["asset"] for r in rows}):
        group = [r for r in rows if r["asset"] == asset]
        reviewed = [r for r in group if r["decision"] != "UNAVAILABLE"]
        conflicts = sum(r["conflict"] or 0 for r in reviewed)
        verified = [r for r in reviewed if not r["conflict"]]
        closed = [r for r in verified if r["pnl"] is not None and r["reprice_status"] == "FILLED"]
        kept = [r for r in closed if r["decision"] == "PASS_TO_PAPER"]
        delays = sorted(r["total_ms"] for r in reviewed if r["total_ms"] is not None)
        reprice_counts = {}
        for r in verified:
            code = r["reprice_status"]
            if code and code != "FILLED":
                reprice_counts[code] = reprice_counts.get(code, 0) + 1
        unavailable = {}
        for r in group:
            if r["decision"] == "UNAVAILABLE":
                code = r["reason_code"]
                unavailable[code] = unavailable.get(code, 0) + 1
        lines.append(f"\n{asset}: ответов {len(reviewed)}/{len(group)} · спорных порогов: {conflicts} · "
                     f"с повторной ценой и исходом: {len(closed)}.")
        if delays:
            lines.append(f"Сигнал → ответ: медиана {median(delays):.0f} мс, "
                         f"95% до {delays[math.ceil(.95 * len(delays))-1]} мс.")
        changes = [r["replay_entry"] - r["input_entry"] for r in closed
                   if r["replay_entry"] is not None and r["input_entry"] is not None]
        if changes:
            lines.append(f"Изменение цены входа: медиана {100 * median(changes):+.2f}¢.")
        if reprice_counts:
            lines.append("Без исполнения после ответа: " +
                         ", ".join(f"{code}: {n}" for code, n in sorted(reprice_counts.items())))
        if unavailable:
            lines.append("Без оценки: " + ", ".join(f"{code}: {n}" for code, n in sorted(unavailable.items())))
        for label, sample, delayed in (("Исходная цена", closed, False),
                                       ("После задержки, без фильтра", closed, True),
                                       ("После задержки, с Groq", kept, True)):
            total = peak = drawdown = stake = 0.0
            for r in sample:
                stake += r["stake"]
                total += ((r["replay_shares"] if r["won"] else 0) - r["stake"]) if delayed else r["pnl"]
                peak = max(peak, total)
                drawdown = max(drawdown, peak - total)
            metric = f" · ROI {total/stake:+.1%} · P/L ${total:+.2f} · просадка ${drawdown:.2f}" if stake else ""
            lines.append(f"{label}: {len(sample)}{metric}")
    latest = next((r for r in reversed(rows) if r["decision"] != "UNAVAILABLE"), None)
    if latest:
        flag = " · противоречит порогу Python" if latest["conflict"] else ""
        lines.append(f"\nПоследний ответ ({latest['asset']}, {latest['decision']}{flag}): {latest['reason']}")
    lines.append("Одинаковые рынки для базы и задержки; Groq оставляет подмножество. "
                 "Ставка $10, не симуляция портфеля. На сделки не влияет.")
    return "\n".join(lines)
