import asyncio
import json
import time

import httpx
import pytest

from app.db import DB
from app.groq_review import MODEL, VERSION, GroqReviewer, decode, report


def body(decision="PASS_TO_PAPER", code="OK"):
    return {"choices": [{"message": {"content": json.dumps(
        {"decision": decision, "regime": "CALM", "reason_code": code, "reason_ru": "Данные согласованы."}
    )}}]}


def test_groq_checks_format_and_consistency():
    assert decode(body())[0] == "PASS_TO_PAPER"
    with pytest.raises(ValueError):
        decode(body("PASS_TO_PAPER", "BAD_DATA"))
    with pytest.raises(ValueError):
        decode(body("BUY", "OK"))


def test_stale_unknown_fee_and_rate_limit_do_not_issue_extra_calls(tmp_path):
    async def go():
        calls = []

        def handler(req):
            calls.append(req)
            return httpx.Response(429, headers={"Retry-After": "45"})

        worker = GroqReviewer(DB(tmp_path / "r.db", 300), "test")
        payload = {"market_fee_known": True, "quote_age_ms": 100}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            start, end = time.monotonic(), time.time() + 100
            assert (await worker.review(client, start, end, {**payload, "quote_age_ms": 2500}))[2] == "STALE_QUOTE"
            assert (await worker.review(client, start, end, {**payload, "market_fee_known": False}))[2] == "UNKNOWN_FEE"
            assert (await worker.review(client, start - 60, end, payload))[2] == "EXPIRED"
            assert (await worker.review(client, start, end, payload))[2] == "RATE_LIMIT"
            assert (await worker.review(client, start, end, payload))[2] == "BACKOFF"
        assert len(calls) == 1

    asyncio.run(go())


def test_groq_timeout_yields_no_decision(tmp_path, monkeypatch):
    async def go():
        async def handler(_):
            await asyncio.sleep(10)

        worker = GroqReviewer(DB(tmp_path / "r.db", 300), "test")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await worker.review(client, time.monotonic(), time.time() + 100,
                                         {"market_fee_known": True, "quote_age_ms": 100})
        assert result[:3] == ("UNAVAILABLE", "UNKNOWN", "TIMEOUT")

    monkeypatch.setattr("app.groq_review.TIMEOUT", 0.01)
    asyncio.run(go())


def test_groq_same_sample_report_ignores_unavailable_results(tmp_path):
    db = DB(tmp_path / "r.db", 300)
    for i, decision, shares in ((1, "PASS_TO_PAPER", 20), (2, "SKIP", 19), (3, "UNAVAILABLE", 21)):
        slug = f"btc-{i}"
        assert db.record_comparison(slug, "filtered", "BTC", i, "Up", shares, 10)
        db.settle_comparison(slug, "Up" if i != 2 else "Down")
        db.record_groq_review(slug, VERSION, MODEL, decision, "CALM", "TIMEOUT" if i == 3 else "OK",
                              "", i, 50)
    output = report(db.groq_review_rows(0, VERSION, MODEL), True, 0)
    assert "ответов 2/3" in output and "TIMEOUT: 1" in output
    assert "База на сигналах с ответом: 2 · ROI +0.0%" in output
    assert "После фильтра Groq: 1 · ROI +100.0%" in output
    assert db.state()["balance"] == 300
