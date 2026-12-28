import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal

import pytest
from aiogram.types import Message, Update

from app import config
from app.bot import COMMANDS, TelegramUI
from app.main import Runtime
from app.order_preview import Book, Checks, Intent, PreviewSession, Snapshot, self_check

START = 1800000000000
NOW = START + 81000
SLUG = "eth-updown-15m-1800000000"
REQUEST = Intent("candidate", SLUG, "down", "22", START + 75000, 5, 70)
UP = Book("21", NOW, NOW, ((.49, 5),), ((.48, 5),))
DOWN = Book("22", NOW, NOW, ((.52, 2), (.51, 3)), ((.50, 5),))
FRAME = Snapshot(SLUG, UP, DOWN, .01, 5, (.07, 1), True)
CHECKS = Checks(False, False, True, NOW)


def session(budget=1000, cap=500):
    return PreviewSession("candidate", budget_cents=budget, order_cap_cents=cap)


def run(signal=REQUEST, frame=FRAME, checks=CHECKS, now=NOW, router=None):
    return (router or session()).preview(signal, frame, checks, now_ms=now)


def test_multi_level_worst_case_and_rounding():
    result = run()
    assert result.reason == "simulated" and result.intent == REQUEST
    assert result.limit == Decimal(".54") and result.reserved_cents == 279
    assert run(router=session(cap=278)).reason == "order_cap"
    assert run(router=session(budget=278)).reason == "budget"
    assert run(replace(REQUEST, max_cents=55)).reason == "price_cap"
    assert run(replace(REQUEST, max_cents=56)).reason == "simulated"


@pytest.mark.parametrize("change,reason", [
    ({"strategy": "not_selected"}, "strategy"), ({"side": "up"}, "token"),
    ({"side": "sell"}, "token"), ({"token": "21"}, "token"),
    ({"slug": "btc-updown-15m-1800000000"}, "market"),
    ({"signal_ms": NOW-4999}, "timing"), ({"signal_ms": NOW-12001}, "timing"),
    ({"signal_ms": NOW+1}, "window"), ({"signal_ms": START-1}, "window"),
    ({"max_cents": 71}, "intent"), ({"shares": True}, "intent"),
    ({"shares": 4}, "market_rules"), ({"shares": 6}, "depth"),
])
def test_bad_request(change, reason):
    assert run(replace(REQUEST, **change)).reason == reason


@pytest.mark.parametrize("change,reason", [
    ({"paused": True}, "pause"), ({"paused": 0}, "pause"),
    ({"risk_ok": None}, "risk"), ({"risk_ok": 1}, "risk"),
    ({"blocked": True}, "geoblock"), ({"blocked": None}, "geo_unknown"),
    ({"blocked": 0}, "geo_unknown"), ({"blocked": "false"}, "geo_unknown"),
    ({"checked_ms": NOW+1}, "stale_checks"), ({"checked_ms": NOW-1001}, "stale_checks"),
])
def test_rejected_check_cannot_reserve(change, reason):
    router = session(budget=279)
    assert run(checks=replace(CHECKS, **change), router=router).reason == reason
    assert run(router=router).reason == "simulated"


@pytest.mark.parametrize("field", ["bid_ms", "ask_ms"])
@pytest.mark.parametrize("side", ["up", "down"])
@pytest.mark.parametrize("age", [-1, 1001, 2001])
def test_both_books_after_delay(field, side, age):
    changed = replace(getattr(FRAME, side), **{field: NOW-age})
    assert run(frame=replace(FRAME, **{side: changed})).reason == "book"


@pytest.mark.parametrize("frame,reason", [
    (replace(FRAME, up=replace(UP, token="22")), "token"),
    (replace(FRAME, tradable=None), "market"),
    (replace(FRAME, tick=.03), "market_rules"),
    (replace(FRAME, min_shares=float("nan")), "market_rules"),
    (replace(FRAME, fee_schedule=None), "fee_unknown"),
    (replace(FRAME, fee_schedule=(float("nan"), 1)), "fee_unknown"),
    (replace(FRAME, fee_schedule=(.07, 2)), "fee_unknown"),
    (replace(FRAME, down=replace(DOWN, asks=((.51, 4), (.51, 2)))), "book"),
    (replace(FRAME, down=replace(DOWN, bids=())), "book"),
    (replace(FRAME, up=replace(UP, bids=((.49, 1),))), "book"),
    (replace(FRAME, up=replace(UP, bids=((.481, 1),))), "book"),
    (replace(FRAME, down=replace(DOWN, asks=((.51, float("inf")),))), "book"),
    (replace(FRAME, down=replace(DOWN, asks=((.51, 4), (.68, 1)))), "price_cap"),
    (replace(FRAME, down=replace(DOWN, asks=((.19, 5),), bids=((.18, 1),))), "price_floor"),
])
def test_market_rejections(frame, reason):
    assert run(frame=frame).reason == reason


def test_ceiling_includes_fee_and_tick():
    frame = replace(FRAME, down=replace(DOWN, asks=((.68, 5),)))
    assert run(frame=frame).reason == "price_cap"
    exact = run(frame=replace(frame, fee_schedule=(0, 1)))
    assert exact.limit == Decimal(".70") and exact.reserved_cents == 350
    coarse = replace(FRAME, tick=.1, up=Book("21", NOW, NOW, ((.4, 5),), ((.3, 5),)),
                     down=Book("22", NOW, NOW, ((.6, 5),), ((.5, 5),)))
    assert run(frame=coarse).reason == "price_cap"


def test_duplicate_including_opposite_and_competing_budget():
    router = session(budget=500)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: run(router=router).reason, range(16)))
    assert results.count("simulated") == 1 and results.count("duplicate") == 15
    assert run(replace(REQUEST, side="up", token="21"), router=router).reason == "duplicate"
    other = SLUG.replace("eth", "btc")
    assert run(replace(REQUEST, slug=other), replace(FRAME, slug=other), router=router).reason == "budget"


def test_private_owner_command_and_no_live_mode(monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "123456:test-only")
    monkeypatch.setattr(config, "ADMIN_ID", 123)
    replies = []

    async def answer(self, text, **kwargs):
        replies.append(text)

    monkeypatch.setattr(Message, "answer", answer)

    async def dispatch():
        ui = TelegramUI(None, None, Runtime())
        try:
            for uid, chat, bot in [(456, "private", False), (123, "group", False),
                                   (123, "private", True), (123, "private", False)]:
                msg = {"date": 1, "message_id": 1, "text": "/ordercheck", "chat": {"type": chat, "id": uid},
                       "from": {"id": uid, "is_bot": bot, "first_name": "Test"}}
                await ui.dp.feed_update(ui.bot, Update.model_validate({"update_id": 1, "message": msg}))
        finally:
            await ui.bot.session.close()

    asyncio.run(dispatch())
    assert replies == [self_check()] and "9 из 9" in replies[0] and "PAPER" in replies[0]
    assert len(COMMANDS) <= 100 and "ordercheck" in dict(COMMANDS)
    monkeypatch.setattr(config, "MODE", "live")
    with pytest.raises(RuntimeError, match="TRADING_MODE=paper"):
        config.validate()
