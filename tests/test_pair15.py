import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, pair15, research15
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def frame(ms=1850000, up=.46, down=.48, *, depth=20, bid=.30):
    return {"received_ms": ms, "books": {
        side: {"stamp_ms": ms - 100, "asks": [(ask, depth)], "bids": [(bid, depth)] if bid else []}
        for side, ask in (("up", up), ("down", down))}}


def evaluate(first, after=None, fee=(.05, 1)):
    return pair15.evaluate(1800, dict(fee=fee, first=first, after=after))


def test_fees_erase_competitor_example_and_unknown_fee_excludes_snapshot():
    assert evaluate(frame(up=.54, down=.44))[:4] == (0., 0., False, False)
    volume, net, signal, *_ = evaluate(frame(up=.54, down=.44), fee=(0, 1))
    assert (volume, net) == pytest.approx((20, .35))
    assert signal
    assert evaluate(frame(), fee=None) is None


def test_depth_matches_unequal_sizes_and_accounts_for_multiple_levels_and_fixed_reserve():
    before = frame(up=.40, down=.50, depth=2)
    before["books"]["up"]["asks"] += [(.43, 3), (.52, 50)]
    before["books"]["down"]["asks"] += [(.54, 50)]
    volume, net, signal, *_ = evaluate(before, fee=(0, 1))
    assert (volume, net) == pytest.approx((5, .24))
    assert not signal
    assert pair15.positive_depth([(.49, 1)], [(.49, 1)]) == (0, 0)


def test_delayed_profit_and_single_side_unwind_use_after_bids_and_both_fees():
    before = frame(up=.40, down=.48)
    valid = frame(1855200, up=.42, down=.48)
    assert evaluate(before, valid)[2:] == (True, True, True, {})
    delayed = frame(1855200, up=.75, down=.80)
    delayed["books"]["down"]["bids"] = []
    vol, net, signal, seen, persisted, risk = evaluate(before, delayed)
    assert (signal, seen, persisted) == (True, True, False)
    assert risk["up"] == pytest.approx(9 * ((.30 - .05 * .30 * .70) - (.40 + .05 * .40 * .60)) - .05)
    assert risk["down"] is None


def test_lag_and_freshness_gates():
    assert evaluate(frame(), frame(1854999))[2:] == (True, False, False, {})
    stale = frame(1855000)
    stale["books"]["up"]["stamp_ms"] = 1852000
    assert evaluate(frame(), stale)[2:] == (True, False, False, {})
    first = frame()
    first["books"]["down"]["stamp_ms"] = 1847000
    assert evaluate(first) is None


def test_report_reads_existing_journal_without_outcomes_or_writes(tmp_path):
    main = tmp_path / "main.sqlite3"
    store = research15.Research15(main)
    assert "пока недоступен" in pair15.report(store.path, now=1900)
    assert not store.path.exists()
    store.setup()
    meta = {"fee": (.05, 1), "source": "test"}
    store.save("BTC", 1800, 31, meta, frame(), frame(1855200))
    store.save("BTC", 1800, 32, meta, frame(1910000), None)
    store.save("ETH", 1800, 31, meta, frame(up=.54, down=.44), frame(1855200))
    before = store.path.read_bytes()
    result = pair15.report(store.path, now=2000)
    assert "BTC · пригодных исходных замеров 2/2; с повторным стаканом 1" in result
    assert "2 замеров, 1 рынков" in result
    assert "сигналов 2; проверено ≥5 с: 1; ещё выгодно 1" in result
    assert "ETH · пригодных исходных замеров 1/1" in result
    assert "0 замеров, 0 рынков" in result
    assert store.path.read_bytes() == before
    assert not main.exists()


def test_telegram_command_routes_to_read_only_report(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path / "main.sqlite3", 300)
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.research15 = research15.Research15(db.path)
        ui.research15.setup()
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "paper15arb_report")
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            await handler(msg)
            assert "парный арбитраж 15 минут · PAPER" in msg.answer.call_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())
