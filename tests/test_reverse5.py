import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, reverse5 as r
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def window(start_s, winner=None, known=None, *, size=30, ask=.42):
    start = start_s*1000
    def snap(t):
        return json.dumps({"vol5": ["normal", "up"], "up_asks": [[1.02-ask, 30]],
                           "down_asks": [[ask, size]], "fee_schedule": [.05, 1],
                           "book_seen_ms": {"up": start+t, "down": start+t}})
    return "BTC", start, {75000: snap(75000), 81000: snap(81000)}, winner, known


def test_reversal_requires_dollar_depth_and_cap():
    _, start, samples, *_ = window(r.START)
    trade, error = r.entry(start, samples)
    assert error is None and trade[0] == "down"
    assert trade[1] == pytest.approx(9/(.44+.05*.44*.56))
    _, _, shallow, *_ = window(r.START, size=9)
    assert r.entry(start, shallow)[1] == "на $9 не хватает глубины"
    _, _, expensive, *_ = window(r.START, ask=.68)
    assert r.entry(start, expensive)[0] is None


def test_forward_wallet_reserves_funds_until_known():
    s = r.START
    rows = [window(s-300, "down", s+1), window(s, "up", s+400),
            window(s+300, "down", s+601), window(s+600, "down", s+930)]
    cash, open_, closed, dd, skips, _ = r.portfolio(rows, s+395)
    assert cash == 291 and open_ and closed == []
    assert skips["предыдущая позиция не рассчитана"] == 1
    cash, open_, closed, dd, skips, _ = r.portfolio(rows, s+1000)
    assert open_ is None and len(closed) == 2 and dd == 9
    assert closed[0] == (False, -9.) and closed[1][0]
    assert cash == pytest.approx(300+sum(p for _, p in closed))


def test_telegram_route_is_read_only(tmp_path, monkeypatch):
    now = r.START+315
    db = DB(tmp_path / "test.db", 300)
    db.pause(True)
    monkeypatch.setattr(r.vol5, "_windows", lambda *a, **k: [window(r.START, "down", now)])
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr("time.time", lambda: now)
    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "btcreverse5_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    assert "Закрыто 1 · побед 1" in asyncio.run(simulate())
    assert db.state()["balance"] == 300 and db.state()["paused"] and not db.open_trades()
