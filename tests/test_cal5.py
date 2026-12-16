import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import cal5 as c, config
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def samples(start, ask=.53):
    def snap(t, up):
        return json.dumps({"vol5": ["normal", "up"], "up_asks": [[up, 10]],
                           "down_asks": [[1.02-up, 10]], "fee_schedule": [.05, 1],
                           "book_seen_ms": {side: start+t for side in c.vol5.SIDES}})
    return {75000: snap(75000, .53), 81000: snap(81000, ask)}


def test_shrinkage_and_same_forecast_after_costs():
    start = c.START*1000
    data = samples(start)
    signal = c.inputs(data, start)
    assert c.calibrated(.52, (24, 12)) is None
    assert c.calibrated(.52, (25, 12)) == pytest.approx(.76)
    assert c.execute(data, start, signal, .58)[0] is None
    assert c.execute(data, start, signal, .64)[0][0] == "up"
    data = samples(start, ask=.56)
    assert c.execute(data, start, signal, .64)[0] is None
    del data[81000]
    assert c.execute(data, start, signal, .64)[1] == "нет повторного снимка"


def test_cutoff_age_and_telegram_paper_only(tmp_path, monkeypatch):
    now = c.START+900
    db = DB(tmp_path / "test.db", 300)
    db.pause(True)
    calls = []

    def journal(conn, asof, *, since, until):
        calls.append((asof, since, until))
        if asof == c.START:
            for i in range(25):
                start = (c.START-(i+1)*300)*1000
                yield "BTC", start, samples(start), "up"
            # An outcome learned later is unavailable at the training cutoff.
            start = (c.START-7800)*1000
            yield "ETH", start, samples(start), None
        else:
            for asset, delta, winner in (("BTC", 0, "up"), ("BTC", 300, "down"), ("ETH", 0, "up")):
                start = (c.START+delta)*1000
                yield asset, start, samples(start), winner
    monkeypatch.setattr(c.vol5, "_windows", journal)
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr("time.time", lambda: now)
    assert "ещё не начались" in c.report(db.path, c.START-1)

    async def report():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "cal5_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()

    output = asyncio.run(report())
    assert calls == [(c.START, c.START-c.TRAIN+300, c.START+1),
                     (now, c.START+300, c.START+c.DAY+1)]
    assert "BTC · обучение 25 · закрытых пар прогнозов 2" in output
    assert "ETH · обучение 0" in output
    assert "1/2" in output and "без лучшей $-5.06" in output and "2/30" in output
    assert db.state()["balance"] == 300 and db.state()["paused"] and not db.open_trades()
