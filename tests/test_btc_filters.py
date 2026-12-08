import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import btc_filters, config
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_oracle_learning import observation


def window(index, p, *, changed=True, stale=False, fallback=False, winner="Up"):
    result = []
    for n, seconds in enumerate((65, 71, 77)):
        row = observation(index, seconds)
        f = row["features"]
        row.update(p_up=p, winner=winner)
        f["spot"] = 101 + (n / 100 if changed else 0)
        f.update(up_asks=[[.30, 1000]], down_asks=[[.70, 1000]], slippage=.01)
        if not fallback:
            f["regime"] = "calm"
        if stale and n > 0:
            f["book_seen_ms"] = {"up": row["observed_ms"] - 3000, "down": row["observed_ms"] - 3000}
        result.append(row)
    return result


def test_controls_share_identical_market_cohort_but_vary_filters(tmp_path):
    db = DB(tmp_path / "paper.db", 300)
    db.pause(True)
    opts = Settings(db).all()
    _, fallback, results = btc_filters.compare(
        [window(0, .54), window(1, .65, changed=False, winner="Down"),
         window(2, .65), window(3, .65, stale=True, fallback=True)], opts)
    assert fallback == 1
    assert [r["signals"] for r in results] == [4, 3, 2, 1]
    assert [len(r["fills"]) for r in results] == [3, 2, 2, 1]
    assert results[0]["misses"]["нет свежего стакана"] == 1
    assert results[1]["fills"][0][1:] == (False, -10)
    assert db.state()["paused"]


def test_read_only_telegram_output_shows_pnl_and_coverage(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path / "paper.db", 300)
        db.pause(True)
        rows = window(0, .65)
        for i, row in enumerate(rows):
            db.log_market(row["slug"], "BTC", row["end_ts"], i, row["observed_ms"], row["p_up"], json.dumps(row["features"]))
        row = rows[0]
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
        monkeypatch.setattr(btc_filters.paper_learning.time, "time", lambda: row["known_ts"] + 1)
        ui = TelegramUI(db, Settings(db), Runtime())
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "btc_filter_report")
        msg = SimpleNamespace(answer=AsyncMock())
        path = tmp_path / "paper.db"
        before = path.read_bytes()
        try:
            await handler(msg)
            response = msg.answer.call_args.args[0]
            assert "1/288" in response and "1 сделок, 1 побед" in response
            assert "55% + подтверждение: 1/1" in response
            assert before == path.read_bytes() and db.state()["paused"]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())
