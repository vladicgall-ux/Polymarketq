import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, vol5 as v
from app.bot import TelegramUI
from app.db import DB
from app.engine import Engine
from app.feeds import PriceFeed
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy
from test_engine import EPOCH, FakeMD, Notes


def bars():
    return [{"t": EPOCH+i*60, "o": 100., "c": 100.1 if i % 2 == 0 else 99.9}
            for i in range(-59, 2)]


def test_only_completed_bars_and_contiguous_history():
    rows = bars()
    assert v.signal(rows, EPOCH) == ["normal", "up"]
    rows[-1]["c"] = 1
    assert v.signal(rows, EPOCH) == ["normal", "up"]
    assert v.signal(rows[:-1], EPOCH) is None
    for row in rows[-17:-2]:
        row["c"] = 100
    assert v.signal(rows, EPOCH) == ["calm", "up"]
    rows[-3]["c"] = 103
    assert v.signal(rows, EPOCH) == ["high", "up"]
    rows[3]["t"] += 60
    assert v.signal(rows, EPOCH) is None


def test_independent_execution_and_cost():
    assert v.select([75000, 79999, 80000, 85000]) == (75000, 80000)
    assert v.select([75000, 79999, 88000]) is None
    frame = (.60, 9, .42, 1)
    def enter(other, fee=(.05, 1)):
        return v.entries(["high", "up"], frame, other, fee)
    result = enter(frame)
    assert set(result) == {"Фаворит", "Импульс", "По режиму"}
    assert result["Импульс"][1] == pytest.approx(.62+.05*.62*.38)
    assert not enter((.60, 8, .42, 100))
    assert not enter((.63, 10, .39, 100))
    assert not enter(frame, None)
    for ask in (.19, .67):
        expensive = (ask, 9, 1.02-ask, 1)
        assert not v.entries(["high", "up"], expensive, expensive, (.05, 1))


@pytest.mark.parametrize("stamp", [9999, 12001, None])
def test_both_books_fresh_at_confirmation(stamp):
    payload = {"up_asks": [[.60, 20]], "down_asks": [[.41, 20]],
               "book_seen_ms": {"up": 12000, "down": stamp}}
    if stamp is None:
        del payload["book_seen_ms"]["down"]
        with pytest.raises(KeyError):
            v._frame(payload, 12000)
    else:
        assert not v._frame(payload, 12000)
    payload["book_seen_ms"]["down"] = 11000
    assert not v._frame(payload, 12000, 11500)


def test_engine_to_telegram_offline(tmp_path, monkeypatch):
    db = DB(tmp_path / "test.db", 300)
    db.pause(True)
    settings, rt = Settings(db), Runtime()
    settings.set("assets", "BTC")
    md = FakeMD()
    feed = PriceFeed(None, ttl=50)
    feed._cache["BTC"] = (EPOCH+75, bars(), True)
    source = "https://data.chain.link/streams/btc-usd-twap-60s-streams"
    meta = asyncio.run(md.event(f"btc-updown-5m-{EPOCH}"))
    md.event = AsyncMock(return_value=dict(meta, resolution_source=source, fee_schedule=(.05, 1)))
    eng = Engine(db, settings, md, feed, AdaptiveStrategy(), Notes(), rt)
    monkeypatch.setattr(config, "TOKEN", "123:test-only")

    async def go():
        for sec in (76, 82):
            monkeypatch.setattr("time.time", lambda: EPOCH+sec)
            md.book_seen_ms = lambda token: (EPOCH+sec)*1000
            await eng.step(EPOCH+sec)
        db.finalize_market_log(meta["slug"], EPOCH+300, EPOCH+320, "Up")
        assert "Импульс · нет расчётов · ждут 1" in v.report(db.path, EPOCH+319)
        monkeypatch.setattr("time.time", lambda: EPOCH+325)
        ui = TelegramUI(db, settings, rt)
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "vol5_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            output = msg.answer.await_args.args[0]
            assert "Обычная · 1/1" in output and "Разворот · 0/1" in output
            assert "ROI -100.00%" in output
            assert "Обычная с +3¢ вместо +2¢ · 1/1" in output
        finally:
            await ui.bot.session.close()
    asyncio.run(go())
    assert db.state()["balance"] == 300 and db.state()["paused"] and not db.open_trades()


def test_forward_excludes_history_and_pending_and_does_not_mix_candidates(tmp_path, monkeypatch):
    import json

    def rows():
        def sample(start, ms):
            return json.dumps({"vol5": ["normal", "down"],
                               "up_asks": [[.60, 10]], "down_asks": [[.42, 10]],
                               "book_seen_ms": {"up": start+ms, "down": start+ms},
                               "fee_schedule": [.05, 1]})
        for asset, delta, winner in (
            ("BTC", -300, "up"), ("BTC", 0, "up"), ("BTC", 300, "down"),
            ("ETH", 0, "up"), ("ETH", 300, None),
        ):
            start = (v.FORWARD_START + delta)*1000
            yield asset, start, {ms: sample(start, ms) for ms in (75000, 81000)}, winner

    db = DB(tmp_path / "test.db", 300)
    monkeypatch.setattr(v, "_windows", lambda *_: rows())
    output = v.report(db.path, v.FORWARD_START+900)
    history, forward = output.split("Новые окна")
    assert "Разворот · 2/3" in history
    assert "3/30 закрыто" in forward and "BTC 2/288 / ETH 2/288" in forward
    assert "BTC: 1/2" in forward and "без лучшей" in forward
    assert "ETH: 1/1" in forward and "ждут 1" in forward
    assert "сутки ещё идут" in forward
    assert db.state()["balance"] == 300 and not db.open_trades()
