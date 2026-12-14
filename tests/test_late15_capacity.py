import sqlite3

from app import late15_capacity as c, research15 as r

START = 1800000000
FEE = (.05, 1)


def frame(sec, up=.55, down=.46, qty=100):
    return {"received_ms": sec*1000,
            "books": {side: {"stamp_ms": sec*1000, "asks": [(p,qty)],"bids":[(p-.01,90)]}
                      for side,p in (("up",up),("down",down))}}


def test_paired_capacity_counts_unique_markets_and_no_writes(tmp_path):
    research = r.Research15(tmp_path/"main.db")
    research.setup()
    for offset in (300, 360, 420, 480):
        research.save("BTC", START, (START+offset)//60, {"source":"x","fee":FEE},
                      frame(START+offset),frame(START+offset+6))
    research.save("ETH", START, (START+300)//60, {"source":"x","fee":FEE},
                  frame(START+300),frame(START+306))
    research.save("BTC", START, (START+600)//60, {"source":"x","fee":FEE},
                  frame(START+600),frame(START+603))
    research.save("BTC", START+900, (START+1200)//60, {"source":"x","fee":FEE},
                  frame(START+1200),frame(START+1206))
    report = c.report(research.path,START+900)
    assert "5–6 мин: BTC 1/1, ETH 1/1" in report
    assert "7–9 мин: BTC 1/1, ETH 0/0" in report
    assert "10–12 мин: BTC 0/1, ETH 0/0" in report
    assert "нет свежей пары или комиссии: 1" in report
    assert "Дополнительно на 5–6-й: 1" in report
    with sqlite3.connect(research.path) as db:
        assert db.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0] == 7


def test_separate_price_and_depth_causes():
    assert c.quote(frame(START,.19), "up", FEE) == (None,"below")
    assert c.quote(frame(START,.68), "up", FEE) == (None,"above")
    assert c.quote(frame(START,.50,qty=1), "up", FEE) == (None,"depth")
    assert c.quote(frame(START,.50), "up", FEE)[0] is not None


def test_missing_db_is_not_created(tmp_path):
    path = tmp_path/"missing.db"
    assert "недоступен" in c.report(path, START)
    assert not path.exists()


def test_telegram_report_command_reads_existing_journal(tmp_path, monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from app import config
    from app.bot import TelegramUI
    from app.db import DB
    from app.runtime import Runtime
    from app.settings import Settings

    db = DB(tmp_path/"main.db",300)
    research = r.Research15(db.path)
    research.setup()
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    ui = TelegramUI(db, Settings(db), Runtime())
    ui.research15 = research
    handler = next(h.callback for h in ui.dp.message.handlers
                   if h.callback.__name__ == "late15_capacity_report")
    message = SimpleNamespace(answer=AsyncMock())
    asyncio.run(handler(message))
    message.answer.assert_awaited_once()
    assert "Дополнительно на 5–6-й: 0" in message.answer.call_args.args[0]
    assert db.state()["balance"] == 300
