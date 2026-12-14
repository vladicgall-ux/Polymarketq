import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import config, late15 as late
from app.bot import TelegramUI
from app.runtime import Runtime
from app.settings import Settings
from test_late15 import FEE, START, frame, setup


def eligible(research, monkeypatch, start, age):
    first, after = frame(start+age, .40), frame(start+age+6, .40)
    meta = {"official_threshold":100.,"fee":FEE,"source":"test","closed":False}
    research.get_meta = AsyncMock(return_value=meta)
    research.frame = AsyncMock(side_effect=[first,after])
    research.spot_tick = lambda a:(start+age,101.)
    monkeypatch.setattr("app.research15.asyncio.sleep", AsyncMock())
    monkeypatch.setattr("app.research15.time.time",lambda:start+age)
    asyncio.run(research.sample(None,"BTC",start+age))


def test_timing_forward_pairs_no_duplicate_or_legacy_change(tmp_path, monkeypatch):
    main, research = setup(tmp_path, active=False)
    monkeypatch.setattr(late.time, "time_ns", lambda:(START+60)*10**9)
    assert "включено" in research.late.toggle_timing(True)
    eligible(research,monkeypatch,START,300)  # Existing market at activation.
    start=START+900
    eligible(research,monkeypatch,start,300)
    eligible(research,monkeypatch,start,420)
    eligible(research,monkeypatch,start,480)  # No repeat debit.
    with closing(research.connect()) as db:
        assert db.execute("SELECT model,signal_ms FROM late15 ORDER BY model").fetchall() == [
            (3,(start+300)*1000),(4,(start+420)*1000)]
        assert db.execute("SELECT model,cash FROM late15_cash ORDER BY model").fetchall() == [
            (0,300),(1,300),(3,291),(4,291)]
    research.update_result("BTC",start,"up",start+900)
    research.late.settle(start+900)
    research.late.settle(start+900)
    report=research.late.timing_report(start+900)
    assert report.count("Закрыто 1, побед 1") == 2
    assert "Закрывшихся рынков с проверкой: 1" in report
    assert "входов до 7-й минуты: 1" in report
    assert main.state()["balance"] == 300
    assert "остановлены" in research.late.toggle_timing(False)
    eligible(research,monkeypatch,start+900,300)
    with closing(research.connect()) as db:
        assert db.execute("SELECT count(*) FROM late15").fetchone()[0] == 2


def test_timing_report_telegram_does_not_start_test(tmp_path, monkeypatch):
    main,research = setup(tmp_path, active=False)
    monkeypatch.setattr(config,"TOKEN","123:test-only")
    ui=TelegramUI(main,Settings(main),Runtime())
    ui.research15=research
    handler=next(h.callback for h in ui.dp.message.handlers
                 if h.callback.__name__=="late15_timing_handler")
    msg=SimpleNamespace(answer=AsyncMock(),from_user=None)
    asyncio.run(handler(msg,SimpleNamespace(command="late15_timing_start")))
    msg.answer.assert_not_awaited()
    asyncio.run(handler(msg,SimpleNamespace(command="late15_timing")))
    assert "Новые входы выключены" in msg.answer.call_args.args[0]
