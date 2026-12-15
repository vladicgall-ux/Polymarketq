import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import book15, config, late15 as late
from app.bot import TelegramUI
from app.runtime import Runtime
from app.settings import Settings
from test_late15 import FEE, START, frame, setup


def running(tmp_path, monkeypatch):
    main, research = setup(tmp_path, active=False)
    monkeypatch.setattr(late.time, "time_ns", lambda: (START-60)*10**9)
    research.late.toggle_timing(True)
    return main, research


def sample(research, monkeypatch, start=START, ask=.56, *, after_price=None, on_second=None):
    now = start+300
    meta = {"official_threshold":100.,"fee":FEE,"source":"test","closed":False}
    research.get_meta = AsyncMock(return_value=meta)
    books = [frame(now,ask),frame(now+6,after_price if after_price is not None else ask)]
    async def get_frame(*args):
        if len(books) == 1 and on_second:
            on_second()
        return books.pop(0)
    research.frame = get_frame
    monkeypatch.setattr("app.research15.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(late.time,"time",lambda:now)
    asyncio.run(research.sample(None,"BTC",now))


def test_book_forward_replay_telegram_and_restart(tmp_path, monkeypatch):
    main, research = running(tmp_path,monkeypatch)
    sample(research,monkeypatch)
    sample(research,monkeypatch)
    research.setup()
    with closing(research.connect()) as db:
        assert db.execute("SELECT cash FROM late15_cash WHERE model=5").fetchone() == (291.,)
        assert db.execute("SELECT qty FROM late15 WHERE model=5").fetchone() == db.execute(
            "SELECT qty FROM late15 WHERE model=3").fetchone()
        assert db.execute("SELECT count(*) FROM late15_book").fetchone()[0] == 1
    research.update_result("BTC",START,"up",START+910)
    research.late.settle(START+909)
    assert "открыто 1" in research.late.book_report(START+909)
    research.late.settle(START+910)
    research.late.settle(START+910)
    sample(research,monkeypatch,START+900,.41)
    research.update_result("BTC",START+900,"down",START+1801)
    research.late.settle(START+1801)
    now = START+1802
    output = research.late.book_report(now)
    assert "База с 5-й · побед 1 из 2" in output
    assert output.count("С фильтром · побед 1 из 1") == 2
    assert "Разница по тем же рынкам $+9.00" in output
    assert "стакан не подтвердил сторону 1" in output
    assert "Brier на 2 общих прогнозах · TWAP 0.471" in output
    assert "TWAP + стакан" in research.late.timing_report(now)
    with closing(research.connect()) as db:
        assert db.execute("SELECT cash FROM late15_cash WHERE model=5").fetchone()[0] == pytest.approx(
            291+9/(.58+.05*.58*.42))
    assert main.state()["balance"] == 300
    async def invoke():
        monkeypatch.setattr(config,"TOKEN","123:test-only")
        monkeypatch.setattr(late.time,"time",lambda:now)
        ui = TelegramUI(main,Settings(main),Runtime())
        ui.research15 = research
        msg = SimpleNamespace(answer=AsyncMock(),from_user=None)
        try:
            handler = next(h.callback for h in ui.dp.message.handlers
                           if h.callback.__name__=="late15_timing_handler")
            await handler(msg,SimpleNamespace(command="late15_book"))
            assert msg.answer.await_args.args[0] == output
            assert len(output) < 4096
        finally:
            await ui.bot.session.close()
    asyncio.run(invoke())


def test_calibration_precedes_confirmation_and_delayed_forecast_is_rejected(tmp_path,monkeypatch):
    _, research = running(tmp_path,monkeypatch)
    original = research.late.calibrate
    state = {"frozen":False}
    def calibrate(*args):
        state["frozen"] = True
        return original(*args)
    def confirm():
        assert state["frozen"]
        research.late.calibrate = lambda *a: .01
    research.late.calibrate = calibrate
    sample(research,monkeypatch,on_second=confirm)
    with closing(research.connect()) as db:
        assert db.execute("SELECT probability FROM late15 WHERE model=3").fetchone()[0] == pytest.approx(.97)
    research.late.calibrate = original
    prepare = research.late.prepare_timing
    def slow(*args):
        result = prepare(*args)
        monkeypatch.setattr(late.time,"time",lambda:START+1201.5)
        return result
    research.late.prepare_timing = slow
    sample(research,monkeypatch,START+900)
    with closing(research.connect()) as db:
        assert not db.execute("SELECT 1 FROM late15 WHERE start=?", (START+900,)).fetchone()
        assert db.execute("SELECT reason FROM late15_timing_checks WHERE start=?",
                          (START+900,)).fetchone()[0] == "не выдержана задержка"


def test_book_stop_during_confirmation(tmp_path,monkeypatch):
    _,research = running(tmp_path,monkeypatch)
    sample(research,monkeypatch,on_second=lambda:research.late.toggle_timing(False))
    with closing(research.connect()) as db:
        assert not db.execute("SELECT 1 FROM late15_book").fetchone()
        assert not db.execute("SELECT 1 FROM late15 WHERE model IN (3,5)").fetchone()


def test_book_archive_never_fills_missing_or_mismatched_confirmation(tmp_path,monkeypatch):
    _, research = running(tmp_path,monkeypatch)
    sample(research,monkeypatch)
    research.update_result("BTC",START,"down",START+902)
    research.late.settle(START+902)
    with closing(research.connect()) as db,db:
        db.execute("UPDATE late15 SET fill_ms=fill_ms+1 WHERE model=3")
    result = research.late.book_report(START+903)
    assert "Исключено без проверяемой пары 1" in result
    assert "ROI -100.00%" in result
    with closing(research.connect()) as db,db:
        db.execute("DELETE FROM snapshots")
    assert "Исключено без проверяемой пары 1" in research.late.book_report(START+903)


def test_second_book_cannot_inflate_forecast():
    a,b = frame(START+300,.56), frame(START+306,.57)
    p, why = book15.decision(a,b,"up",.80,.59,.60,.60,.05)
    assert why == "вход"
    assert book15.decision(a,frame(START+306,.48),"up",.80,.59,.51,.60,.05) == (
        p, "стакан не подтвердил сторону")
    assert book15.decision(a,b,"up",.70,.59,.60,.60,.05)[1] == "малый запас после расходов"
    assert book15.decision(a,b,"down",.90,.47,.46,.60,.05)[1] == "стакан не подтвердил сторону"
    a["books"]["down"]["bids"] = []
    assert book15.decision(a,b,"up",.80,.59,.60,.60,.05)[0] is None
