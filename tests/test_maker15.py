import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, maker15 as m
from app.bot import TelegramUI
from app.runtime import Runtime
from app.settings import Settings
from test_late15 import START, FEE, frame, setup


def snapshot(sec, ask=.56, size=20):
    data = frame(START+sec, ask)
    data["books"]["up"].update(asks=[(ask,10)],bids=[(ask-.01,size)])
    return data


def test_favorite_requires_both_observations_and_adverse_cost():
    first = snapshot(300)
    side, cost, supported = m.signal(START,first,snapshot(306),FEE)
    assert (side,supported) == ("up",1)
    assert cost == pytest.approx(.58+.05*.58*.42)
    assert m.signal(START,first,snapshot(306,size=19),FEE)[2] == 0
    assert m.signal(START,first,snapshot(306,.45),FEE) is None
    assert m.signal(START,snapshot(300,.67),snapshot(306,.67),FEE) is None
    assert m.signal(START,first,snapshot(306,.60),FEE) is None
    assert m.signal(START,first,snapshot(306),None) is None


@pytest.mark.parametrize("reason",["gap","missing","stale","thin","cross","nan","late"])
def test_guardrails(reason):
    first, after = snapshot(300), snapshot(306)
    if reason=="late":
        first, after = snapshot(306),snapshot(312)
    if reason=="gap":
        after = snapshot(313)
    if reason=="missing":
        after["books"]["down"]["bids"] = []
    if reason=="stale":
        after["books"]["down"]["stamp_ms"] -= 3000
    if reason=="thin":
        after["books"]["up"]["asks"] = [(.56,8.99)]
    if reason=="cross":
        first["books"]["down"]["bids"] = [(.65,90)]
    if reason=="nan":
        first["books"]["up"]["bids"] = [(.55,float("nan"))]
    assert m.signal(START,first,after,FEE) is None


def test_pair_counts_one_leg_and_never_credits_a_touch():
    quotes = m.top(snapshot(300))
    order = m.plan(quotes,quotes,FEE)
    touch = m.top(snapshot(310,.53))
    crossed = m.top(snapshot(315,.52))
    assert m.fills(order,[touch],True)[2] == {}
    one = m.fills(order,[crossed],True)[2]
    assert one == {"up":.53}
    result = m.Result()
    result.add(one,"down")
    assert result.net == pytest.approx(-4.77)
    assert result.single_net == result.net
    both = m.fills(order,[crossed,m.top(snapshot(330,.60))],True)[2]
    result.add(both,"down")
    assert result.double == 1 and result.traded == 2 and result.net < 0


def test_sampler_report_and_no_change_to_wallet(tmp_path,monkeypatch):
    main, research = setup(tmp_path,active=False)
    monkeypatch.setattr(config,"TOKEN","123:test-only")
    meta = {"official_threshold":100.,"fee":FEE,"source":"test","closed":False}
    research.get_meta = AsyncMock(return_value=meta)
    research.frame = AsyncMock(side_effect=[snapshot(300),snapshot(306)])
    monkeypatch.setattr("app.research15.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(m.time,"time",lambda:START+300)
    asyncio.run(research.sample(None,"BTC",START+300))
    research.save("BTC",START,START//60+5,meta,snapshot(300,.45),snapshot(306,.45))
    research.update_result("BTC",START,"down",START+920)
    assert "кандидатов без исхода 1" in m.report(research,START+919)
    monkeypatch.setattr(m.time,"time",lambda:START+921)
    async def report():
        ui = TelegramUI(main,Settings(main),Runtime())
        ui.research15 = research
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=="depth15_report")
            await fn(msg)
            output = msg.answer.await_args.args[0]
            assert output.count("ROI -100.00%") == 2
            assert "Перевес 2:1 · плюс 0/1" in output
        finally:
            await ui.bot.session.close()
    asyncio.run(report())
    assert main.state()["balance"] == 300
    with closing(research.connect()) as db,db:
        assert db.execute("SELECT COUNT(*) FROM late15").fetchone()[0] == 0
        assert db.execute("SELECT side FROM depth15").fetchall() == [("up",)]
        db.execute("DELETE FROM depth15")
    report = m.report(research)
    assert report.split("Архив до обновления")[1].count("ROI -100.00%") == 2
    assert "ROI" not in report.split("Архив до обновления")[0]
