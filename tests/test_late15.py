import asyncio
import math
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, edge, late15 as late, research15 as r, unified15 as u
from app.bot import TelegramUI
from app.chainlink_feed import ChainlinkFeed
from app.db import DB
from app.engine import Engine
from app.execution import PAPER_BAND, simulate_buy
from app.feeds import BinanceCandles
from app.runtime import Runtime
from app.settings import Settings

START = 1800000000
FEE = (.05, 1)


def frame(sec, ask=.55):
    return {"received_ms": sec*1000,
            "reference_spot": {"source":"Binance aggTrade","ts":sec-.2,"price":101.},
            "books": {side: {"stamp_ms":sec*1000-100,"asks":[(p,100)],"bids":[(p-.01,90)]}
                      for side,p in (("up",ask),("down",1.01-ask))}}


def test_wallet_price_limits_and_fee_tail(tmp_path, monkeypatch):
    db = DB(tmp_path/"main.db",300)
    monkeypatch.setenv("MAX_PRICE", ".90")
    monkeypatch.setenv("MIN_PRICE", ".10")
    cfg = Settings(db).all()
    assert (cfg["min_price"],cfg["max_price"]) == PAPER_BAND
    with pytest.raises(ValueError):
        Settings(db).set("max_price",".71")
    for p in (.20,.68):
        assert simulate_buy([(p,100)],9,0,.02,(0,1),band=PAPER_BAND)
    assert not simulate_buy([(.19,100)],9,0,.02,FEE,band=PAPER_BAND)
    assert not simulate_buy([(.68,100)],9,1,.02,None,band=PAPER_BAND)
    levels = [(.40,20),(.67,40)]
    assert simulate_buy(levels,9,0,.02,FEE)["break_even"] < .70
    assert not simulate_buy(levels,9,0,.02,FEE,band=PAPER_BAND)
    features = {"up_asks":levels,"spot_guard":False,"fee_schedule":FEE}
    assert not edge.fill({"features":features},"up",.02,stake=9,band=PAPER_BAND)
    first, after = frame(START+600), frame(START+606)
    after["books"]["up"]["asks"] = levels
    payload = {"fee":FEE,"first":first,"after":after}
    choice,_ = u.decide(START,payload,.95,9,band=PAPER_BAND)
    assert choice and not u.confirm(START,payload,choice,9,first["received_ms"],band=PAPER_BAND)[0]
    cfg.update(stake_percent=3,slippage=.02,fee_schedule=FEE,max_price=.90)
    engine = SimpleNamespace(rt=Runtime(),db=db)
    asyncio.run(Engine.open_paper(engine,{},"BTC",None,levels,0,0,0,cfg))
    assert "20–70" in engine.rt.skip["BTC"] and db.state()["balance"] == 300


def test_bounded_flow_and_twap(monkeypatch):
    monkeypatch.setattr(r.time,"time",lambda:START+100)
    stream = BinanceCandles()
    for i in range(101):
        trade = {"data":{"e":"aggTrade","s":"BTCUSDT","T":(START+i)*1000,
                         "p":str(100+i),"q":"2","a":i,"m":False}}
        stream.ingest_trade(trade)
        stream.ingest_trade(trade)
    assert len(stream._flow["BTC"]) == 16
    assert stream.pressure("BTC",START+100)[1] == 1
    assert stream.pressure("BTC",START+103) is None
    stream._clear_trades()
    assert not stream.pressure("BTC",START+100)
    twap = ChainlinkFeed({}, "test", twap=True, include_btc=True)
    assert len(twap.subscription()["subscriptions"]) == 2
    twap.ingest({"channel":"price.crypto.twap","payload":{"symbol":"btcusd",
                 "source":"chainlink","window_seconds":60,"timestamp":START*1000,"value":100}})
    assert twap.research_snapshot("BTC",START,START)["decision"] == (START,100)


def setup(tmp_path, *, active=True):
    db = DB(tmp_path/"main.db",300)
    research = r.Research15(db.path,twap_tick=lambda a,s,t: {"decision":(t-.1,101.)})
    research.late = late.Late15(research, lambda a,t:(.001,.3), lambda a,t:1e-9)
    research.setup()
    if active:
        assert "включён" in research.late.toggle(True)
    return db, research


def sample(research, monkeypatch, *, start=START, asset="BTC", ask=.55, mutate=None):
    first, after = frame(start+600,ask),frame(start+606,ask)
    if mutate:
        mutate(first,after)
    meta = {"official_threshold":100.,"fee":FEE,"source":"test","closed":False}
    research.get_meta = AsyncMock(return_value=meta)
    research.frame = AsyncMock(side_effect=[first,after])
    research.spot_tick = lambda a:(start+600,101.)
    monkeypatch.setattr(r.asyncio,"sleep",AsyncMock())
    monkeypatch.setattr(r.time,"time",lambda:start+600)
    asyncio.run(research.sample(None,asset,start+600))


def test_sample_settlement_learning_and_registered_report(tmp_path,monkeypatch):
    db,research = setup(tmp_path)
    sample(research,monkeypatch)
    sample(research,monkeypatch)
    with closing(research.connect()) as src:
        assert src.execute("SELECT cash FROM late15_cash").fetchall() == [(291.,),(291.,)]
        assert src.execute("SELECT COUNT(*) FROM late15").fetchone()[0] == 2
    research.update_result("BTC",START,"up",START+901)
    research.late.settle(START+900)
    assert research.late.open_markets() == [("BTC",START)]
    research.late.settle(START+901)
    research.late.settle(START+902)
    with closing(research.connect()) as src:
        assert research.late.calibrate(src,0,"BTC",.97,(START+901)*1000) == pytest.approx(.97)
        assert research.late.calibrate(src,0,"BTC",.97,(START+902)*1000) > .97
        assert src.execute("SELECT cash FROM late15_cash WHERE model=0").fetchone()[0] == pytest.approx(
            291+9/(.57+.05*.57*.43))
    sample(research,monkeypatch,start=START+900,asset="ETH")
    research.update_result("ETH",START+900,"down",START+1801)
    research.late.settle(START+1801)
    monkeypatch.setattr(r.time,"time",lambda:START+1802)
    assert db.state()["balance"] == 300
    async def report():
        monkeypatch.setattr(config,"TOKEN","123456:example")
        ui = TelegramUI(db,Settings(db),Runtime())
        ui.research15 = research
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=="late15_report")
        m = SimpleNamespace(answer=AsyncMock())
        try:
            await handler(m)
            output = m.answer.await_args.args[0]
            assert output.count("Побед 1 из 2") == 2 and "ROI на оборот -" in output
            assert "Без лучшей $-9.00" in output and "Предварительно" in output
        finally:
            await ui.bot.session.close()
    asyncio.run(report())


@pytest.mark.parametrize("problem",["paused","stale","future","early","spread","missing","volume","no_cross","watch"])
def test_fail_closed_and_watch(tmp_path,monkeypatch,problem):
    db,research = setup(tmp_path)
    def mutate(first,after):
        book = after["books"]["down"]
        if problem == "stale":
            book["stamp_ms"] -= 3000
        if problem == "future":
            book["stamp_ms"] += 500
        if problem == "early":
            book["stamp_ms"] -= 1000
        if problem == "spread":
            book["bids"] = [(.01,100)]
    if problem == "paused":
        research.late.toggle(False)
    if problem == "missing":
        research.twap_tick = None
    if problem == "volume":
        research.late.pressure = lambda a,t:(.01,-.4)
    if problem == "no_cross":
        research.late.pressure = lambda a,t:(.01,.4) if a=="BTC" else None
    sample(research,monkeypatch,ask=.69 if problem=="watch" else .55,mutate=mutate)
    with closing(research.connect()) as src:
        rows = src.execute("SELECT model,status FROM late15 ORDER BY model").fetchall()
        if problem == "no_cross":
            assert rows == [(0,"paper")]
        else:
            assert rows == ([(0,"watch"),(1,"watch")] if problem=="watch" else [])
            assert src.execute("SELECT SUM(cash) FROM late15_cash").fetchone()[0] == 600.
        assert src.execute("SELECT reason FROM late15_checks").fetchone()[0]


def test_watch_does_not_block_a_later_valid_signal_or_change_roi(tmp_path, monkeypatch):
    _, research = setup(tmp_path)
    sample(research,monkeypatch,ask=.69)
    for sec in (660,720):
        research.frame = AsyncMock(side_effect=[frame(START+sec), frame(START+sec+6)])
        monkeypatch.setattr(r.time,"time",lambda:START+sec)
        asyncio.run(research.sample(None,"BTC",START+sec))
    with closing(research.connect()) as src:
        assert src.execute("SELECT COUNT(*) FROM late15 WHERE status='paper'").fetchone()[0] == 2
        assert src.execute("SELECT SUM(cash) FROM late15_cash").fetchone()[0] == 582.
    research.update_result("BTC",START,"down",START+901)
    research.late.settle(START+901)
    report = research.late.report(START+902)
    assert report.count("верно 0/1") == 2 and report.count("Итог $-9.00") == 2


def test_rejected_forecasts_can_recover_without_using_future_outcomes(tmp_path,monkeypatch):
    _, research = setup(tmp_path)
    with closing(research.connect()) as db, db:
        db.executemany("""INSERT INTO late15(model,asset,start,raw,won,known,status,watch)
            VALUES(0,'BTC',?,.97,0,?,'filter',0)""",
            [(START-(i+2)*900, START-1) for i in range(10)])
        assert research.late.calibrate(db,0,"BTC",.97,START*1000) < .85
        assert research.late.calibrate(db,1,"BTC",.97,START*1000) == pytest.approx(.97)
    sample(research,monkeypatch)
    with closing(research.connect()) as db:
        assert db.execute("SELECT model,status FROM late15 WHERE start=? ORDER BY model",
                          (START,)).fetchall() == [(0,"filter"),(1,"paper")]


def test_independent_admin_commands_and_persisted_state(tmp_path, monkeypatch):
    db, research = setup(tmp_path, active=False)
    db.pause(True)
    sample(research, monkeypatch)
    assert "остановлен" in research.late.report()
    assert not research.late.open_markets()

    async def toggle():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        monkeypatch.setattr(config, "ADMIN_ID", 123)
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.research15 = research
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "late15_toggle")
        owner = SimpleNamespace(from_user=SimpleNamespace(id=123),
                                chat=SimpleNamespace(type="private"), answer=AsyncMock())
        outsider = SimpleNamespace(from_user=SimpleNamespace(id=124), chat=owner.chat, answer=AsyncMock())
        try:
            cmd = SimpleNamespace(command="late15_start")
            await handler(outsider, cmd)
            outsider.answer.assert_not_awaited()
            assert "остановлен" in research.late.report()
            await handler(owner, cmd)
            assert "включён" in owner.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()

    asyncio.run(toggle())
    research.late = late.Late15(research, research.late.pressure, research.late.sigma)
    research.setup()
    assert "включён" in research.late.report()
    sample(research, monkeypatch, start=START+900)
    assert research.late.open_markets() == [("BTC", START+900)]
    assert db.state()["paused"] and db.state()["balance"] == 300
    assert "остановлен" in research.late.toggle(False)
    research.update_result("BTC", START+900, "up", START+1801)
    research.late.settle(START+1801)
    assert not research.late.open_markets()
    assert db.state()["paused"] and db.state()["balance"] == 300


def test_stop_after_prepare_blocks_late_confirmation(tmp_path, monkeypatch):
    _, research = setup(tmp_path)
    observe = research.late.observe

    def stop_then_observe(*args):
        research.late.toggle(False)
        observe(*args)

    monkeypatch.setattr(research.late, "observe", stop_then_observe)
    sample(research, monkeypatch)
    assert not research.late.open_markets()
    with closing(research.connect()) as src:
        assert src.execute("SELECT cash FROM late15_cash").fetchall() == [(300.,), (300.,)]


def test_cannot_start_without_required_services(tmp_path):
    _, research = setup(tmp_path, active=False)
    twap = research.twap_tick
    research.twap_tick = None
    assert "нет подключения" in research.late.toggle(True)
    research.twap_tick = twap
    research.late.enabled = False
    assert "отключены" in research.late.toggle(True)
    research.late.enabled = True
    assert "остановлен" in research.late.report()


def ingest_close(stream, minute, price, monkeypatch, *, closed=True, delay=0, asset="BTC"):
    event_time = minute + 59.999
    monkeypatch.setattr(r.time, "time", lambda: event_time + delay)
    stream.ingest({"data": {"s": asset+"USDT", "E": round(event_time*1000),
                             "k": {"i": "1m", "t": minute*1000, "o": str(price),
                                   "c": str(price), "x": closed}}})


def test_late_sigma_uses_only_consecutive_final_closes_known_at_snapshot(monkeypatch):
    stream = BinanceCandles()
    for i in range(6):
        ingest_close(stream, START+i*60, 100+i, monkeypatch)
    seventh = START+360
    ingest_close(stream, seventh, 106, monkeypatch, closed=False)
    assert stream.late_sigma("BTC", START+421) is None
    ingest_close(stream, seventh, 106, monkeypatch, delay=2)
    assert stream.late_sigma("BTC", START+421) is None
    assert stream.late_sigma("BTC", START+423) == pytest.approx(
        (sum((math.log((101+i)/(100+i)))**2 for i in range(6))/6)**0.5)
    assert stream.late_sigma("ETH", START+423) is None
    # A missing candle, unlike a missing book, never carries stale volatility forward.
    ingest_close(stream, START+480, 108, monkeypatch)
    assert stream.late_sigma("BTC", START+541) is None
    for i in range(9,24):
        ingest_close(stream, START+i*60, 100+i, monkeypatch)
    assert len(stream._late_closes["BTC"]) == 13


def test_late15_can_open_after_book_gap_with_continuous_candles(tmp_path, monkeypatch):
    _, research = setup(tmp_path)
    stream = BinanceCandles()
    research.late.sigma = stream.late_sigma
    for i in range(10):
        ingest_close(stream, START+i*60, 101, monkeypatch)
    # No book samples led up to this call; the websocket provided volatility independently.
    sample(research, monkeypatch)
    with closing(research.connect()) as src:
        assert src.execute("SELECT cash FROM late15_cash").fetchall() == [(291.,),(291.,)]


@pytest.mark.parametrize("with_price,reason", [
    (False, "нет свежей цены Binance"),
    (True, "неполный поток сделок Binance 10 с"),
])
def test_report_splits_missing_spot_from_missing_flow(tmp_path, monkeypatch, with_price, reason):
    _, research = setup(tmp_path)
    research.late.pressure = lambda a,t: None

    def mutate(first, after):
        if not with_price:
            first.pop("reference_spot")

    sample(research, monkeypatch, mutate=mutate)
    assert reason in research.late.report(START+601)
    assert not research.late.open_markets()
