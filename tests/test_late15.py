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
    clock = [START]
    monkeypatch.setattr(r.time,"time",lambda:clock[0])
    stream = BinanceCandles()
    for i in range(101):
        clock[0] = START+i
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
            # Both forecasts were 0.97, one win and one loss per model.
            mean_error = ((.97-1)**2 + .97**2) / 2
            assert output.count(f"Brier {mean_error:.3f}") == 2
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


def test_minute_boundary_is_grace_only_for_last_candle(monkeypatch):
    stream = BinanceCandles()
    for i in range(10):
        ingest_close(stream, START+i*60, 100+i, monkeypatch)
    expected = stream.late_sigma("BTC", START+659)
    assert expected is not None
    # The latest final message arrives later. It cannot change a past signal.
    assert stream.late_sigma("BTC", START+660.2) == expected
    assert stream.late_sigma("BTC", START+663) is None
    ingest_close(stream, START+600, 150, monkeypatch, delay=4)
    assert stream.late_sigma("BTC", START+660.2) == expected
    assert stream.late_sigma("BTC", START+665) > expected
    del stream._late_closes["BTC"][START+540]
    assert stream.late_sigma("BTC", START+660.2) is None


def test_rest_seed_at_real_pricefeed_entry_point_without_extra_requests(monkeypatch):
    from app.feeds import PriceFeed
    stream = BinanceCandles()
    now = START+1201
    monkeypatch.setattr(r.time,"time",lambda:now)
    rows = [[(START+i*60)*1000, "100", 0, 0, 100+i] for i in range(21)]
    rows[-1][4] = "99999"
    client = SimpleNamespace(get=AsyncMock(return_value=SimpleNamespace(
        raise_for_status=lambda:None,json=lambda:rows)))
    asyncio.run(PriceFeed(client,stream=stream).klines("BTC"))
    assert client.get.await_count == 1
    assert stream.late_sigma("BTC", now-.1) is None
    assert 0 < stream.late_sigma("BTC", now) < .01
    assert len(stream._late_closes["BTC"]) == 13
    assert START+1200 not in stream._late_closes["BTC"]
    assert stream.late_sigma("ETH",now) is None


def probe_setup(tmp_path, *, active=True):
    db,research = setup(tmp_path,active=active)
    # Upgrade an already initialized two-account database without resetting it.
    research.late = late.Late15(research,lambda a,t:None,lambda a,t:.0006,probe=True)
    research.twap_tick = lambda asset,start,t: {"decision":(t-.1,100.07)}
    research.setup()
    if active:
        assert "включён" in research.late.toggle_probe(True)
    return db,research


def probe_sample(research, monkeypatch, elapsed=420, ask=.50, change=None):
    now = START+elapsed
    first, after = frame(now,ask),frame(now+6,ask)
    first["reference_spot"] = after["reference_spot"] = None
    if change:
        change(first,after)
    research.get_meta = AsyncMock(return_value={
        "official_threshold":100.,"fee":FEE,"source":"test","closed":False})
    research.frame = AsyncMock(side_effect=[first,after])
    monkeypatch.setattr(r.asyncio,"sleep",AsyncMock())
    monkeypatch.setattr(r.time,"time",lambda:now)
    asyncio.run(research.sample(None,"BTC",now))
    assert research.frame.await_count == 2


def test_probe_debits_once_pays_once_and_appears_in_telegram(tmp_path,monkeypatch):
    db,research = probe_setup(tmp_path)
    db.pause(True)
    probe_sample(research,monkeypatch)
    probe_sample(research,monkeypatch,600)
    research.setup()
    with closing(research.connect()) as src:
        assert src.execute("SELECT cash FROM late15_cash ORDER BY model").fetchall() == [(300.,),(300.,),(291.,)]
        model,p,qty = src.execute("SELECT model,probability,qty FROM late15").fetchone()
        assert model == 2 and .60 <= p < .85
        assert qty == pytest.approx(9/(.52+.05*.52*.48))
    research.update_result("BTC",START,"up",START+901)
    research.late.settle(START+900)
    assert research.late.open_markets()
    research.late.settle(START+901)
    research.late.settle(START+901)
    with closing(research.connect()) as src:
        assert src.execute("SELECT cash FROM late15_cash WHERE model=2").fetchone()[0] == pytest.approx(291+qty)
    assert db.state()["balance"] == 300 and db.state()["paused"]
    monkeypatch.setattr(r.time,"time",lambda:START+903)
    async def report():
        monkeypatch.setattr(config,"TOKEN","123456:example")
        ui = TelegramUI(db,Settings(db),Runtime())
        ui.research15 = research
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=="late15_report")
        m = SimpleNamespace(answer=AsyncMock())
        try:
            await handler(m)
            output = m.answer.await_args.args[0]
            assert late.PROBE_NAME in output and "Побед 1 из 1" in output
            assert "нет свежей цены Binance" in output and "вход · 1" in output
            assert len(output) < 4096
        finally:
            await ui.bot.session.close()
    asyncio.run(report())


def test_probe_filter_can_retry_until_entry_and_loss_is_real(tmp_path,monkeypatch):
    _,research = probe_setup(tmp_path)
    probe_sample(research,monkeypatch,420,ask=.64)
    with closing(research.connect()) as db:
        assert db.execute("SELECT status FROM late15").fetchone() == ("filter",)
    probe_sample(research,monkeypatch,480,ask=.48)
    probe_sample(research,monkeypatch,540,ask=.22)
    research.update_result("BTC",START,"down",START+901)
    research.late.settle(START+901)
    with closing(research.connect()) as db:
        assert db.execute("SELECT status,signal_ms,won FROM late15").fetchall() == [
            ("paper",(START+480)*1000,0)]
    assert "ROI на оборот -100.00%" in research.late.report(START+902)


@pytest.mark.parametrize("reason",["stopped","early","late","missing","future","sigma","stamp",
                                   "thin","fee","spread","tail","reversal","low","watch","zero"])
def test_probe_keeps_execution_guards(tmp_path,monkeypatch,reason):
    _,research = probe_setup(tmp_path,active=reason!="stopped")
    if reason == "sigma":
        research.late.sigma = lambda a,t:None
    def twap(a,s,t):
        price = {"low":100.001,"zero":100.0}.get(reason,101.)
        if reason == "reversal" and t>=s+425:
            price = 99.
        return {"decision":None if reason=="missing" else (t+(1 if reason=="future" else -.1),price)}
    research.twap_tick = twap
    def change(first,after):
        if reason=="stamp":
            after["books"]["down"]["stamp_ms"] -= 3000
        if reason=="thin":
            after["books"]["up"]["asks"] = [(.5,.2)]
        if reason=="fee":
            after["books"]["up"].update(asks=[(.67,100)], bids=[(.66,100)])
        if reason=="spread":
            after["books"]["down"]["bids"] = [(.01,100)]
        if reason=="tail":
            after["books"]["up"]["asks"] = [(.50,16),(.72,100)]
    probe_sample(research,monkeypatch,{"early":360,"late":780}.get(reason,420),
                 ask=.69 if reason=="watch" else .50,change=change)
    with closing(research.connect()) as db:
        assert db.execute("SELECT SUM(cash) FROM late15_cash").fetchone()[0] == 900
        assert not db.execute("SELECT 1 FROM late15 WHERE status='paper'").fetchone()
        if reason in ("watch","tail"):
            assert db.execute("SELECT status FROM late15 WHERE model=2").fetchone() == ("watch",)


def test_probe_upgrade_defaults_off_and_never_touches_existing_cash(tmp_path, monkeypatch):
    main, research = setup(tmp_path)
    main.pause(True)
    with closing(research.connect()) as db, db:
        db.execute("UPDATE late15_cash SET cash=271 WHERE model=0")
    research.late = late.Late15(research, lambda a,t:None, lambda a,t:.0006, probe=True)
    research.twap_tick = lambda asset,start,t: {"decision":(t-.1,100.07)}
    research.setup()
    probe_sample(research, monkeypatch)
    assert "Отдельный TWAP PAPER выключен" in research.late.report(START+425)
    with closing(research.connect()) as db:
        assert db.execute("SELECT cash FROM late15_cash ORDER BY model").fetchall() == [
            (271.,),(300.,),(300.,)]
    assert "включён" in research.late.toggle_probe(True)
    assert "Общий период с запуска TWAP PAPER" in research.late.report(START+425)
    probe_sample(research, monkeypatch, 480)
    research.late.toggle(False)
    research.late.toggle(True)
    assert "Отдельный TWAP PAPER выключен" in research.late.report(START+482)
    assert research.late.open_markets() == [("BTC",START)]
    assert main.state()["paused"] and main.state()["balance"] == 300


def test_probe_stop_mid_confirmation_leaves_control_running(tmp_path, monkeypatch):
    _, research = probe_setup(tmp_path)
    observe = research.late.observe
    def stop_before_debit(*args):
        research.late.toggle_probe(False)
        return observe(*args)
    monkeypatch.setattr(research.late,"observe",stop_before_debit)
    probe_sample(research, monkeypatch)
    with closing(research.connect()) as db:
        assert research.late.started_ms(db)
        assert not research.late.probe_started_ms(db)
        assert db.execute("SELECT cash FROM late15_cash WHERE model=2").fetchone() == (300.,)


def test_both_flow_models_retry_only_after_filter_and_debit_once(tmp_path, monkeypatch):
    _, research = setup(tmp_path)
    # A small move is insufficient at minute 10, then clears both probability gates.
    research.twap_tick = lambda a, s, t: {"decision": (t-.1, 100.05 if t < s+660 else 101.)}
    sample(research, monkeypatch)
    with closing(research.connect()) as db:
        assert db.execute("SELECT model,status FROM late15 ORDER BY model").fetchall() == [
            (0, "filter"), (1, "filter")]
        assert db.execute("SELECT SUM(cash) FROM late15_cash").fetchone() == (600.,)
    for sec in (660, 720):
        now = START + sec
        research.frame = AsyncMock(side_effect=[frame(now, .50), frame(now+6, .50)])
        monkeypatch.setattr(r.time, "time", lambda: now)
        asyncio.run(research.sample(None, "BTC", now))
    with closing(research.connect()) as db:
        assert db.execute("""SELECT model,status,signal_ms,fill_ms FROM late15
                             ORDER BY model""").fetchall() == [
            (i, "paper", (START+660)*1000, (START+666)*1000) for i in (0, 1)]
        assert db.execute("SELECT cash FROM late15_cash ORDER BY model").fetchall() == [(291.,), (291.,)]
    research.update_result("BTC", START, "down", START+901)
    research.late.settle(START+901)
    report = research.late.report(START+902)
    assert report.count("Итог $-9.00") == 2
    assert report.count("Brier 0.941") == 2


@pytest.mark.parametrize("prior", ["newer", "resolved"])
def test_filter_retry_never_rewrites_later_or_settled_signal(tmp_path, monkeypatch, prior):
    _, research = setup(tmp_path)
    with closing(research.connect()) as db, db:
        stamp = (START + (660 if prior == "newer" else 540))*1000
        known = None if prior == "newer" else START+901
        db.execute("""INSERT INTO late15(model,asset,start,signal_ms,known,status,watch)
                      VALUES(0,'BTC',?,?,?,'filter',0)""", (START, stamp, known))
    sample(research, monkeypatch)
    with closing(research.connect()) as db:
        assert db.execute("SELECT status,signal_ms,known FROM late15 WHERE model=0").fetchone() == (
            "filter", stamp, known)
        assert db.execute("SELECT cash FROM late15_cash ORDER BY model").fetchall() == [(300.,), (291.,)]
