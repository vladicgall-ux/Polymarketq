import asyncio
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import config, lag15 as l, research15 as r
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings

START = 1800


def frame(sec, price, ask=.50, depth=100):
    stamp = sec*1000
    return {"received_ms": stamp,
            "reference_spot": {"source":"Binance aggTrade","ts":sec-.2,"price":price},
            "books": {side: {"stamp_ms":stamp-100,"asks":[(ask,depth)]}
                      for side in ("up","down")}}


def sequence(start=START):
    return frame(start+540,99.97), frame(start+600,100.08,.505), frame(start+606,100.07,.51)


def meta():
    return {"official_threshold":100.,"fee":(.05,1),"source":"test","closed":False}


def test_official_threshold_requires_rules_and_rejects_malformed_and_closed():
    slug = r.slug_for("BTC", START)
    market = {"slug":slug,"closed":False,"resolutionSource":"https://data.chain.link/streams/btc-usd-twap-60s-streams",
              "outcomes":["Up","Down"],"clobTokenIds":["1","2"],"feesEnabled":False,
              "description":'60-second time-weighted average price (TWAP) at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to "Down".',
              "endDate":datetime.fromtimestamp(START+r.WINDOW,timezone.utc).isoformat()}
    event = {"slug":slug,"eventMetadata":{"priceToBeat":"100"},"markets":[market]}
    assert r.metadata([event],"BTC",START)["official_threshold"] == 100
    for value in (True, "NaN", 0, None):
        event["eventMetadata"] = {"priceToBeat":value}
        assert r.metadata([event],"BTC",START)["official_threshold"] is None
    event["eventMetadata"] = {"priceToBeat":100}
    market["closed"] = True
    assert r.metadata([event],"BTC",START)["official_threshold"] is None


def test_candidate_and_fail_closed_at_initial_and_delayed_snapshots():
    prior,first,after = sequence()
    fee = meta()["fee"]
    assert l.candidate(START,100.,prior,first) == ("сигнал","up")
    assert l.candidate(START,None,prior,first)[1] is None
    assert l.candidate(START,100.,prior,frame(START+600,100.08,.52))[1] is None
    assert l.candidate(START,100.,frame(START+540,100.03),frame(START+600,99.92))[1] == "down"
    assert l.fill(START,"up",100.,fee,first,after,9.)[1] > 9/.65
    for invalid in (None,frame(START+604,100.08),frame(START+613,100.08),
                    frame(START+606,99.98),frame(START+606,100.08,.57),
                    frame(START+606,100.08,depth=.001)):
        assert l.fill(START,"up",100.,fee,first,invalid,9.)[1] is None


def test_persistent_shared_balance_one_position_and_no_reset(tmp_path):
    main = DB(tmp_path/"main.sqlite3",300)
    main.pause(True)
    before = Path(main.path).read_bytes()
    research = r.Research15(main.path)
    research.setup()
    w = l.Lag15Wallet(research)
    assert "не измерен" in w.report(START-60)
    seq = sequence()
    w.observe("BTC",START,meta(),*seq)
    assert "открыто 0/1" in w.toggle(True,START-60)
    for asset in ("BTC","ETH","BTC"):
        research.save(asset,START,40,meta(),*seq[1:])
        w.observe(asset,START,meta(),*seq)
    assert "свободно $291.00 · открыто 1/1" in w.report(START+610)
    assert "предыдущая позиция" in w.report(START+610)
    w.settle()
    assert "закрыто 0" in w.report(START+610).lower()
    research.update_result("BTC",START,"up",START+901)
    w.settle()
    saved = w.report(START+901)
    assert "Закрыто 1 · побед 1" in saved and "Без лучшей сделки: $+0.00" in saved
    w = l.Lag15Wallet(research)
    w.settle()
    assert saved == w.report(START+901)
    assert "48 ч завершены" in w.report(START-60+l.RUN)
    late = START+l.RUN
    w.observe("BTC",late,meta(),*sequence(late))
    assert "Закрыто 1" in w.report(late+610)
    assert "остановлен" in w.toggle(False,late+610)
    assert "остановлен" in w.toggle(True,late+700)
    assert before == Path(main.path).read_bytes() and main.state()["paused"]


def test_collector_writes_candidate_from_two_new_minutes(tmp_path, monkeypatch):
    async def run():
        research = r.Research15(tmp_path/"main.sqlite3")
        research.setup()
        research.lag_wallet = l.Lag15Wallet(research)
        research.lag_wallet.toggle(True,START-60)
        prior,first,after = sequence()
        research.get_meta = AsyncMock(return_value=meta())
        research.frame = AsyncMock(side_effect=[prior,frame(START+546,99.97),first,after])
        monkeypatch.setattr(r.asyncio,"sleep",AsyncMock())
        monkeypatch.setattr(r.time,"time",lambda:START+606)
        await research.sample(None,"BTC",START+540)
        await research.sample(None,"BTC",START+600)
        assert "открыто 1/1" in research.lag_wallet.report(START+606)
    asyncio.run(run())


def test_telegram_registered_handler_starts_and_reports(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config,"TOKEN","123456:example")
        db = DB(tmp_path/"main.sqlite3",300)
        ui = TelegramUI(db,Settings(db),Runtime())
        ui.research15 = r.Research15(db.path)
        ui.research15.lag_wallet = l.Lag15Wallet(ui.research15)
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=="lag15_report")
        m = SimpleNamespace(answer=AsyncMock())
        try:
            for cmd, expected in (("lag15","не запущен"),("lag15_start","включён"),("lag15_stop","остановлен")):
                await handler(m,SimpleNamespace(command=cmd))
                assert expected in m.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())
