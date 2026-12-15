import asyncio
from contextlib import closing
from datetime import datetime, timezone
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app import alt15 as a, config
from app.bot import TelegramUI
from app.chainlink_feed import ChainlinkFeed
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_research15 import event

START = 1797331500


def market(asset="SOL", start=START, closed=False):
    data = event(asset, start, closed, (0, 1))[0]
    data["eventMetadata"] = {"priceToBeat": 50}
    m = data["markets"][0]
    name = "Solana" if asset == "SOL" else "Dogecoin"
    m.update(eventStartTime=datetime.fromtimestamp(start, timezone.utc).isoformat(),
             endDate=datetime.fromtimestamp(start+900, timezone.utc).isoformat(),
             orderMinSize=5, acceptingOrders=not closed,
             description=f'60-second time-weighted average price (TWAP) of {name}, '
                         'at the end of the specified time range is greater than or equal to the '
                         '60-second TWAP at the beginning of that range. Otherwise, it will resolve to "Down".')
    return data


def feed():
    return a.AltFeed({}, "test")


def put(stream, asset, now, **extra):
    tick = dict(source="chainlink", symbol=asset.lower()+"usd", window_seconds=60,
                timestamp=now*1000, value=51)
    stream.ingest({"channel": "price.crypto.twap", "payload": {**tick, **extra}})


def test_symbols_separate_and_no_spot():
    alt = feed()
    assert {x["filter"]["symbol"] for x in alt.subscription()["subscriptions"]} == {"solusd","dogeusd"}
    for params in ({"source": "binance"}, {"window_seconds": 30}, {"is_carried_forward": True}):
        put(alt, "SOL", START, **params)
    put(alt, "ETH", START)
    assert not alt.latest
    normal = ChainlinkFeed({}, "test", twap=True, include_btc=True)
    put(normal, "DOGE", START)
    assert not normal.latest and normal.symbols == ("btcusd", "ethusd")
    assert ChainlinkFeed({}, "test").symbols == ("btcusd", "ethusd")


@pytest.mark.parametrize("key,value", [
    ("resolutionSource", "https://data.chain.link/streams/sol-usd"),
    ("feeSchedule", None), ("feeSchedule", {"rate": True, "exponent": 1}),
    ("acceptingOrders", False), ("description", "spot"), ("orderMinSize", None),
    ("eventStartTime", "2001-01-01T00:00:00Z"), ("closed", True),
])
def test_reject_unconfirmed_market(key, value):
    data = market()
    data["markets"][0][key] = value
    with pytest.raises(a.Skip):
        a.market(data, "SOL", START)


def test_threshold_and_exact_outcome():
    data = market()
    del data["eventMetadata"]
    with pytest.raises(a.Skip, match="порога"):
        a.market(data, "SOL", START)
    data = market(closed=True)
    assert a.market(data, "SOL", START, settle=True) == "up"
    data["markets"][0]["outcomePrices"] = [0.01, .99]
    assert a.market(data, "SOL", START, settle=True) is None


def mock_cycle(tmp_path, monkeypatch, *, delay=6, issue=None):
    obs = a.Observer(tmp_path/"research15.sqlite3", enabled=True, feed=feed())
    clock = [START+a.OFFSET]
    monkeypatch.setattr(a, "time", SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setattr("app.research15.time", a.time)
    def ticks():
        for asset in a.ASSETS:
            put(obs.feed, asset, clock[0], value=49 if issue=="flip" and clock[0]>START+a.OFFSET else 51)
    async def wait(_):
        if clock[0] == START+a.OFFSET:
            await asyncio.sleep(0)
        if clock[0] == START+a.OFFSET:
            clock[0] += delay
            if issue != "stale oracle":
                ticks()
    monkeypatch.setattr(a, "asyncio", SimpleNamespace(sleep=wait, gather=asyncio.gather, to_thread=asyncio.to_thread))
    ticks()
    def respond(req):
        assert req.method == "GET"
        if req.url.host == "gamma-api.polymarket.com":
            asset = req.url.path.split("/")[-1].split("-")[0].upper()
            return httpx.Response(200, json=market(asset, START, clock[0] >= START+900))
        assert req.url.host == "clob.polymarket.com"
        if issue == "403":
            return httpx.Response(403)
        token = req.url.params["token_id"]
        after = clock[0] > START+a.OFFSET
        up = {"price": .67, "jump": .63}.get(issue, .60) if after else .60
        ask = up if token=="2" else 1.02-up
        lag = 2100 if issue=="other stale" and token=="1" else 100
        if issue=="other future" and token=="1":
            lag = -1
        return httpx.Response(200, json={"asset_id":token, "timestamp":clock[0]*1000-lag,
                "asks":[{"price":ask,"size":2 if issue=="thin" else 30}],
                "bids":[{"price":ask-.01,"size":20}]})
    async def go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            await obs.cycle(client, START)
            await obs.cycle(client, START)  # restart in same minute
            clock[0] = START+901
            await obs.cycle(client, START+900)
    asyncio.run(go())
    return obs


@pytest.mark.parametrize("issue,delay,why", [
    ("403",6,"CLOB HTTP 403"), ("other stale",6,"свежих стаканов"),
    ("other future",6,"свежих стаканов"), ("stale oracle",6,"свежего TWAP"),
    ("price",6,"выше 70"), ("thin",6,"глубины"), ("flip",6,"смена стороны"),
    ("jump",6,"рост цены"), (None,4,"задержка"), (None,13,"задержка"),
    (None,5,"задержка"),
])
def test_guardrails(tmp_path, monkeypatch, issue, delay, why):
    obs = mock_cycle(tmp_path, monkeypatch, delay=delay, issue=issue)
    result = obs.report()
    assert result.count(why) == 2, result
    assert result.count("имитаций 0") == 2


def test_no_feed_and_disabled(tmp_path):
    obs = a.Observer(tmp_path/"research15.sqlite3")
    asyncio.run(obs.run())
    assert "выключен" in obs.report() and not obs.path.exists()
    obs.enabled = True
    client = SimpleNamespace(get=AsyncMock(return_value=httpx.Response(200, json=market(),
                            request=httpx.Request("GET","https://example.org"))))
    row = asyncio.run(obs.inspect(client, "SOL", START))
    assert row[0] == "нет подключения TWAP" and row[1] is None
    assert client.get.await_count == 1


def test_telegram_shadow_dedup_and_read_only_baseline(tmp_path, monkeypatch):
    db = DB(tmp_path/"account.db", 300)
    db.pause(True)
    obs = mock_cycle(tmp_path, monkeypatch)
    assert "ждут 1" in obs.report(START+900)
    assert "прирост" in obs.report().lower() and not obs.base.exists()
    with closing(sqlite3.connect(obs.base)) as baseline, baseline:
        baseline.executescript("""
            CREATE TABLE late15(model,asset,start,status,qty,watch,known);
            CREATE TABLE late15_probe_checks(asset,stamp,reason);
        """)
        for asset in a.BASE:
            baseline.execute("INSERT INTO late15_probe_checks VALUES(?,?,?)", (asset,START+600,"нет входа"))
        baseline.execute("INSERT INTO late15 VALUES(0,'BTC',?,'paper',10,0,?)", (START,START+900))
    before = [p.read_bytes() for p in (obs.base, obs.path, tmp_path/"account.db")]
    monkeypatch.setattr(config,"TOKEN","123:test-only")
    async def report():
        ui = TelegramUI(db,Settings(db),Runtime())
        ui.alt15 = obs
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=="alt15_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    output = asyncio.run(report())
    assert "в общих интервалах 2" in output and "без входов BTC/ETH +1, с исходом +1" in output
    assert output.count("Побед 1/1") == 2 and output.count("замеров 1/96") == 2
    assert before == [p.read_bytes() for p in (obs.base, obs.path, tmp_path/"account.db")]
    assert db.state()["paused"] and db.state()["balance"] == 300
    with closing(sqlite3.connect(obs.path)) as shadow, shadow:
        shadow.execute("UPDATE samples SET known=NULL WHERE asset='SOL'")
    assert "с исходом +0" in obs.report()
    with closing(sqlite3.connect(obs.base)) as base, base:
        base.execute("INSERT INTO late15 VALUES(2,'ETH',?,'paper',15,0,?)", (START,START+910))
    assert "без входов BTC/ETH +0" in obs.report() and "ETH · входов 1 · закрыто 0" in obs.report()


@pytest.mark.parametrize("flag,collect,twap,expected", [
    (None,"1","1",(False,False)), ("1","0","1",(False,False)),
    ("1","1","0",(True,False)), ("1","1","1",(True,True))
])
def test_main_wiring_offline(tmp_path,monkeypatch,flag,collect,twap,expected):
    from app import main
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr(config, "ADMIN_ID", 1)
    monkeypatch.setattr(config, "DB_PATH", str(tmp_path/"test.db"))
    monkeypatch.setenv("PAPER_15M_COLLECT",collect)
    monkeypatch.setenv("PAPER_15M_TWAP",twap)
    monkeypatch.delenv("PAPER_ALT15",raising=False)
    if flag:
        monkeypatch.setenv("PAPER_ALT15",flag)
    for key in ("CLOB_API_KEY","CLOB_API_SECRET","CLOB_API_PASSPHRASE","CHAINLINK_API_KEY"):
        monkeypatch.setenv("POLYBOLT_"+key,"offline")
    # Return before yielding to workers, so main cancels them before polling any service.
    async def check(ui):
        assert (ui.alt15.enabled, ui.alt15.feed is not None) == expected
        assert ui.research15.enabled == (collect == "1")
        assert ui.alt15.path != ui.research15.path
        assert not ui.alt15.path.exists()
    monkeypatch.setattr(TelegramUI,"run",check)
    asyncio.run(main.main())


def test_full_day_counts_only_comparable_unique_slots(tmp_path):
    obs = a.Observer(tmp_path/"research15.sqlite3", enabled=True)
    obs.work(START)
    times = list(range(START-a.DAY-900, START+900, 900))
    rows = [(asset,t,None,"up",(t+615)*1000,(t+621)*1000,.5) for t in times for asset in a.ASSETS]
    obs.save(rows, [(asset,t,"up") for asset,t,*_ in rows], START)
    with closing(sqlite3.connect(obs.base)) as db, db:
        db.executescript("""
            CREATE TABLE late15(model,asset,start,status,qty,watch,known);
            CREATE TABLE late15_probe_checks(asset,stamp,reason);
        """)
        for t in times:
            for asset in a.BASE:
                db.execute("INSERT INTO late15_probe_checks VALUES(?,?,?)",(asset,t+620,"test"))
                if t % 1800 == 0:
                    db.execute("INSERT INTO late15 VALUES(2,?,?,'paper',15,0,?)",(asset,t,t+900))
    output = obs.report(START+100)
    assert output.count("замеров 96/96") == 2
    assert output.count("входов 48 · закрыто 48") == 2
    assert "в общих интервалах 192" in output
    assert "без входов BTC/ETH +48, с исходом +48" in output
    assert "SOL · из них +48" in output and "DOGE · из них +0" in output
    with closing(sqlite3.connect(obs.base)) as db, db:
        db.execute("DELETE FROM late15_probe_checks WHERE asset='ETH'")
    assert "Нет общей выборки" in obs.report(START+100)
    obs.work(START+3*a.DAY)
    assert "замеров 0/96" in obs.report(START+3*a.DAY)
    with closing(sqlite3.connect(obs.path)) as db:
        assert not db.execute("SELECT 1 FROM samples").fetchone()
