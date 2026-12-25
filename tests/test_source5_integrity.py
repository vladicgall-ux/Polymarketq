import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, market_data, order_book_stream, research
from app.chainlink_feed import ChainlinkFeed
from app.db import DB
from app.settings import Settings
from app.runtime import Runtime
from app.bot import TelegramUI


def snapshot(token, seq=None, ep="E", ts=10000, price=".42"):
    data = {"event_type": "book", "asset_id":token, "timestamp":str(ts),
            "asks":[{"price":price,"size":"9"},{"price":".45","size":"50"}],
            "bids":[{"price":".40","size":"50"}]}
    if seq is not None:
        data.update(epoch=ep,seq=seq)
    return data


def delta(token, seq=None, ep="E", ts=10001, price=".42",size="0",side="SELL"):
    row={"asset_id":token,"side":side,"price":price,"size":size}
    if seq is not None:
        row.update(epoch=ep,seq=seq)
    return {"event_type":"price_change","timestamp":str(ts),"price_changes":[row]}


@pytest.fixture
def stream(monkeypatch):
    async def idle(self): pass
    monkeypatch.setattr(order_book_stream.OrderBookStream,"run",idle)
    async def make():
        result=order_book_stream.OrderBookStream(("A","B"))
        await result.task
        return result
    return asyncio.run(make())


def test_gap_invalidates_both_sides_and_requires_full_snapshot(stream):
    stream.apply([snapshot("A",41),snapshot("B",41)])
    assert stream.apply(delta("A",43,price=".45",size="60"))=={"A"}
    assert stream.asks("A") is None
    assert "A" not in stream.bids and "A" not in stream.ask_source_ms
    assert stream.asks("B") is not None
    assert stream.apply(delta("A",44))==set()
    assert stream.asks("A") is None
    stream.apply(snapshot("A",44,ts=10100,price=".44"))
    assert stream.asks("A")[0][0]==.44
    assert stream.sequence_counts=={"gap":1,"duplicate":0,"recovered":1}
    stream.apply(delta("A",45,ts=10101,price=".44"))
    assert stream.asks("A")[0][0]==.45


def test_duplicate_is_not_fresh_or_applied_and_sequence_shared_by_sides(stream):
    stream.apply(snapshot("A",0))
    stream.apply(delta("A",1,side="BUY",price=".40",size="55"))
    before=stream.updated_at["A"]
    stream.apply(delta("A",1,ts=10002,price=".42",size="99"))
    assert stream.updated_at["A"]==before and stream.books["A"][.42]==9
    stream.apply(delta("A",2,ts=10003))
    assert stream.asks("A")[0][0]==.45


@pytest.mark.parametrize("event", [delta("A",5,ep="NEW"),delta("A",None),
    {"event_type":"price_change","timestamp":"10001","price_changes":[
        {"asset_id":"A","side":"SELL","price":".42","size":"0","epoch":"E","seq":True}]}])
def test_bad_epoch_missing_or_malformed_sequence_invalidates(stream,event):
    stream.apply(snapshot("A",4))
    assert stream.apply(event)=={"A"}
    assert stream.asks("A") is None


def test_rollout_snapshot_without_sequence_and_first_numbered_delta(stream):
    stream.apply(snapshot("A"))
    stream.apply(delta("A",20))
    assert stream.sequence["A"]==("E",20)
    assert stream.asks("A")[0][0]==.45
    stream.apply(snapshot("A",19,ts=10009))
    assert stream.asks("A")[0][0]==.45
    stream.apply(snapshot("A",21,ts=10010,price=".43"))
    assert stream.asks("A")[0][0]==.43


def test_gamma_reference_never_fabricates_and_is_causal():
    md=market_data.MarketData()
    def event(value, closed=False, source="btc"):
        return {"slug":"btc-updown-5m-1800","eventMetadata":{"priceToBeat":value,"finalPrice":99999},
                "markets":[{"clobTokenIds":"[\"1\",\"2\"]","outcomes":"[\"Up\",\"Down\"]",
                    "closed":closed,"resolutionSource":f"https://data.chain.link/streams/{source}-usd-twap-60s-streams"}]}
    try:
        slug="btc-updown-5m-1800"
        for value in (None, float("nan"), True, -1):
            assert market_data.parse_event(event(value))["opening_reference"] is None
        meta=market_data.parse_event(event(100.125))
        assert meta["opening_reference"]==100.125
        assert "finalPrice" not in meta
        for now,m in ((1799,meta),(2100,meta),(1801,market_data.parse_event(event(100,True))),
                      (1801,market_data.parse_event(event(100,source="eth")))):
            md._remember_reference(slug,m,now)
        assert md.reference_opening("BTC",1800,1890) is None
        md._remember_reference(slug,meta,1810)
        assert md.reference_opening("BTC",1800,1809) is None
        assert md.reference_opening("BTC",1800,1810)==(100.125,1810)
        md._remember_reference(slug,market_data.parse_event(event(123)),1811)
        assert md.reference_opening("BTC",1800,1820)==(100.125,1810)
    finally:
        asyncio.run(md.close())


def test_twap_exact_five_minute_boundary_and_freshness():
    f=ChainlinkFeed({}, "test",twap=True,include_btc=True)
    for symbol in ("btcusd","ethusd"):
        for t in (2100,2175):
            f.ingest({"channel":"price.crypto.twap","payload":{"symbol":symbol,"source":"chainlink",
                "window_seconds":60,"timestamp":t*1000,"value":101.2}})
    for a in ("BTC","ETH"):
        assert f.research_snapshot(a,2100,2176)=={"opening":(2100.,101.2),"decision":(2175.,101.2)}
        assert f.research_snapshot(a,2100,2181)["decision"] is None
    assert f.health(2176)["fresh"]=={"BTC":1.0,"ETH":1.0}
    assert f.health(2181)["fresh"]=={}


def test_reference_diagnostic_stays_separate_from_frozen_sample():
    args=dict(open_price=100,spot=101,sigma=.01,source="Binance",up_asks=[],down_asks=[],
        cfg={"fee_pct":1,"slippage":.02},elapsed=75,acquisition_ms=2,event_ms=None,blocked=False)
    before=json.loads(research.pack_snapshot(**args));after=json.loads(research.pack_snapshot(**args,
        reference5={"gamma_opening":[101.2,1805],"twap_decision":None}))
    assert after.pop("reference5")=={"gamma_opening":[101.2,1805],"twap_decision":None}
    assert before==after


def test_source_command_reports_missing_feed_without_trade(tmp_path,monkeypatch):
    monkeypatch.setattr(config,"TOKEN","123456:fake-token")
    async def go():
        db=DB(tmp_path/"db.sqlite3",300);db.pause(True)
        u=TelegramUI(db,Settings(db),Runtime())
        try:
            u.market_data=SimpleNamespace(sequence_health=lambda:{"tracked":4,"pending":0,"gap":1,"recovered":1},
                                           reference_opening=lambda a,e,n:None)
            msg=SimpleNamespace(answer=AsyncMock())
            handler=next(h.callback for h in u.dp.message.handlers if h.callback.__name__=="source5_report")
            await handler(msg)
            out=msg.answer.call_args.args[0]
            assert "не настроен" in out and "разрывов 1" in out and "Реальных ордеров нет" in out
            assert db.state()["paused"] and not db.open_trades()
        finally:
            await u.bot.session.close()
    asyncio.run(go())


def test_run_resubscribes_only_invalid_outcome_and_waits_for_book(monkeypatch):
    async def go():
        sent=[]
        reached=asyncio.Event()
        frames=iter([json.dumps([snapshot("A",41),snapshot("B",51)]),
                     json.dumps(delta("A",43)),json.dumps(delta("A",44)),
                     json.dumps(snapshot("A",44,ts=10100,price=".44"))])
        class Socket:
            async def __aenter__(self):return self
            async def __aexit__(self,*args):pass
            async def send(self,value):sent.append(json.loads(value))
            async def recv(self):
                try:return next(frames)
                except StopIteration:
                    reached.set()
                    await asyncio.Event().wait()
        monkeypatch.setattr(order_book_stream,"connect",lambda *a,**kw:Socket())
        s=order_book_stream.OrderBookStream(("A","B"))
        try:
            await asyncio.wait_for(reached.wait(),1)
            assert sent==[{"type":"market","assets_ids":["A","B"]},
                          {"operation":"unsubscribe","assets_ids":["A"]},
                          {"operation":"subscribe","assets_ids":["A"]}]
            assert s.books["A"][.44]==9
            assert s.sequence_counts["recovered"]==1 and s.books["B"][.42]==9
        finally:
            s.task.cancel()
            await asyncio.gather(s.task,return_exceptions=True)
    asyncio.run(go())


def test_polybolt_rejection_reports_stage_without_echoing_secrets(monkeypatch,caplog):
    import app.chainlink_feed as module
    async def go():
        rejected=asyncio.Event()
        class Socket:
            async def __aenter__(self):return self
            async def __aexit__(self,*args):rejected.set()
            async def send(self,value):pass
            async def __aiter__(self):
                yield json.dumps({"op":"error","message":"secret-should-not-be-logged"})
        monkeypatch.setattr(module,"connect",lambda *a,**kw:Socket())
        feed=ChainlinkFeed({"apiKey":"test-api-key"},"test-provider-key",twap=True)
        task=asyncio.create_task(feed.run())
        try:
            await asyncio.wait_for(rejected.wait(),1)
            assert feed.health(time.time())["last_error"]=="auth_rejected"
            assert feed.reconnects==1 and not feed.latest
            assert "auth_rejected" in caplog.text
            assert "secret-should-not-be-logged" not in caplog.text
            assert "test-api-key" not in caplog.text and "test-provider-key" not in caplog.text
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
    asyncio.run(go())


def test_numbered_snapshot_cannot_downgrade_to_legacy(stream):
    stream.apply(snapshot("A",41))
    assert stream.apply(snapshot("A",None,ts=10100))=={"A"}
    assert stream.asks("A") is None
    # First unsolicited downgrade invalidated; the recovery snapshot may
    # omit seq during the documented rollout.
    assert stream.apply(snapshot("A",None,ts=10200))==set()
    assert stream.asks("A") is not None and "A" not in stream.sequence
    stream.apply(delta("A",42,ts=10300))
    assert stream.asks("A") is not None and stream.sequence["A"]==("E",42)
    assert stream.apply(delta("A",None,ts=10400))=={"A"}
    assert stream.asks("A") is None


def test_same_sequence_changed_full_book_requires_resync(stream):
    stream.apply(snapshot("A",41))
    assert stream.apply(snapshot("A",41,ts=10200,price=".44"))=={"A"}
    assert stream.asks("A") is None

def test_rollout_recovery_snapshot_can_be_unnumbered(stream):
    stream.apply([snapshot("A",41),snapshot("B",41)])
    assert stream.apply(delta("A",43))=={"A"}
    assert stream.asks("A") is None
    stream.apply(delta("A",44))
    assert stream.asks("A") is None
    stream.apply(snapshot("A",None,ts=10004,price=".43") | {"hash":""})
    assert stream.asks("A")[0][0]==.43 and "A" not in stream.sequence
    assert stream.sequence["B"]==("E",41)
    stream.apply(delta("A",None,ts=10005,price=".43",size="0"))
    assert stream.asks("A")[0][0]==.45
    stream.apply(delta("A",50,ts=10006,price=".44",size="7"))
    assert stream.sequence["A"]==("E",50)
    assert stream.asks("A")[0][0]==.44
    assert stream.sequence_counts=={"gap":1,"duplicate":0,"recovered":1}
    assert stream.apply(delta("A",52,ts=10007))=={"A"}


def test_sequence_report_distinguishes_unsequenced_and_pending(stream):
    from collections import Counter
    md=SimpleNamespace(_streams={"btc":stream},_warm_streams={},_sequence_totals=Counter())
    stream.apply(snapshot("A"))
    h=market_data.MarketData.sequence_health(md)
    assert (h["tracked"],h["unsequenced"],h["awaiting"],h["pending"])==(0,1,1,0)
    stream.apply(delta("A",41))
    h=market_data.MarketData.sequence_health(md)
    assert (h["tracked"],h["unsequenced"],h["awaiting"])==(1,0,1)
    stream.apply(delta("A",43))
    h=market_data.MarketData.sequence_health(md)
    assert (h["tracked"],h["unsequenced"],h["awaiting"],h["pending"],h["gap"])==(0,0,2,1,1)


@pytest.mark.parametrize("old_ids", [None,'["oldA","oldB"]'])
def test_gamma_v2_uses_versioned_position_ids(old_ids):
    raw={"markets":[{"version":"v2", "clobTokenIds":old_ids, "positionIds":["newDown","newUp"],
                     "outcomes":'["Down","Up"]', "outcomePrices":'["0.3","0.7"]'}]}
    meta=market_data.parse_event(raw)
    assert list(zip(meta["outcomes"],meta["tokens"]))==[("Down","newDown"),("Up","newUp")]


def test_gamma_v1_uses_ctf_ids_even_when_both_exist():
    raw={"markets":[{"version":"v1", "clobTokenIds":'["oldA","oldB"]',
                    "positionIds":["newA","newB"], "outcomes":'["Up","Down"]'}]}
    assert market_data.parse_event(raw)["tokens"]==["oldA","oldB"]


@pytest.mark.parametrize("version,position_ids", [("v3",["a","b"]), ("v2",None),
    ("v2",'["a","b"]'),("v2",["a","a"]),("v2",["a"]),("v2",["a",True]),
    (None,["a","b"])])
def test_gamma_unsupported_or_malformed_version_fails_closed(version,position_ids):
    raw={"markets":[{"version":version, "clobTokenIds":'["oldA","oldB"]',
                    "positionIds":position_ids,"outcomes":'["Up","Down"]'}]}
    assert market_data.parse_event(raw) is None


def test_explicit_chainlink_optout_never_reads_keys_or_creates_streams(tmp_path,monkeypatch):
    from app import main
    from app.market_data import winner
    monkeypatch.setattr(config,"TOKEN","123456:fake-token")
    monkeypatch.setattr(config,"ADMIN_ID",1)
    monkeypatch.setattr(config,"DB_PATH",str(tmp_path/"test.sqlite3"))
    monkeypatch.setenv("PAPER_CHAINLINK_ENABLED","0")
    monkeypatch.setenv("PAPER_15M_COLLECT","1")
    monkeypatch.setenv("PAPER_15M_TWAP","1")
    monkeypatch.setenv("PAPER_5M_REFERENCE","1")
    monkeypatch.setenv("PAPER_ALT15","1")
    old_getenv=main.os.getenv
    def safe_getenv(name,*args):
        if name.startswith("POLYBOLT_"):
            raise AssertionError("disabled feed must not read keys")
        return old_getenv(name,*args)
    monkeypatch.setattr(main.os,"getenv",safe_getenv)
    def no_feed(*args,**kwargs):
        raise AssertionError("disabled feed must not create subscription")
    monkeypatch.setattr(main,"ChainlinkFeed",no_feed)
    monkeypatch.setattr(main.alt15,"AltFeed",no_feed)
    async def verify(ui):
        assert ui.chainlink_explicitly_disabled
        assert ui.chainlink_feed is None and ui.twap_feed is None
        assert ui.research15.chainlink_tick is None and ui.research15.twap_tick is None
        assert ui.research15.spot_tick is not None
        assert ui.alt15.feed is None
        assert ui._source5_text(1800).count("отключён (PAPER_CHAINLINK_ENABLED=0)") == 2
        # The same official settlement gate still rejects closed/price-only TWAP.
        meta={"closed":True,"outcomes":["Up","Down"],"prices":["1","0"],
              "resolution_source":"https://data.chain.link/streams/btc-usd-twap-60s-streams"}
        assert winner(meta) is None
        assert winner(meta|{"resolution_status":"resolved"})=="Up"
    monkeypatch.setattr(TelegramUI,"run",verify)
    asyncio.run(main.main())
