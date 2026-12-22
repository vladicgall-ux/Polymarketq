import asyncio
import json
import math
import sqlite3
import time
from types import SimpleNamespace
import httpx
import pytest

from app import config, market_data, order_book_stream, research
from app.db import DB
from app.engine import Engine
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy
from test_engine import FakeFeed, Notes

def test_settlement_needs_terminal_noncontradictory_result():
    good={"closed":True,"resolution_status":"resolved","outcomes":["Up","Down"],"prices":[0,1]}
    assert market_data.winner(good)=="Down"
    for extra in ({"closed":False},{"resolution_status":"active"},{"prices":[.01,.99]},
                  {"prices":[1,1]},{"prices":[float("nan"),1]},{"prices":[0,1,0]},
                  {"outcomes":["Yes","No"]}):
        assert market_data.winner(good|extra) is None

def test_stale_ws_uses_bounded_rest_instead_of_waiting_for_12_seconds(monkeypatch):
    async def go():
        now=time.time()*1000
        requests=[]
        def http(req):
            requests.append(req)
            return httpx.Response(200,json={"asset_id":"A","timestamp":str(round(now)),"asks":[{"price":".42","size":"50"}],
                                           "bids":[{"price":".4","size":"80"}]})
        md=market_data.MarketData()
        await md.client.aclose()
        md.client=httpx.AsyncClient(transport=httpx.MockTransport(http))
        # a WS cache still considers this book alive but research requires <=2s
        stream=SimpleNamespace(asks=lambda token:[(.35,100)],updated_at={"A":time.monotonic()-5})
        md._streams["btc"]=stream
        try:
            assert await md.book_asks("A")==[(.42,50.)]
            assert await md.book_asks("A")==[(.42,50.)]
            assert len(requests)==1
            assert abs(md.book_seen_ms("A")-now)<=2
            assert md.book_bids_snapshot("A")[1]==[(.4,80.0)]
        finally:
            md._streams.clear()
            await md.close()
    asyncio.run(go())

@pytest.mark.parametrize('bad_timestamp',[None,'bad',0,1,float('nan')])
def test_rest_does_not_invent_exchange_timestamp(bad_timestamp):
    async def go():
        md=market_data.MarketData()
        await md.client.aclose()
        md.client=httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(200,json={
            "asset_id":"A","timestamp":bad_timestamp if not isinstance(bad_timestamp,float) else "nan",
            "asks":[{"price":".42","size":"5"}]})))
        try:
            await md.book_asks("A")
            stamp=md.book_seen_ms("A")
            assert stamp is None or stamp==1
            assert md.book_bids_snapshot("A") is None
        finally:await md.close()
    asyncio.run(go())

def test_older_ws_delta_cannot_refresh_book_and_bid_has_own_time(monkeypatch):
    async def go():
        async def idle(self):pass
        monkeypatch.setattr(order_book_stream.OrderBookStream,"run",idle)
        b=order_book_stream.OrderBookStream(["A"])
        try:
            b.apply({"event_type":"book","asset_id":"A","timestamp":"10000",
                "asks":[{"price":".45","size":"50"}],"bids":[{"price":".43","size":"60"}]})
            before=b.updated_at["A"]
            b.apply({"event_type":"price_change","timestamp":"9999","price_changes":[
                {"asset_id":"A","side":"SELL","price":".45","size":"0"}]})
            assert b.books["A"]=={.45:50.} and b.updated_at["A"]==before
            b.apply({"event_type":"price_change","timestamp":"10001","price_changes":[
                {"asset_id":"A","side":"BUY","price":".44","size":"20"}]})
            assert b.bids["A"][.44]==20 and b.bid_source_ms["A"]==10001
            assert b.ask_source_ms["A"]==10000 and b.updated_at["A"]==before
        finally:await b.task
    asyncio.run(go())

def test_delayed_ws_source_time_falls_back_to_rest():
    async def go():
        md=market_data.MarketData()
        await md.client.aclose()
        now=time.time()*1000
        md.client=httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(200,json={
            "asset_id":"A","timestamp":int(now),"asks":[{"price":".42","size":"10"}]})))
        md._streams["btc"]=SimpleNamespace(asks=lambda t:[(.2,100)],updated_at={"A":time.monotonic()},ask_source_ms={"A":now-3500})
        try:
            assert await md.book_asks("A")==[(.42,10.)]
        finally:
            md._streams.clear();await md.close()
    asyncio.run(go())

def test_new_bid_data_is_optional_separate_from_signal():
    args=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[],down_asks=[],cfg={'fee_pct':1,'slippage':.02},elapsed=75,acquisition_ms=2,event_ms=None,blocked=False)
    orig=json.loads(research.pack_snapshot(**args));bid={"up":[123,[[.4,80]]],"down":None}
    after=json.loads(research.pack_snapshot(**args,bid_snapshot=bid))
    assert after.pop("bid_snapshot")==bid and after==orig

def test_transaction_respects_pause_and_max_open(tmp_path):
    db=DB(tmp_path/'wallet.db',300)
    t=dict(slug="a",asset="BTC",side="Up",shares=20,stake=9,entry=.44,fee=.2,opened_ts=100,end_ts=400)
    db.pause(True);assert db.open_trade(t,max_open=1) is None
    db.pause(False);assert db.open_trade(t,max_open=1)
    assert db.open_trade(t|{"slug":"b"},max_open=1) is None
    assert db.open_trade(t|{"slug":"c","stake":float('nan')},max_open=2) is None
    assert db.state()["balance"]==291 and len(db.open_trades())==1

def test_background_resolves_two_recent_markets_concurrently_and_uses_actual_receipt(tmp_path,monkeypatch):
    async def go():
        start=1_800_000_000;end=start+300;now=end+6
        clock=[now]
        monkeypatch.setattr(time,"time",lambda:clock[0])
        db=DB(tmp_path/'research.db',300);db.pause(True)
        btc=f"btc-updown-5m-{start}";eth=f"eth-updown-5m-{start}"
        for asset,slug in [("BTC",btc),("ETH",eth)]:
            db.log_market(slug,asset,end,15,start*1000+75000,.5,"{}")
        entered=asyncio.Event();release=asyncio.Event();other=asyncio.Event()
        class MD:
            async def resolve(self,slug):
                if slug==btc:
                    entered.set();await release.wait()
                else:
                    other.set()
                return "Up"
        eng=Engine(db,Settings(db),MD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
        task=asyncio.create_task(eng.settle(now,Settings(db).all(),background=True))
        await asyncio.wait_for(entered.wait(),1)
        await asyncio.wait_for(other.wait(),1)
        clock[0]=now+4.25
        release.set();await asyncio.wait_for(task,1)
        with sqlite3.connect(db.path) as c:
            found=dict(c.execute("select slug,known_ts from market_log_outcomes"))
        assert found=={btc:now+5,eth:now}
        assert db.state()["paused"] and not db.open_trades()
    asyncio.run(go())
