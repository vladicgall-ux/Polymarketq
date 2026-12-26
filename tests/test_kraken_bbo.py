import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
import pytest

from app import config, main
from app.bot import TelegramUI
from app.kraken_bbo import KrakenBBOShadow, SUBSCRIPTION, SOURCE
from app.kraken_shadow import KrakenShadow
from app.research import pack_snapshot
from app.fresh5 import shadow_coverage
from app import kraken_shadow as ks
from test_kraken_shadow import _FakeSocket, _SocketContext


def quote(stamp, bid=100, ask=102, **extra):
    return {'channel':'ticker','type':'update','data':[
        dict(symbol='BTC/USD', timestamp=datetime.fromtimestamp(stamp,timezone.utc).isoformat(),
             bid=bid, ask=ask, **extra)]}


def test_bbo_60_observed_seconds_only_and_midpoint():
    s=KrakenBBOShadow()
    for i in range(60):
        assert s.ingest(quote(1000+i+.1,100+i,102+i),1000+i+.2)==1
    v=s.snapshot(1060.)
    assert v['status']=='ready' and v['coverage_seconds']==60
    assert v['proxy_twap60_usd']==130.5 and v['latest_spot_usd']==160
    assert v['source']==SOURCE and v['proxy_only']
    assert v['price_kind']=='best_bid_offer_midpoint'
    assert s.snapshot(1062.5)['proxy_twap60_usd'] is None


def test_bbo_no_imputation_same_second_and_gap_reset():
    s=KrakenBBOShadow()
    for i in range(60):
        if i!=20:
            s.ingest(quote(1000+i+.1),1000+i+.2)
            s.ingest(quote(1000+i+.3,102,104),1000+i+.4)
    v=s.snapshot(1060)
    assert v['coverage_seconds']==59 and v['proxy_twap60_usd'] is None
    s.ingest(quote(1065.1),1065.2)
    assert s.snapshot(1066)['coverage_seconds']==1
    s.reset()
    assert s.snapshot(1066)['coverage_seconds']==0


def test_bbo_ignores_non_updates_and_rejects_bad_quotes():
    s=KrakenBBOShadow()
    assert s.ingest(quote(1000.1)|{'type':'snapshot'},1000.2)==0
    assert s.ingest({'channel':'heartbeat'},1000.2)==0
    assert s.ingest(quote(1000.1,103,102),1000.2)==0
    assert s.ingest(quote(1000.1,0,102),1000.2)==0
    assert s.ingest(quote(1000.1,True,102),1000.2)==0
    assert s.ingest(quote(1000.1,float('inf'),102),1000.2)==0
    assert s.ingest(quote(1001.),1000.2)==0
    assert s.ingest(quote(1000.1),1004.)==0
    assert s.snapshot(1004)['coverage_seconds']==0
    assert s.ingest(quote(1004.1),1004.2)==1
    assert s.ingest(quote(1004.0),1004.3)==0
    assert s.snapshot(1005)['coverage_seconds']==0


def test_source_report_separates_trade_and_bbo():
    trade=KrakenShadow()
    bbo=KrakenBBOShadow()
    assert bbo.ingest(quote(1000.1),1000.2)==1
    ui=SimpleNamespace(chainlink_feed=None,twap_feed=None,market_data=None,
                       kraken_shadow=trade,kraken_bbo=bbo,binance_spot_stream=None)
    out=TelegramUI._source5_text(ui,1001.)
    assert 'Kraken BTC/USD' in out and 'Kraken BBO midpoint' in out
    assert 'BBO Proxy 60с: 1/60' in out and 'не официальный Chainlink TWAP и не вход' in out
    assert '101.00 USD' in out
    assert 'Proxy 60с: 0/60' in out


@pytest.mark.parametrize('trigger,accepted',[('bbo',1),('trades',0),(None,0)])
def test_bbo_run_requires_confirmed_trigger(monkeypatch,trigger,accepted):
    now=datetime.now(timezone.utc).timestamp()
    result={'channel':'ticker','symbol':'BTC/USD'}
    if trigger is not None: result['event_trigger']=trigger
    ws=_FakeSocket([json.dumps({'method':'subscribe','success':True,'result':result,'req_id':1}),
                    json.dumps(quote(now-.1))])
    monkeypatch.setattr(ks,'connect',lambda *_args,**_kwargs:_SocketContext(ws))
    original_sleep=asyncio.sleep
    async def cancel_backoff(delay):
        if delay==0: return await original_sleep(0)
        raise asyncio.CancelledError
    monkeypatch.setattr(ks.asyncio,'sleep',cancel_backoff)
    s=KrakenBBOShadow()
    with pytest.raises(asyncio.CancelledError): asyncio.run(s.run())
    assert json.loads(ws.sent[0])==SUBSCRIPTION
    assert s.snapshot()['counts'].get('ticks_accepted',0)==accepted


def test_journal_never_mix_trade_with_bbo():
    common=dict(open_price=99,spot=100,sigma=.01,source='Binance WS',up_asks=[],down_asks=[],
                cfg={'fee_pct':0.,'slippage':0.},elapsed=75,acquisition_ms=1,event_ms=1,blocked=False)
    obs={'source':SOURCE,'status':'ready','latest_spot_usd':101,
         'proxy_twap60_usd':100,'coverage_seconds':60,'proxy_only':True}
    old=json.loads(pack_snapshot(**common))
    a=json.loads(pack_snapshot(**common,kraken_bbo=obs))
    b=json.loads(pack_snapshot(**(common|{'spot':102}),kraken_bbo=obs|{'latest_spot_usd':103}))
    assert 'kraken_bbo' not in old and 'kraken_shadow' not in a
    assert {k:v for k,v in a.items() if k!='kraken_bbo'}==old
    r=('BTC',0,{75000:json.dumps(a),80000:json.dumps(b)},None,None)
    assert shadow_coverage([(r,(75000,80000))])==(0,0,0,0,0)
    assert shadow_coverage([(r,(75000,80000))],'kraken_bbo')==(1,1,1,1,1)


def test_main_wires_flag_and_default_off(tmp_path,monkeypatch):
    assert SUBSCRIPTION['params']=={'channel':'ticker','symbol':['BTC/USD'],'event_trigger':'bbo','snapshot':False}
    monkeypatch.setattr(config,'TOKEN','123456:fake-token')
    monkeypatch.setattr(config,'ADMIN_ID',1)
    monkeypatch.setattr(config,'DB_PATH',str(tmp_path/'test.sqlite3'))
    monkeypatch.setenv('PAPER_KRAKEN_SHADOW','0')
    monkeypatch.setenv('PAPER_CHAINLINK_ENABLED','0')
    monkeypatch.setenv('PAPER_KRAKEN_BBO_SHADOW','1')
    constructed=[]
    class Shadow:
        def __init__(self): constructed.append(self)
        async def run(self): await asyncio.Event().wait()
    monkeypatch.setattr(main,'KrakenBBOShadow',Shadow)
    async def verify(ui):
        assert ui.kraken_shadow is None and ui.kraken_bbo is constructed[0]
        assert ui.chainlink_feed is None and ui.twap_feed is None
        assert any(t.get_coro().__qualname__.endswith('Shadow.run') for t in asyncio.all_tasks())
    monkeypatch.setattr(TelegramUI,'run',verify)
    asyncio.run(main.main())
    monkeypatch.delenv('PAPER_KRAKEN_BBO_SHADOW')
    async def disabled(ui):
        assert ui.kraken_bbo is None and len(constructed)==1
    monkeypatch.setattr(TelegramUI,'run',disabled)
    asyncio.run(main.main())


def test_quote_state60_is_separate_and_receive_causal():
    s=KrakenBBOShadow()
    # True BBO updates every two seconds. A quote-state estimate uses only
    # bounded recent known prices while strict sample coverage stays <60.
    for i in range(-2,61,2):
        s.ingest(quote(1000+i-.1,100,102),1000+i)
    v=s.snapshot(1060.)
    assert v['coverage_seconds']<60 and v['proxy_twap60_usd'] is None
    assert v['state_coverage_s']==60 and v['state_twap60_usd']==pytest.approx(101.)
    assert v['proxy_only']
    # As-of time before the last received tick must not look into future data.
    assert s.snapshot(1059.)['state_twap60_usd'] is None
    s.reset()
    assert s.snapshot(1060.)['state_twap60_usd'] is None


def test_quote_state_never_spans_gap_or_stale_quote():
    s=KrakenBBOShadow()
    for i in range(0,61):
        if i not in (20,21,22,23):
            s.ingest(quote(1000+i-.1),1000+i)
    v=s.snapshot(1060.)
    assert v['state_coverage_s']<60 and v['state_twap60_usd'] is None
    assert s.snapshot(1065.)['state_twap60_usd'] is None


def test_quote_state_uses_receive_time_and_age_not_retroactive_timestamps():
    s=KrakenBBOShadow()
    # A two-second delayed quote only becomes available on receipt.
    for i in range(-1,60):
        s.ingest(quote(1000+i-2.,100,102),1000+i)
    v=s.snapshot(1060.)
    assert v['state_twap60_usd']==pytest.approx(101.)
    # An arrival with a lag close to 3s has much less than a second of valid
    # remaining state lifetime, so gaps remain instead of imputing seconds.
    s=KrakenBBOShadow()
    for i in range(-1,60):
        s.ingest(quote(1000+i-2.9),1000+i)
    assert s.snapshot(1060.)['state_twap60_usd'] is None
