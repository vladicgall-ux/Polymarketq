import asyncio
import math
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from aiogram.types import Message
from app import config, market_data, fresh5
from app.bot import Guard
from test_adaptive5 import feature
from test_combined5 import consistent_row as row

def test_outcome_labels_fail_closed():
    good={"slug":"btc-updown-5m-1800","markets":[{"clobTokenIds":["a","b"],"outcomes":["Up","Down"],"closed":False}]}
    assert market_data.parse_event(good)['tokens']==['a','b']
    for override in ({"outcomes":None},{"outcomes":["Up","Yes"]},
                     {"outcomes":["Up","Down","Other"]},{"clobTokenIds":["a","a"]},
                     {"clobTokenIds":["a",None]},{"clobTokenIds":["a","b","c"]},{"closed":"false"}):
        assert market_data.parse_event(good|{"markets":[good['markets'][0]|override]}) is None
    assert market_data.parse_event(good|{"markets":good['markets']*2}) is None
    assert market_data.parse_event(good|{"markets":[good['markets'][0]|{"slug":"other"},
                                                     good['markets'][0]|{"slug":good['slug']} ]})['tokens']==['a','b']

@pytest.mark.parametrize('bad',[float('nan'),float('inf'),0.,-3.])
def test_config_invalid_bankroll(monkeypatch,bad):
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr(config,'MODE','paper')
    monkeypatch.setattr(config,'ADMIN_ID',123)
    monkeypatch.setattr(config,'START_BALANCE',bad)
    with pytest.raises(RuntimeError):config.validate()

def test_unknown_sender_does_not_consume_admin_rate_cache():
    hits=[]
    ui=SimpleNamespace(admin_id=lambda:123,rate_ok=lambda uid:hits.append(uid) or True)
    handler=AsyncMock()
    def event(uid,chat_type='private'):
        return Message.model_validate({'message_id':1,'date':1,'chat':{'id':1,'type':chat_type},
          'from':{'id':uid,'is_bot':False,'first_name':'T'},'text':'/quality5'})
    async def go():
        guard=Guard(ui)
        await guard(handler,event(44),{})
        await guard(handler,event(123,'group'),{})
        await guard(handler,event(123),{})
    asyncio.run(go())
    assert hits==[123] and handler.await_count==1

def test_quality_wallet_daily_cap_and_new_day():
    s=fresh5.START
    loss=[row(s+i*300,'down') for i in range(10)]
    r=fresh5.replay(loss,s+3000,'BTC',execution=True,wait=True)
    assert len(r.closed)==2 and r.balance>=282
    assert r.skips['дневной лимит потери/отдачи пика']==8
    nextday=row(s+86400,'up')
    r=fresh5.replay(loss+[nextday],s+86800,'BTC',execution=True,wait=True)
    assert len(r.closed)==3

def test_all_final_prices_and_rising_quote_bound():
    # Exercise complete signal→execution over many deterministic price/shift combinations.
    tested=accepted=0
    for p in (.20,.23,.24,.25,.27,.39,.42,.55,.64,.65,.66,.68,.69,.70):
        for delta in (-.03,-.01,0,.005,.01,.02,.021,.04):
            _,s,ss,*_=row(fresh5.START,price=p,shift=delta)
            result,_=fresh5.entry(s,ss,9,execution=True)
            tested+=1
            if result is None:continue
            accepted+=1
            assert .27-1e-10 <= 9/result[1] <= .70+1e-10
            assert delta<=.02+1e-9 and result[2]==s+81000
    assert tested==112 and 0<accepted<tested

def test_quality_rejects_small_body_and_inconsistent_sign():
    _,s,samples,*_=row(fresh5.START,feat=feature(state='calm',z15=.1,z5=.1,body=-.01))
    assert fresh5.entry(s,samples,9,execution=True)[1]=='сигнал: слабая первая минута'
    _,s,samples,*_=row(fresh5.START)
    import json
    f=json.loads(samples[75000]);f['vol5']=['normal','down']
    samples[75000]=json.dumps(f)
    assert fresh5.entry(s,samples,9,execution=True)[1]=='сигнал: несогласованные признаки свечи'

def test_actual_market_tradability_flags():
    base={"clobTokenIds":["a","b"],"outcomes":["Up","Down"],"active":True,
          "closed":False,"archived":False,"acceptingOrders":True,"enableOrderBook":True,
          "resolutionStatus":"active"}
    event=lambda flags:{"slug":"btc-updown-5m-1800","markets":[base|flags]}
    assert market_data.parse_event(event({}))['tradable']
    for flags in ({"acceptingOrders":False},{"enableOrderBook":False},{"active":False},
                  {"archived":True},{"closed":True},{"resolutionStatus":"resolved"}):
        assert not market_data.parse_event(event(flags))['tradable']

def test_prewarmed_not_tradable_is_refreshed(monkeypatch):
    async def go():
        clock=[100.]
        monkeypatch.setattr(market_data.time,'time',lambda:clock[0])
        md=market_data.MarketData()
        slug='btc-updown-5m-1800'
        md._cache[slug]=(100.,{'closed':False,'tradable':False})
        calls=[]
        async def event(s):
            calls.append(s)
            return {'closed':False,'tradable':True}
        monkeypatch.setattr(md,'_event',event)
        monkeypatch.setattr(md,'_subscribe',lambda *args:None)
        try:
            assert not (await md.event(slug))['tradable'] and not calls
            clock[0]=102.1
            assert (await md.event(slug))['tradable'] and calls==[slug]
        finally:await md.close()
    asyncio.run(go())

def test_official_twap_without_resolution_status_not_settled():
    m={'closed':True,'resolution_status':None,'outcomes':['Up','Down'],'prices':[1,0],
       'resolution_source':'https://data.chain.link/streams/btc-usd-twap-60s-streams'}
    assert market_data.winner(m) is None
    assert market_data.winner(m|{'resolution_status':'resolved'})=='Up'

def test_duplicate_depth_is_not_fake_liquidity():
    _,s,samples,*_=row(fresh5.START)
    import json
    f=json.loads(samples[81000]);f['up_asks']=[[.42,10],[.42,100]]
    samples[81000]=json.dumps(f)
    assert fresh5.entry(s,samples,9,execution=True)[0] is None
    assert market_data.parse_asks({'asks':[{'price':'.42','size':'9'},{'price':'.42','size':'20'}]})==[]
