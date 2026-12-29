import json
import time
from app import smart_window5 as smart
from app.db import DB
from app.market_flow5 import MarketFlow5
from app.order_book_stream import OrderBookStream

START=smart.START*1000


def frame(t, up=.45, dn=.56, size=100):
    seen=t-100
    return {'up_asks':[[up,size],[round(up+.01,2),100]],'down_asks':[[dn,100],[round(dn+.01,2),100]],
            'book_seen_ms':{'up':seen,'down':seen},'bid_snapshot':{'up':[seen,[[round(up-.01,2),100]]], 'down':[seen,[[round(dn-.01,2),100]]]}}


def payload(t,up=.45,dn=.56,size=100):
    return {'v':1,'legacy':frame(t,up,dn,size),'verified':None,'fee':[.05,1.],
            'features':{'v':1,'state':'normal','prev5':-.8,'last5':-.9,'body1':-.7},
            'probabilities':{'point':.6,'twap_proxy':.7,'book_mid':.5}}


def triple(start=START,i=0,size=100):
    times=[start+(smart.PHASES[i]*1000)+100,start+(smart.PHASES[i]+6)*1000+100,start+(smart.PHASES[i]+7)*1000+400]
    return [(t,payload(t,up=up,dn=dn,size=size)) for t,up,dn in zip(times,(.45,.46,.46),(.56,.55,.55))]


def window(asset='BTC',start=START,all_pairs=True,winner='up',known=None):
    return smart.Window(asset,start,{3*i+j:f for i in range(3 if all_pairs else 1) for j,f in enumerate(triple(start,i))},winner,known if known is not None else start//1000+310)


def test_fixed_slots_and_no_future_frame():
    e=smart.START
    assert smart.slot_for(e,e+75.999)==0
    assert smart.slot_for(e,e+76)==None
    assert smart.slot_for(e,e+81.0)==1
    assert smart.slot_for(e,e+82.249)==None
    assert smart.slot_for(e,e+82.25)==2
    assert smart.slot_for(e,e+105)==3
    assert smart.slot_for(e,e+142.25)==8
    assert smart.slot_for(e,e+145)==None
    a=smart.replay([window()],e+82,3,10,True)
    assert not a.trace


def test_full_depth_recheck_and_price():
    pair=triple(size=8)
    assert smart.attempt(pair,9.,1,False)[1]=='лучший уровень меньше 9 акций'
    trade,reason=smart.attempt(pair,9.,10,False)
    assert trade is not None and reason is None and trade[-1]==pair[-1][0]
    assert trade[1]>0
    t,p=pair[-1];p['legacy']=frame(t,.50,.51,100)
    assert smart.attempt(pair,9.,10,False)[1]=='рост ask больше 2¢'


def test_recheck_requires_current_book_and_min_time():
    pair=triple()
    t,p=pair[-1];p['legacy']['book_seen_ms']['up']=pair[1][0]-1
    assert smart.attempt(pair,9.,10,False)[1]=='стакан после задержки не подтверждён'
    t,p=pair[-1];pair[-1]=(pair[1][0]+249,p)
    assert smart.attempt(pair,9.,10,False)[1]=='интервал/повторная проверка'


def test_verified_fallback_not_quote_shopping():
    pair=triple();t,p=pair[1]
    p['verified']=frame(t,.48,.53)
    a=smart.attempt(pair,9,10,True);b=smart.attempt(pair,9,10,False)
    assert a==b and a[0] is not None
    p['legacy']['book_seen_ms']['up']=t-2500
    assert smart.attempt(pair,9,10,False)[1]=='второй стакан не подтверждён'
    p['verified']=frame(t,.46,.55)
    assert smart.attempt(pair,9,10,True)[0] is not None


def test_attempt_multiple_no_duplicate_and_no_cross_asset_competition():
    btc=window();eth=window('ETH')
    now=smart.START+400
    a=smart.replay([eth,btc],now,3,10,True)
    assert len(a.trace)==1 and a.trace[0][0]=='BTC'
    assert a.opens['ETH']==0 and len(a.result.closed)==1
    assert a.result.balance>300
    # A rejected first pair is allowed a later fixed chance, not duplicate.
    btc.frames[1][1]['legacy']=None
    b=smart.replay([btc],now,3,10,True)
    assert len(b.trace)==1 and b.trace[0][-1]==1
    # In a later market, known outcome has not yet been received: cannot enter.
    btc=window(known=smart.START+700)
    nxt=window('ETH',START+300000)
    b=smart.replay([btc,nxt],smart.START+650,3,10,False)
    assert len(b.trace)==1 and b.result.opened is not None


def test_quiet_seconds_bracketed_by_contiguous_ids_are_not_packet_loss():
    m=MarketFlow5()
    for i,sec in enumerate([100,101,102,103,105,106,107,109,110,111,112]):
        m.ingest('BTC',sec+.1,sec+.2,100.,1.,i%2==0,i+1)
    assert m.snapshot('BTC',112.9)['status']=='gap'
    v=m.snapshot_contiguous('BTC',112.9)
    assert v['status']=='ok' and v['trade_seconds']==8 and v['quiet_seconds']==2 and v['coverage']==10
    m.ingest('BTC',113.1,113.2,100.,1.,True,100)
    assert m.snapshot_contiguous('BTC',113.9)['status']=='gap'


def bare_stream():
    a=OrderBookStream.__new__(OrderBookStream)
    a.tokens=('U','D');a.on_update=None;a.books={};a.bids={};a.updated_at={};a.bid_updated_at={};a.ask_source_ms={};a.bid_source_ms={};a.sequence={};a._ask_order={};a._bid_top={};a.resync={};a.sequence_counts={'gap':0,'duplicate':0,'recovered':0}
    return a


def test_numbered_full_then_bid_delta_verifies_unchanged_ask_only_with_matching_top():
    x=bare_stream();now=int(time.time()*1000)
    x.apply({'event_type':'book','asset_id':'U','timestamp':str(now-2300),'epoch':'x','seq':8,'asks':[{'price':'.51','size':'100'}],'bids':[{'price':'.49','size':'100'}]})
    ch={'asset_id':'U','epoch':'x','seq':9,'side':'BUY','price':'.49','size':'90','best_ask':'.51','best_bid':'.49'}
    x.apply({'event_type':'price_change','timestamp':str(now-100),'price_changes':[ch]})
    assert x.ask_source_ms['U']==now-2300 and x.verified_state['U'][1]==now-100
    x.apply({'event_type':'price_change','timestamp':str(now),'price_changes':[dict(ch,seq=10,best_ask='.50')]})
    assert 'U' not in x.verified_state
    x.apply({'event_type':'price_change','timestamp':str(now),'price_changes':[dict(ch,seq=11)]})
    assert 'U' not in x.verified_state


def test_smart_journal_duplicate_and_report_preserves_existing(tmp_path):
    path=tmp_path/'paper.sqlite3';db=DB(path,300);s=smart.Sampler();slug=f'btc-updown-5m-{smart.START}'
    w=window(all_pairs=False)
    # Existing public log is only used for the known official outcome.
    db.log_market(slug,'BTC',smart.START+300,15,smart.START*1000+75000,.5,'{}')
    for slot,(t,p) in w.frames.items():
        assert s.due(slug,'BTC',smart.START,t/1000)==slot
        s.record(db,slug,'BTC',smart.START,slot,t/1000,p)
        assert s.due(slug,'BTC',smart.START,t/1000) is None
        db.log_smart5(slug,'BTC',smart.START+300,slot,t,'{}')
    db.finalize_market_log(slug,smart.START+300,smart.START+310,'Up')
    rows=smart.rows_for(path,smart.START+400)
    assert len(rows)==1 and len(rows[0].frames)==3 and rows[0].winner=='up'
    before=dict(db.state())
    report=smart.report(path,smart.START+400)
    assert '1/1 побед' in report and dict(db.state())==before
    db.prune_market_log(smart.START+301)
    assert not smart.rows_for(path,smart.START+400)


def test_twap_approximation_not_a_trade_gate():
    assert smart.p_twap_proxy(100,100,.001,219)==.5
    assert smart.p_twap_proxy(101,100,.001,219)>smart.norm_cdf(__import__('math').log(1.01)/(.001*__import__('math').sqrt(219)))
    assert smart.p_twap_proxy(100,100,.001,59) is None


def test_engine_records_all_fixed_phases_and_legacy_balance_untouched(tmp_path,monkeypatch):
    import asyncio,sqlite3
    from app.engine import Engine
    from app.runtime import Runtime
    from app.settings import Settings
    from app.strategy import AdaptiveStrategy
    from test_adaptive5 import bars
    from test_engine import FakeMD, Notes
    e=smart.START;clock=[e]
    class Feed:
        async def klines(self,asset):
            value=bars(e)
            if clock[0]>=e+120:
                value=value[1:] # exchange drops oldest bar at next closed minute
                value.append({'t':e+120,'o':value[-1]['c'],'c':value[-1]['c']})
            return value
        def uses_binance(self,asset):return True
    class Market(FakeMD):
        async def event(self,slug):
            meta=await super().event(slug);asset=slug.split('-')[0]
            return dict(meta,resolution_source=f'https://data.chain.link/streams/{asset}-usd-twap-60s-streams')
        async def book_asks(self,token):return [(.45 if token=='U' else .56,100)]
        def book_seen_ms(self,token):return int(clock[0]*1000)-10
        def book_bids_snapshot(self,token):return (int(clock[0]*1000)-10,[(.44 if token=='U' else .55,100)])
    db=DB(tmp_path/'smart-engine.db',300);db.pause(True);settings=Settings(db)
    settings.set('assets','BTC,ETH');eng=Engine(db,settings,Market(),Feed(),AdaptiveStrategy(),Notes(),Runtime())
    monkeypatch.setattr('time.time',lambda:clock[0])
    async def go():
        for phase in smart.PHASES:
            for sec in (phase+.1,phase+6.1,phase+7.4):
                clock[0]=e+sec
                for asset in smart.ASSETS:
                    await eng.process_asset(asset,e,clock[0],settings.all())
    asyncio.run(go())
    with sqlite3.connect(db.path) as c:
        rows=c.execute('SELECT asset,slot,snapshot FROM market_log_smart5 ORDER BY asset,slot').fetchall()
    assert len(rows)==18,[(a,s) for a,s,_ in rows]
    assert all(json.loads(raw)['features']['v']==1 for _,_,raw in rows)
    assert all(json.loads(raw)['probabilities']['book_mid'] is not None for _,_,raw in rows)
    assert db.state()['balance']==300 and not db.open_trades()
    assert len(smart.rows_for(db.path,e+160))==2


def test_sampler_keeps_first_minute_features_after_rolling_buffer_and_never_crosses_markets():
    from test_adaptive5 import bars
    e=smart.START;s=smart.Sampler();a=f'btc-updown-5m-{e}';b=f'eth-updown-5m-{e}'
    raw=bars(e);late=raw[1:]+[{'t':e+120,'o':raw[-1]['c'],'c':raw[-1]['c']}]
    assert smart.first_minute_features(late,e) is None
    assert s.due(a,'BTC',e,e+75.1)==0
    feature=s.feature_for(a,e,raw);assert feature is not None
    assert s.due(a,'BTC',e,e+135.1)==6 and s.feature_for(a,e,late)==feature
    assert s.due(b,'ETH',e,e+135.1)==6 and s.feature_for(b,e,late) is None
    assert s.due(a,'BTC',e+300,e+375.1)==0 and s.feature_for(a,e+300,late) is None


def test_ask_study_relaxes_only_growth_limit():
    p=triple(); t,a=p[1]; a['legacy']=frame(t,.49,.52)
    t,a=p[2]; a['legacy']=frame(t,.50,.51)
    assert smart.attempt(p,9,10,True)[1]=='рост ask больше 2¢'
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[0] is not None
    a['legacy']['book_seen_ms']['up']=p[1][0]-1
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[1]=='стакан после задержки не подтверждён'
    p=triple(); t,a=p[1]; a['legacy']=frame(t,.53,.48)
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[1]=='рост ask больше 6¢'
    p=triple(); p[1][1]['fee']=None
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[1]=='комиссия отсутствует/изменилась'
    p=triple(); t,a=p[2]; a['legacy']=frame(t,.40,.61)
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[0] is not None
    p=triple(); t,a=p[1]; a['legacy']=frame(t,.44,.57)
    assert smart.attempt(p,9,10,True,max_ask_growth=.06)[1]=='нет подтверждения стаканом'


def test_ask_study_is_forward_only_and_does_not_change_old_replay():
    e=smart.ASK_STUDY_START*1000
    before=window(start=e-300000)
    after=window(start=e)
    end=window(start=smart.ASK_STUDY_END*1000)
    for i in range(3):
        t,a=after.frames[3*i+1]; a['legacy']=frame(t,.49,.52)
        t,a=after.frames[3*i+2]; a['legacy']=frame(t,.50,.51)
    now=smart.ASK_STUDY_START+400
    original=smart.replay([before,after],now,3,10,True)
    common,variants=smart.ask_study([before,after,end],now)
    assert common==[after]
    assert len(variants[0][1].trace)==0 and len(variants[1][1].trace)==1
    assert len(variants[1][1].result.closed)==1
    assert variants[0][1].result.balance==300
    assert original.trace==smart.replay([before,after],now,3,10,True).trace
    assert len(original.trace)==1 and original.trace[0][1]==before.start
    assert 'Smart ASK ≤6¢: 1/1' in '\n'.join(smart.ask_study_report([before,after,end],now))
    assert len(smart.ask_study([before,after],smart.ASK_STUDY_START-1)[1][1][1].trace)==0


def test_paired_flow_quality_same_causal_observations():
    ws=[]
    for i,(imbalance,pm,winner) in enumerate(((.3,.6,'up'),(-.3,.6,'down'),(-.2,.4,'up'),(0,.6,'up'),(.3,.5,'up'),(.3,.6,'up'))):
        w=window(start=START+i*300000,winner=winner,known=smart.START+i*300+(10000 if i==5 else 310))
        t,p=w.frames[0];p['probabilities']['book_mid']=pm
        p['flow2']={'v':2,'status':'ok' if imbalance else 'neutral','imbalance':imbalance,'coverage':10,'observed_ms':t,'end':t//1000-1}
        ws.append(w)
    results='\n'.join(smart.flow_quality(ws,smart.START+2000))
    assert 'BTC: общих известных 3/6; направление flow2 2/3, разворот 2/3, mid стакана 1/3' in results
    assert 'согласны 1, верны 1; расходятся 2, flow2 верен 1, разворот верен 1' in results
    assert 'нет известного исхода 1' in results and 'нейтральный flow2 1' in results
    assert 'отсутствует однозначное сравнение 1' in results
    # Future timestamps and the same window twice cannot inflate accuracy.
    t,p=ws[0].frames[0];p['flow2']['observed_ms']=t+1
    assert 'общих известных 2/6' in '\n'.join(smart.flow_quality(ws,smart.START+2000))
    import pytest
    with pytest.raises(ValueError): smart.flow_quality(ws+[ws[0]],smart.START+2000)
