from dataclasses import replace
import json
from app import regime_forward5 as r
from app.db import DB


def rows(epoch,asset='BTC',winner='up',known=None,p=.80,state='calm',trend=False,body=.8):
    out=[];slug=f'{asset.lower()}-updown-5m-{epoch}'
    for t in (76,82):
        stamp=(epoch+t)*1000
        f={'book_seen_ms':{'up':stamp-100,'down':stamp-100},'bid_snapshot':{'up':[stamp-100,[[.39,50]]],'down':[stamp-100,[[.58,50]]]},'up_asks':[[.41,50]],'down_asks':[[.60,50]],'fee_schedule':[.05,1], 'spot_guard':False,
           'adaptive5':{'v':1,'state':state,'z5':2 if trend else .2,'z15':2 if trend else .2,'e5':.7,'e15':.5,'body':body}}
        out.append({'slug':slug,'asset':asset,'end_ts':epoch+300,'observed_ms':stamp,'snapshot':json.dumps(f),'p_up':p,'winner':winner,'known_ts':epoch+301 if known is None else known})
    return out


def obs(epoch,**kw):
    rs=rows(epoch,**kw);return r.observation(rs[0]['asset'],rs[0]['slug'],epoch+300,rs,epoch+10000)


def test_first_frame_and_fresh_second_are_fixed():
    a=rows(r.START);b=dict(a[0]);f=json.loads(b['snapshot']);f['book_seen_ms']['up']-=3000;b['snapshot']=json.dumps(f)
    assert r.observation('BTC',a[0]['slug'],r.START+300,[b,*a[1:]],r.START+400) is None
    a[1]['snapshot']=b['snapshot'];o=r.observation('BTC',a[0]['slug'],r.START+300,a,r.START+400)
    assert o is not None and o.second is None
    o=obs(r.START);assert o.regime=='calm' and o.probs[0]<o.probs[1]
    assert r.simulation_fill(o,.8,3.)[0][0]=='up'
    assert r.simulation_fill(o,.45,3.)[0] is None
    assert r.simulation_fill(obs(r.START,state='high'),.8,3.)[0] is None


def test_training_is_isolated_by_asset_regime_and_known_time():
    history=[obs(r.START-(i+2)*300) for i in reversed(range(r.MIN_TRAIN))]
    current=obs(r.START)
    late=replace(history[0],known=current.stamp//1000)
    check=list(r.forecasts([late,*history[1:],current],r.START+1000))
    assert check[0][1] is None and check[0][2]==r.MIN_TRAIN-1
    check=list(r.forecasts([*history,current],r.START+1000))
    assert check[0][1]==1 and check[0][2]==r.MIN_TRAIN
    assert list(r.forecasts([*history,replace(current,winner='down')],r.START+1000))[0][1:]==check[0][1:]
    eth=obs(r.START,asset='ETH');trend=obs(r.START,trend=True)
    assert list(r.forecasts([*history,eth],r.START+1000))[0][1] is None
    assert list(r.forecasts([*history,trend],r.START+1000))[0][1] is None


def test_training_disables_expert_when_latest_regime_reverses():
    h=[obs(r.START-(i+2)*300,winner='up') for i in reversed(range(60))]
    assert r.choose(h)==1
    h=[*h[:-20],*(replace(x,winner='down') for x in h[-20:])]
    assert r.choose(h) in (0,4) and r.choose(h)!=1


def test_virtual_stake_and_outcome_delay_no_future_training():
    history=[obs(r.START-(i+2)*300) for i in reversed(range(r.MIN_TRAIN))]
    x=obs(r.START,known=r.START+700); y=obs(r.START+300); z=obs(r.START+600)
    report=r.evaluate([*history,x,y,z],r.START+1000)
    for arm in ('static','adaptive'):
        v=report['BTC',arm];assert len(v.result.closed)==1
        assert v.result.closed[0][1]==3.
        assert v.skips['предыдущая позиция не рассчитана']==2
    assert report['ETH','adaptive'].result.balance==300.


def test_database_read_only_and_no_historical_portfolio(tmp_path):
    path=tmp_path/'paper.sqlite3';db=DB(path,300)
    for ep in [r.START-600,r.START]:
        for row in rows(ep):
            db.log_market(row['slug'],'BTC',row['end_ts'],(row['observed_ms']//1000-ep)//5,row['observed_ms'],row['p_up'],row['snapshot'])
        db.finalize_market_log(row['slug'],row['end_ts'],row['known_ts'],row['winner'].title())
    before=path.read_bytes();s=r.report(path,r.START+600)
    assert 'BTC · новых пригодных окон 1' in s and 'мало прошлых исходов' in s
    assert 'ETH · новых пригодных окон 0' in s
    assert path.read_bytes()==before and db.state()['balance']==300
