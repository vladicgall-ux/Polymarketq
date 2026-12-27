import json
import sqlite3
from app import btc_fresh_reversal5 as f, adaptive5, bounce5, bid_quality5, chart5, eth_chart_relax5, reportall, research
from app.db import DB
from types import SimpleNamespace
from test_adaptive5 import row


def windows(start, *, stale=False, growth=0, dense=False):
    a,s,w,o,k=row(start,winner='down',price=.60,shift=-growth,stale=stale)
    for t,v in w.items():
        p=json.loads(v)
        p['vol5']=['normal','up']
        p['chart5']=dict(v=1,state='normal',prev5=1.,last5=1.5,body1=-.8)
        w[t]=json.dumps(p)
    return a,s,w,o,k


def test_same_signal_fresh_pair_can_recover_only_stale():
    e=f.START
    sparse=[windows(e,stale=True),windows(e+300),windows(e+600,growth=.01)]
    dense=[windows(e),windows(e+300),windows(e+600,growth=.01)]
    n,m,p,ct,vs=f.compare(sparse,dense,e+920)
    assert (n,m,p)==(3,3,3)
    assert ct['fresh']==1 and ct['both']==1 and ct['neither']==1
    assert ct['fresh_reason:стаканы или комиссия']==1
    assert len(vs[0][1].closed)==1 and len(vs[1][1].closed)==2
    assert all(x[2]>0 for x in vs[1][1].closed)
    # Different outcome metadata cannot influence pair eligibility.
    different=[(*r[:3],None,None) for r in dense]
    assert f.compare(sparse,different,e+920)==(n,m,p,ct,vs)
    assert f.compare(sparse,dense,e+80)[2]==0


def test_end_enrollment_and_dense_logging(tmp_path):
    e=bid_quality5.END+300
    assert f.enrolled(e,'BTC') and not f.enrolled(e,'ETH')
    assert eth_chart_relax5.enrolled(chart5.END+300,'ETH')
    db=DB(tmp_path/'journal.db',300)
    # Late after other dense studies end; still writes causal BTC samples.
    exp=research.TimingExperiment(db,None,None)
    snap=SimpleNamespace(slug=f'btc-updown-5m-{e}',asset='BTC',p_up=.5,regime='normal')
    cfg=dict(fee_pct=1.,slippage=.02,fee_schedule=[.05,1],early_entry_seconds=75,min_elapsed=80)
    for sec in (75,81):
        stamp=e+sec
        details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[(.42,80)],down_asks=[(.60,80)],
                     acquisition_ms=0,event_ms=None,book_seen_ms={'up':stamp*1000,'down':stamp*1000},
                     vol5_signal=['normal','up'],adaptive5_signal=dict(v=1,state='normal',z5=2,z15=2,e5=.8,e15=.7,body=.8),
                     chart5_signal=dict(v=1,state='normal',prev5=1,last5=2,body1=.8))
        exp.observe(snap,cfg,{},e,stamp,(),True,details)
    with sqlite3.connect(db.path) as c:
        assert c.execute("SELECT COUNT(*) FROM market_log_fresh5 WHERE asset='BTC'").fetchone()==(2,)
        before=list(c.iterdump())
    assert f.compare(*f.rows_for(db.path,e+100),e+100)[2]==1
    assert 'BTC защищённый: свежая пара' in dict(reportall.collect(db.path,e+100))['chart5']
    with sqlite3.connect(db.path) as c:assert list(c.iterdump())==before
