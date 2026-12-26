import json
import sqlite3
from app import adaptive5, chart5, fast_chart5, reportall, research
from app.db import DB

def frame(start,t,up=.4,down=.62,qty=100,seen=None,state="normal",body=-1,fee=(.05,1)):
    stamp=start+t if seen is None else seen
    return json.dumps(dict(chart5=dict(v=1,state=state,body1=body),
       up_asks=[[up,qty]],down_asks=[[down,qty]],fee_schedule=fee,
       book_seen_ms=dict(up=stamp,down=stamp)))

def data(epoch, times=(75000,78000,81000),**kw):
    stamp=epoch*1000
    return {t:frame(stamp,t,**kw) for t in times}

def test_minimum_and_maximum_delay_same_first_and_no_price_retry():
    s=fast_chart5.START*1000; w=data(fast_chart5.START)
    assert fast_chart5.pair(s,w,2000,4000)==(75000,78000)
    assert fast_chart5.pair(s,w,5000,12000)==(75000,81000)
    assert fast_chart5.enter(s,w,9.,2000,4000)[0][2]==s+78000
    assert fast_chart5.enter(s,w,9.,5000,12000)==chart5.control(s,{75000:w[75000],81000:w[81000]},9.)
    w[77000]=frame(s,77000,up=.45,down=.57)
    assert fast_chart5.pair(s,w,2000,4000)==(75000,77000)
    assert fast_chart5.enter(s,w,9.,2000,4000)[0] is None
    assert fast_chart5.enter(s,w,9.,5000,12000)[0] is not None

def test_stale_second_rejected_and_same_snapshot_not_counted():
    s=fast_chart5.START*1000
    w=data(fast_chart5.START)
    w[78000]=frame(s,78000,seen=s+75000)
    assert fast_chart5.pair(s,w,2000,4000) is None
    assert fast_chart5.enter(s,w,9.,2000,4000)[0] is None
    for kw in (dict(state="high"),dict(qty=2),dict(up=.10,down=.92),dict(fee=None)):
        assert fast_chart5.enter(s,data(fast_chart5.START,**kw),9.,2000,4000)[0] is None

def test_forward_only_future_cutoff_and_readonly_report(tmp_path):
    e=fast_chart5.START
    db=DB(tmp_path/'journal.sqlite3',300);db.pause(True)
    for t in (e-300,e,e+300,fast_chart5.END):
        slug=f'btc-updown-5m-{t}'
        for ms,p in data(t).items():
            db.log_fresh5(slug,'BTC',t+300,ms//1000,t*1000+ms,p)
            db.log_market(slug,'BTC',t+300,ms//5000,t*1000+ms,.5,p)
        db.finalize_market_log(slug,t+300,t+311,'up')
    with sqlite3.connect(db.path) as c: before=list(c.iterdump())
    rows=fast_chart5.rows_for(db.path,e+78)
    assert len(rows)==1 and rows[0][3] is None
    assert fast_chart5.compare(rows,e+78)[2][0][2].opened is None
    assert fast_chart5.compare(rows,e+78)[2][1][2].opened is not None
    out=fast_chart5.report(db.path,e+311)
    assert out.count("1/1 побед")==2 and "медиана входа 78.00с" in out
    assert "ускоренное подтверждение" in dict(reportall.collect(db.path,e+311))["chart5"]
    with sqlite3.connect(db.path) as c: assert before==list(c.iterdump())
    assert db.state()['paused'] and not db.open_trades()
    assert not fast_chart5.enrolled(e-300) and not fast_chart5.enrolled(fast_chart5.END)
    assert not fast_chart5.enrolled(e,"ETH")

def test_dense_research_collects_new_btc_only_and_keeps_regular_log(tmp_path):
    from types import SimpleNamespace
    e=fast_chart5.START
    db=DB(tmp_path/'journal.sqlite3',300)
    experiment=research.TimingExperiment(db,None,None)
    cfg=dict(fee_pct=0,slippage=.02,fee_schedule=(.05,1),early_entry_seconds=0,min_elapsed=0)
    for asset in ['BTC','ETH']:
        snap=SimpleNamespace(slug=f'{asset.lower()}-updown-5m-{e}',asset=asset,p_up=.6,regime='normal')
        for sec in (75,76,78,81):
            stamp=e+sec
            details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[[.4,100]],down_asks=[[.62,100]],
                  acquisition_ms=0,event_ms=0,book_seen_ms=dict(up=stamp*1000,down=stamp*1000),
                  chart5_signal=dict(v=1,state='normal',body1=-1))
            experiment.observe(snap,cfg,{},e,stamp,(),True,details)
    with sqlite3.connect(db.path) as c:
        assert c.execute("SELECT asset,COUNT(*) FROM market_log_fresh5 GROUP BY asset").fetchall()==[('BTC',4)]
        assert c.execute("SELECT COUNT(*) FROM market_log").fetchone()[0]==4
