import json
import sqlite3
from app import chart5, eth_chart_relax5 as new, reportall, adaptive5
from app.db import DB
from test_adaptive5 import row


def window(start, prev=1., last=1.5, body=.8, state="normal", asset="ETH", **kw):
    _, s, samples, winner, known = row(start, **kw)
    for k,v in samples.items():
        snap=json.loads(v)
        snap['chart5']=dict(v=1,state=state,prev5=prev,last5=last,body1=body)
        samples[k]=json.dumps(snap)
    return asset,s,samples,winner,known


def test_only_preceding_candle_requirement_changed():
    t=new.START
    for prev in (-2., .1, 0.):
        _,s,w,*_=window(t,prev=prev)
        assert chart5.entry(s,w,9)==(None,'нет двух направленных свечей 5m')
        assert new.entry(s,w,9)[0][0]=='up'
    for body in (.8,-.8):
        r=window(t,body=body)
        assert new.entry(r[1],r[2],9)==chart5.entry(r[1],r[2],9)
    for kw in (dict(last=.99),dict(body=.49),dict(state='high'),
               dict(prev=float('nan')),dict(last=float('inf')),dict(state='invalid'),
               dict(shift=.03),dict(stale=True),dict(price=.69),dict(size=2),dict(price=.21)):
        r=window(t,**kw)
        assert new.entry(r[1],r[2],9)[0] is None


def test_causal_forward_rows_and_exact_control(tmp_path):
    e=new.START
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    rows=[window(e-300,prev=.1),window(e,prev=-1.),window(e+300),
          window(e+600,asset='BTC'),window(new.END)]
    for asset,s,frames,winner,known in rows:
        t=s//1000;slug=f'{asset.lower()}-updown-5m-{t}'
        for ms,p in frames.items():
            db.log_market(slug,asset,t+300,ms//5000,s+ms,.5,p)
        db.finalize_market_log(slug,t+300,known,winner)
    with sqlite3.connect(db.path) as c: before=list(c.iterdump())
    r=new.rows_for(db.path,e+80)
    assert len(r)==1 and r[0][3] is None
    assert new.compare(r,e+80)[1]==0
    now=e+622
    rr=new.rows_for(db.path,now)
    n,ncommon,elig,v=new.compare(rr,now)
    assert n==ncommon==2 and elig['both']==elig['new']==1 and elig['old']==0
    reference=adaptive5.replay(rr,now,adaptive=True,dynamic=True,protected=True,
          start_at=e,end_at=new.END,market_asset='ETH',adaptive_entry=chart5.entry,collect_events=True)
    assert v[0][1]==reference
    assert v[1][1].closed and len(v[1][1].closed)==2
    assert len(v[0][1].closed)==1
    assert 'ETH: одна сильная свеча' in dict(reportall.collect(db.path,now))['chart5']
    with sqlite3.connect(db.path) as c: assert before==list(c.iterdump())
    assert db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()
