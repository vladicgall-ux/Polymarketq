import sqlite3
from app import filtered_forward as f
from app.db import DB
from app.strategy import Decision

CFG = dict(fee_pct=1.,slippage=.02,fee_schedule=(.05,1.),min_price=.2,max_price=.7)
D=Decision('BUY',side='Up',token='x',p=.8,need=.06)
ASKS=[(.40,100)]

def add(db,slug,asset,now,variant='filtered',cfg=CFG):
    return db.record_comparison(slug,variant,asset,int(now)+200,'Up',20.,10.,forward=(now,D,ASKS,cfg))

def rows(db):
    with sqlite3.connect(db.path) as c:
        return c.execute('SELECT slug,asset,stake,pnl FROM paper_filtered_forward ORDER BY opened_ts,slug').fetchall()

def test_exact_forward_separation_and_restart(tmp_path,monkeypatch):
    monkeypatch.setattr(f,'enabled',lambda:True)
    db=DB(tmp_path/'a.db',300)
    t=f.START
    assert add(db,'old','BTC',t-1)
    assert add(db,'base','BTC',t,'baseline')
    assert not rows(db)
    assert add(db,'a','BTC',t)
    assert add(db,'b','ETH',t)
    assert add(db,'c','BTC',t+1) # comparison retained but no opening while pending
    assert not add(db,'a','BTC',t) # no duplicate
    assert len(rows(db))==2 and all(r[2]==3. for r in rows(db))
    assert db.state()['balance']==300 and not db.open_trades()
    db.settle_comparison('a','Up',t+199) # not official after end
    assert rows(db)[0][3] is None
    db.settle_comparison('a','Up',t+201)
    gain=rows(db)[0][3]; assert gain>0
    db.settle_comparison('a','Down',t+202) # immutable
    assert rows(db)[0][3]==gain
    db=DB(db.path,300)
    assert add(db,'d','BTC',t+203)
    assert abs(rows(db)[-1][2]-(300+gain)*.01)<1.e-10
    assert not add(db,'d','BTC',t+204)
    assert '1/1 побед' in f.report(db.path,t+205)
    assert len(db.comparison_rows(t-1,t+1000))==6
    assert db.state()['balance']==300

def test_fail_closed_scope_and_end(tmp_path,monkeypatch):
    db=DB(tmp_path/'b.db',300)
    monkeypatch.setattr(f,'enabled',lambda:False)
    assert add(db,'x','BTC',f.START)
    assert not rows(db)
    monkeypatch.setattr(f,'enabled',lambda:True)
    assert add(db,'y','BTC',f.END)
    assert add(db,'z','DOGE',f.START)
    assert add(db,'k','BTC',f.START,cfg={**CFG,'fee_schedule':None})
    assert not rows(db)
