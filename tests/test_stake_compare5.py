import sqlite3
import pytest
from app import adaptive5, stake_compare5 as s, vol5, chart5, ask_growth5
from app.db import DB
from test_ask_growth5 import row


def test_unequal_size_equal_guards_on_same_windows():
    rows=[row(s.START+300*i,growth=.04,winner='down') for i in range(10)]
    common, v=s.compare(rows,s.START+3300,'BTC')
    assert len(common)==10
    assert [len(r.closed) for _,r,_ in v]==[5,3,2]
    assert [r.balance for _,r,_ in v]==pytest.approx([285.30,282.36,282.27])
    assert [len(a) for _,_,a in v]==[10]*3
    assert v[0][1].skips['пауза после 5 убытков подряд']==5
    assert v[1][1].skips[s.DAILY_REASON]==7 and v[2][1].skips[s.DAILY_REASON]==8
    assert [r.closed[0][1] for _,r,_ in v]==[3,6,9]


def test_3_percent_is_identical_default_and_no_future_outcome():
    rows=[row(s.START+300*i,growth=.04,winner='up' if i%2 else 'down') for i in range(12)]
    common, v=s.compare(rows,s.START+3600,'BTC');candidate=v[2][1]
    args=dict(adaptive=True,dynamic=True,protected=True,start_at=s.START,end_at=s.END,market_asset='BTC',collect_events=True,adaptive_entry=lambda t,w,k:chart5.control(t,w,k,max_ask_growth=.06))
    base=adaptive5.replay(common,s.START+3600,**args)
    assert candidate==base
    assert candidate.events==base.events
    assert s.compare(rows,s.START+90,'BTC')[1][0][1].opened is not None
    assert not s.compare(rows,s.START+90,'BTC')[1][0][1].closed


def test_isolation_date_and_report(tmp_path,monkeypatch):
    t=s.START; now=t+1200
    rows=[row(t-300),row(t,growth=.04),row(t,asset='ETH',growth=.04),row(t+300,growth=.08),row(s.END)]
    db=DB(tmp_path/'study.db',300); before=dict(db.state())
    with sqlite3.connect(db.path) as c: dump=list(c.iterdump())
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    assert len(s.compare(rows,now,'BTC')[0])==2
    assert len(s.compare(rows,now,'ETH')[0])==1
    output=s.report(db.path,now)
    for a in ('BTC','ETH'):
        for p in (1,2,3): assert f'{a} ставка {p}%' in output
    assert 'Никаких реальных ордеров' in output
    assert dict(db.state())==before
    with sqlite3.connect(db.path) as c: assert list(c.iterdump())==dump
    assert 'До начала теста' in s.report(db.path,s.START-1)
    with pytest.raises(ValueError):s.compare([rows[1],rows[1]],now,'BTC')
    for invalid in [0,4,.5,True,float('nan')]:
        with pytest.raises(ValueError): adaptive5.replay([],now,adaptive=True,dynamic=True,paper_stake_percent=invalid)
