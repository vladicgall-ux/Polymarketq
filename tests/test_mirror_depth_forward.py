import json
from datetime import datetime

import pytest
from app import adaptive5, mirror5, mirror5wide as w, vol5
from app.execution import simulate_buy, PAPER_BAND
from app.db import DB
from test_mirror5 import window


def lifted(ts, **kwargs):
    row = window(ts, up=.47, upsize=5, **kwargs)
    for t,payload in row[2].items():
        data=json.loads(payload)
        data['up_asks'] += [[.48,30],[.49,40]]
        row[2][t]=json.dumps(data)
    return row


def new_entry(s,wins,k,full):
    return mirror5.entry(s,wins,k,mirror=True,max_move=None,min_fill_cost=.27,full_depth=full)


def test_depth_can_fill_but_best_cannot():
    _,s,samples,*_=lifted(w.DEPTH_START)
    assert new_entry(s,samples,9,False)[0] is None
    t,reason=new_entry(s,samples,9,True)
    assert reason is None and t[0]=='up'
    expected=simulate_buy([[.47,5],[.48,30],[.49,40]],9,0,.02,[.05,1],band=PAPER_BAND)
    assert t[1]==pytest.approx(expected['shares'])
    assert .27<=9/t[1]<=.70


def test_depth_identical_on_sufficient_best_and_fails_bad_data():
    _,s,samples,*_=window(w.DEPTH_START,up=.47)
    assert new_entry(s,samples,9,True)==new_entry(s,samples,9,False)
    _,s,samples,*_=lifted(w.DEPTH_START)
    t=81000
    d=json.loads(samples[t]); d['up_asks'][1]=[.46,30];samples[t]=json.dumps(d)
    assert new_entry(s,samples,9,True)[0] is None
    _,s,samples,*_=lifted(w.DEPTH_START,stale=True)
    assert new_entry(s,samples,9,True)[0] is None
    # Best level inadequate and remaining level above cap must still fail.
    _,s,samples,*_=lifted(w.DEPTH_START)
    for t in samples:
        d=json.loads(samples[t]); d['up_asks']=[[.47,5],[.69,100]];samples[t]=json.dumps(d)
    assert new_entry(s,samples,9,True)[0] is None


def test_audit_dates_guard_and_old_portfolios(tmp_path,monkeypatch):
    t=w.DEPTH_START
    assert datetime.fromtimestamp(t,vol5.LOCAL).strftime('%d.%m %H:%M')=='23.12 00:25'
    rows=[lifted(t-300),lifted(t),lifted(t+300),lifted(w.END)]
    db=DB(tmp_path/'scratch.db',300);db.pause(True)
    monkeypatch.setattr(w.vol5,'_windows',lambda *a,**k:rows)
    assert 'Новые окна аудита ещё не начались' in w.report(db.path,t-1)
    # First outcome not known before timestamp t+310.
    out=w.report(db.path,t+309)
    assert 'До 10 записанных уровней: 0 закрытий' in out
    out=w.report(db.path,t+611)
    assert 'Наблюдалось новых окон BTC: 2' in out
    assert 'Лучший уровень: 0 закрытий' in out
    assert 'До 10 записанных уровней: 2/2 побед' in out
    assert 'Контроль 27–70¢, рост ≤2¢: 0 закрытий' in out
    assert 'только лучший ask и его объём' in out
    assert db.state()['balance']==300 and db.state()['paused']
