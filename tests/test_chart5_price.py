import json
from app import chart5, chart5_price as p, vol5
from app.db import DB
from test_chart5 import chart_feature


def sample(t,first,second,qty=200,win='up'):
    base=t*1000
    data={}
    for tm,ask in ((75000,first),(81000,second)):
        data[tm]=json.dumps(dict(chart5=chart_feature(body1=-1), up_asks=[[ask,qty]],down_asks=[[1.02-ask,qty]],fee_schedule=[.05,1],book_seen_ms={'up':base+tm,'down':base+tm}))
    return 'BTC',base,data,win,t+310


def test_isolated_band_slippage_and_costs():
    _,t,s,*_=sample(p.START,.12,.17)
    assert p.entry(t,s,9,raw_min=.20,final_min=.27,slip=.02)==chart5.control(t,s,9)
    assert p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.02)[0] is None
    a,_=p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.06)
    b,_=p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.08)
    assert a and b and a[2]==b[2]==t+81000
    assert 0.1 < 9/a[1] < 9/b[1] < .70
    _,t,s,*_=sample(p.START,.65,.66)
    assert p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.06)[0] is None
    _,t,s,*_=sample(p.START,.11,.11,qty=9)
    assert p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.08)[0] is None
    _,t,s,*_=sample(p.START,.09,.11)
    assert p.entry(t,s,9,raw_min=.10,final_min=.10,slip=.08)[0] is None


def test_report_new_windows_same_guard_no_db_change(tmp_path,monkeypatch):
    db=DB(tmp_path/'p.db',300);db.pause(True)
    rows=[sample(p.START-300,.12,.17),sample(p.START,.12,.17),sample(p.START+300,.12,.17,win='down'),sample(p.END,.12,.17)]
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    out=p.report(db.path,p.START+700)
    assert 'Новых BTC окон 2, общих пригодных 2' in out
    assert 'Контроль 27–70¢ / +2¢: 0 закрытий' in out
    assert '10–70¢ / +6¢: 1/2 побед' in out and '10–70¢ / +8¢: 1/2 побед' in out
    assert db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()
    assert 'Новые окна ещё не начались' in p.report(db.path,p.START-1)
