import json
from app import ask_growth5 as s, chart5, vol5, adaptive5
from app.db import DB


def row(t,asset='BTC',growth=.04, size=100, stale=False, winner='up', high=False):
    start=t*1000; samples={}
    for i,offset in enumerate((75000,81000)):
        up=.42+(growth if i else 0);dn=1.02-up
        samples[offset]=json.dumps(dict(chart5=dict(v=1,state='high' if high else 'normal',body1=-1),
            up_asks=[[up,size]],down_asks=[[dn,size]],fee_schedule=[.05,1],
            book_seen_ms={side:start+offset-(3000 if stale else 0) for side in ('up','down')}))
    return asset,start,samples,winner,t+310


def test_exact_threshold_and_execution_cost():
    for growth,ok2,ok6 in ((.02,True,True),(.03,False,True),(.06,False,True),(.061,False,False)):
        a,ts,frames,_,_=row(s.START,growth=growth)
        default=chart5.control(ts,frames,9)
        assert default==chart5.control(ts,frames,9,max_ask_growth=.02)
        wide=chart5.control(ts,frames,9,max_ask_growth=.06)
        assert bool(default[0])==ok2 and bool(wide[0])==ok6
        if ok6:
            x=.42+growth+.02
            assert abs(9/wide[0][1]-(x+.05*x*(1-x)))<1e-9
            assert wide[0][2]==ts+81000


def test_independent_guards_unchanged():
    for params in ({'high':True},{'size':2},{'stale':True}):
        _,ts,frames,_,_=row(s.START,**params)
        assert chart5.control(ts,frames,9,max_ask_growth=.06)[0] is None
    _,ts,frames,_,_=row(s.START,growth=.04,size=9)
    assert chart5.control(ts,frames,9,max_ask_growth=.06)[0] is None


def test_new_windows_only_separate_and_read_only(tmp_path,monkeypatch):
    now=s.START+1200
    rows=[row(s.START-300),row(s.START),row(s.START,asset='ETH'),row(s.START+300,growth=.02),row(s.END)]
    common,results=s.compare(rows,now,'BTC')
    assert len(common)==2 and len(results[0][1].closed)==1 and len(results[1][1].closed)==2
    assert results[0][1] is not results[1][1]
    db=DB(tmp_path/'sample.db',300); before=dict(db.state())
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    report=s.report(db.path,now)
    assert 'BTC рост ≤2¢: 1/1' in report and 'BTC рост ≤6¢: 2/2' in report
    assert 'ETH рост ≤2¢: 0 закрытий' in report and 'ETH рост ≤6¢: 1/1' in report
    assert 'только 6¢ 1' in report and dict(db.state())==before
    assert 'До начала' in s.report(db.path,s.START-1)


def test_portfolio_audit_explains_fixed_admissions_without_changing_replay():
    t=s.START
    first=list(row(t,growth=.01))
    first[-1]=t+1000  # official result recorded after the second window
    rows=[tuple(first),row(t+300,growth=.04),row(t+600,growth=.08)]
    now=t+1500
    common,variants=s.compare(rows,now,'BTC')
    before=[(r.balance,r.closed[:],r.events[:],dict(audit)) for _,r,audit in variants]
    lines='\n'.join(s.portfolio_audit_lines(common,variants,now))
    assert '≤2¢: проверено 3/3, входов 1; фикс. $9 допусков 1, из них входов 1' in lines
    assert '≤6¢: проверено 3/3, входов 1; фикс. $9 допусков 2, из них входов 1' in lines
    assert '14:25: предыдущая позиция не рассчитана' in lines
    assert [(r.balance,r.closed[:],r.events[:],dict(audit)) for _,r,audit in variants]==before


def test_missing_verdict_is_not_refusal_or_entry():
    common=[row(s.START,growth=.01)]
    variants=[(.02,None,{})]
    lines='\n'.join(s.portfolio_audit_lines(common,variants,s.START+300))
    assert 'проверено 0/1, входов 0; фикс. $9 допусков 1, из них входов 0, без вердикта 1' in lines
    assert 'нет вердикта портфеля' in lines
