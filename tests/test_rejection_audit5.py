import json
import random
import sqlite3
from app import chart5, rejection_audit5 as a, entry_health5, reportall
from app.db import DB


def sample(e, x=(.42,80,.60,80), y=(.43,80,.59,80), *, state='normal', stale=False, fee1=(.05,1), fee2=(.05,1)):
    out={}
    for t,(up,uq,down,dq),fee in zip((75000,81000),(x,y),(fee1,fee2)):
        out[t]=json.dumps(dict(chart5=dict(v=1,state=state,body1=-.8),up_asks=[[up,uq]],down_asks=[[down,dq]],fee_schedule=fee,
            book_seen_ms={s:e*1000+t-(3000 if stale else 0) for s in ('up','down')}))
    return out


def test_multiple_overlapping_failures_are_distinguished():
    e=chart5.START
    x=a.inspect(e*1000,sample(e,x=(.19,2,.83,80),y=(.23,2,.79,80),state='high',stale=True,fee2=None),e+100)
    assert {'VOL','FRESH1','FRESH2','PRICE1','TOP1','TOP2','FEE_MISSING','ASK_GROWTH'}<=set(x.failed)
    assert {'DEPTH1','DEPTH2','MIN_COST','FEE_CHANGED'}<=set(x.unknown)
    assert not x.baseline and not x.comparison and x.first_reason=='высокая волатильность'


def test_fee_mismatch_invalid_and_unknown_are_not_conflated():
    e=chart5.START
    x=a.inspect(e*1000,sample(e,fee1=(.05,1),fee2=(.04,1)),e+100)
    assert 'FEE_CHANGED' in x.failed and 'FEE_INVALID' not in x.failed
    assert 'DEPTH1' in x.unknown
    x=a.inspect(e*1000,sample(e,fee1=(-.05,1),fee2=(-.05,1)),e+100)
    assert 'FEE_INVALID' in x.failed and 'FEE_CHANGED' not in x.failed
    assert not x.baseline and not x.comparison


def test_fixed_pair_comparison_and_future_cutoff():
    e=chart5.START
    w=sample(e,y=(.46,80,.56,80))
    x=a.inspect(e*1000,w,e+100)
    assert not x.baseline and x.comparison and x.failed==('ASK_GROWTH',)
    x=a.inspect(e*1000,w,e+80)
    assert x.failed==('PAIR',) and not x.baseline and not x.comparison
    assert 'ASK_GROWTH' in x.unknown


def test_exact_observed_verdicts_against_existing_functions():
    rng=random.Random(2912)
    e=chart5.START
    for _ in range(5000):
        p=rng.randint(10,85)/100
        q=min(.9,max(.1,p+rng.randint(-6,8)/100))
        x=(p,rng.choice((4,9,20,80)),1.02-p,80)
        y=(q,rng.choice((4,9,20,80)),1.02-q,80)
        w=sample(e,x,y,state=rng.choice(('calm','normal','high')),stale=rng.randrange(12)==0)
        obs=a.inspect(e*1000,w,e+100)
        base=chart5.control(e*1000,w,9)
        other=chart5.control(e*1000,w,9,max_ask_growth=.06)
        assert (obs.baseline,obs.comparison,obs.first_reason)==(base[0] is not None,other[0] is not None,base[1])
        assert obs.baseline == (not obs.failed and not obs.unknown)


def test_report_no_journal_writes_no_outcomes_or_portfolio(tmp_path):
    e=chart5.START+6*86400
    db=DB(tmp_path/'rejection.db',300)
    try:
        db.pause(True)
        w=sample(e,y=(.46,80,.56,80))
        for elapsed,value in w.items():
            db.log_market(f'btc-updown-5m-{e}','BTC',e+300,elapsed//5000,e*1000+elapsed,.5,value)
        with sqlite3.connect(db.path) as con: before=list(con.iterdump())
        sparse,dense=entry_health5.data(db.path,e+100)
        result=a.report(sparse,e+100)
        assert 'BTC: 1 окон; 2¢ 0, 6¢ 1' in result and 'ASK_GROWTH 1' in result
        assert 'ETH: 0 окон' in result
        assert result==a.report([(*row[:3],'arbitrary outcome',None) for row in sparse],e+100)
        assert 'независимый аудит всех наблюдаемых отказов' in dict(reportall.collect(db.path,e+100))['chart5']
        with sqlite3.connect(db.path) as con: assert list(con.iterdump())==before
    finally:
        from pathlib import Path
        Path(db.path).unlink(missing_ok=True)
