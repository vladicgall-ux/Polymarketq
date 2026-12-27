import json
import math
import sqlite3

import pytest

from app import bid_quality5, fast_chart5, feeds, reportall
from app.db import DB
from app.execution import simulate_buy
from app.strategy import AdaptiveStrategy, Snapshot

CFG = dict(min_edge=.06,fee_pct=1.,slippage=.02,min_elapsed=60,min_seconds_left=40,min_price=.20,max_price=.70)

@pytest.mark.parametrize('bad',[math.nan, math.inf, -math.inf, 1.1, -.1])
def test_bad_model_probability_never_buys(bad):
    s=Snapshot('BTC','x',bad,80,220,'calm','Up','U',.4,'Down','D',.62)
    assert AdaptiveStrategy().evaluate(s,CFG).action=='SKIP'

@pytest.mark.parametrize('fee',[(-.05,1),(math.nan,1),(.05,math.inf),(.05,0),(.05,-1)])
def test_bad_fee_never_fills(fee):
    assert simulate_buy([(.4,100)],9,0,.02,fee,band=(.20,.70)) is None

@pytest.mark.parametrize('book',[[.4],[(.4,12),(.4,12)],[(.4,math.inf)],[(.4,math.nan)],[(math.nan,100)]])
def test_liquidity_is_not_invented(book):
    assert simulate_buy(book,9,0,.02,(.05,1),band=(.20,.70)) is None
    assert simulate_buy(book,9,0,.02,(.05,1)) is None

def test_invalid_rest_candle_series_rejected():
    assert feeds.parse_binance([[0,"100",0,0,"101"],[60000,"101",0,0,"102"]])[-1]['c']==102
    for rows in ([[0,"100",0,0,"nan"]],[[0,"100",0,0,"inf"]],
                 [[0,"100",0,0,"101"],[0,"101",0,0,"102"]],
                 [[0,"100",0,0,"101"],[120000,"101",0,0,"102"]]):
        with pytest.raises(ValueError): feeds.parse_binance(rows)

def samples(start,*,bid1=.39,bid2=.39,seen2=None,ask2=.4):
    def f(t,bid,ask,seen):
        return json.dumps(dict(chart5=dict(v=1,state="normal",body1=-1),
           up_asks=[[ask,100]],down_asks=[[1.02-ask,100]],fee_schedule=[.05,1],
           book_seen_ms=dict(up=start+t,down=start+t),
           bid_snapshot=dict(up=[seen,[[bid,90],[bid-.01,20]]])))
    return {75000:f(75000,bid1,.4,start+75000),
            81000:f(81000,bid2,ask2,start+81000 if seen2 is None else seen2)}

def test_bid_guard_changes_only_eligibility_not_quote():
    s=bid_quality5.START*1000
    w=samples(s)
    base=bid_quality5.entry(s,w,9)
    assert base[0] and base==bid_quality5.entry(s,w,9,quality=True)
    for kwargs,reason in [(dict(bid2=.38),"bid снизился"),
                          (dict(bid2=.36),"спред выше 2¢"),
                          (dict(bid2=.41),"нет свежего непротиворечивого bid"),
                          (dict(seen2=s+75000),"нет свежего непротиворечивого bid")]:
        w=samples(s,**kwargs)
        assert bid_quality5.entry(s,w,9)[0]
        assert bid_quality5.entry(s,w,9,quality=True)==(None,reason)

def test_read_only_future_exclusion_and_report(tmp_path):
    e=bid_quality5.START
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    for t in (e-300,e,e+300,bid_quality5.END):
        slug=f'btc-updown-5m-{t}'
        for ms,p in samples(t*1000).items():
            db.log_fresh5(slug,'BTC',t+300,ms//1000,t*1000+ms,p)
            db.log_market(slug,"BTC",t+300,ms//5000,t*1000+ms,.5,p)
        db.finalize_market_log(slug,t+300,t+311,'up')
    with sqlite3.connect(db.path) as c: before=list(c.iterdump())
    r=bid_quality5.rows_for(db.path,e+80)
    assert len(r)==1 and r[0][3] is None
    assert bid_quality5.compare(r,e+80)[1]==0
    assert bid_quality5.report(db.path,e+311).count("1/1 побед")==2
    assert "Качество bid+spread" in dict(reportall.collect(db.path,e+311))["chart5"]
    with sqlite3.connect(db.path) as c: assert before==list(c.iterdump())
    assert db.state()['paused'] and not db.open_trades()
