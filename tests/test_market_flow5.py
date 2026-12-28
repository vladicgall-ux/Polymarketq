import json
from app import market_flow5
from app.db import DB


def observe(flow, asset="BTC", elapsed=100):
    for i in range(13):
        stamp=elapsed+i+.01
        flow.ingest(asset,stamp,stamp+.03,100.,2.,i%2==0,i)
    return elapsed+12.1


def test_strict_flow_is_causal_separate_and_gap_safe():
    flow=market_flow5.MarketFlow5()
    now=observe(flow)
    btc=flow.snapshot("BTC",now)
    assert btc["status"]=="ok" and btc["coverage"]==10
    assert btc["notional"]==2000 and btc["count"]==10
    assert btc["imbalance"]==0
    assert flow.snapshot("ETH",now)["status"]=="stale"
    assert flow.snapshot("BTC",now-1)["status"]=="stale" # later data not used
    assert flow.snapshot("BTC",now+3)["status"]=="stale"
    flow.ingest("BTC",now+.1,now+.2,100.,2.,False,15)
    assert flow.snapshot("BTC",now+.3)["status"]=="gap"
    assert flow.snapshot("BTC",now+.3)["id_gaps"]==1
    flow.reset()
    assert flow.snapshot("BTC",now+.3)["status"]=="stale"


def test_first_partial_second_is_never_complete():
    f=market_flow5.MarketFlow5()
    for i in range(11):
        t=101+i+.05
        f.ingest("ETH",t,t+.01,50.,2.,False,i)
    assert f.snapshot("ETH",112.1)["status"]=="gap"
    t=112.05
    f.ingest("ETH",t,t+.01,50.,2.,False,11)
    assert f.snapshot("ETH",113.1)["status"]=="ok"


def test_report_uses_exact_first_record_even_when_rejected(tmp_path):
    db=DB(tmp_path/"flow.db",300)
    start=market_flow5.START
    f=dict(v=1,state="normal",body1=-1,prev5=1,last5=1)
    first=dict(chart5=f,market_flow5=dict(v=1,status="ok",imbalance=.5))
    second=dict(chart5=f,market_flow5=dict(v=1,status="ok",imbalance=-.9))
    # No usable book: the flow observation still counts, but not a trade.
    for bucket,p in [(15,first),(16,second)]:
        db.log_market("btc-flow","BTC",start+300,bucket,(start+bucket*5)*1000,.5,json.dumps(p))
    db.finalize_market_log("btc-flow",start+300,start+310,"Up")
    report=market_flow5.report(db.path,start+311)
    assert "BTC: кадров 1, полных 1" in report
    assert "согласие с разворотом 1/1" in report
    assert "отказов 1" in report
    assert "направление потока 1/1, старый сигнал 1/1" in report
    assert "ETH: кадров 0" in report
    assert market_flow5.report(db.path,start+299).count("направление потока 0/0")==2
