import json
from app.binance_kline60 import Kline60,SOURCE
from app import proxy_chart5 as p,chart5
from tests.test_binance_proxy60 import make_row


def kline(second,asset='BTC',price=100.,closed=True):
    symbol=asset+'USDT'
    return {'data':{'e':'kline','E':(second+1)*1000+100,'s':symbol,'k':{'s':symbol,'i':'1s','x':closed,'t':second*1000,'T':second*1000+999,'c':str(price)}}}


def fill(o,asset,start,end):
    for sec in range(start,end):o.ingest_ws(kline(sec,asset,100+sec/100),sec+1.3)


def raw_rest(sec,price):return [sec*1000,'0','0','0',str(price),'0',sec*1000+999,'0',0,'0','0','0']


def test_exact_60_and_causality():
    o=Kline60();fill(o,'BTC',940,1080)
    s=o.snapshot('BTC',1000,1081.2)
    assert s['status']=='ok' and s['direction']=='up' and s['opening']['coverage']==s['decision']['coverage']==60
    assert abs(s['opening']['price']-(100+969.5/100))<1e-10
    assert o.snapshot('ETH',1000,1081.2)['status']=='stale'
    assert o.snapshot('BTC',1000,1083.1)['status']=='stale'
    assert o.snapshot('BTC',1000,1079.2)['status']=='ok'


def test_missing_second_recovered_without_backdating():
    o=Kline60();fill(o,'BTC',940,975);fill(o,'BTC',976,1080)
    assert o.snapshot('BTC',1000,1081.2)['status']=='opening_gap'
    o.ingest_rest('BTC',[raw_rest(975,109.75)],1081.3,940,1080)
    assert o.snapshot('BTC',1000,1081.2)['status']=='opening_gap'
    assert o.snapshot('BTC',1000,1081.4)['status']=='ok'
    assert o.snapshot('BTC',1000,1081.4)['opening']['rest_seconds']==1
    assert len(o.rows['BTC'])==140


def test_no_unclosed_conflict_no_fabrication():
    o=Kline60();o.ingest_ws(kline(1000,closed=False),1001.3)
    assert not o.rows['BTC']
    o.ingest_ws(kline(1000),1001.3);o.ingest_rest('BTC',[raw_rest(1000,101)],1002,1000,1001)
    assert o.rows['BTC'][1000][1] is None
    assert o.counts['BTC']['conflict']==1
    o.ingest_ws(kline(1001),1005.5)
    assert o.counts['BTC']['stale_ws']==1
    o.ingest_rest('BTC',[raw_rest(1002,101),raw_rest(1003,102)],1003.1,1002,1004)
    assert o.counts['BTC']['rest_invalid']==1 and 1002 not in o.rows['BTC']


def test_rest_bound_and_preserve_earliest_receipt():
    o=Kline60();o.ingest_rest('BTC',[raw_rest(1000,100)],1001.4,1000,1001)
    o.ingest_ws(kline(1000),1001.5)
    assert o.rows['BTC'][1000][:2]==(1001.4,100.)
    fill(o,'BTC',1001,1250)
    assert len(o.rows['BTC'])<=201


def test_separate_candidate_and_control():
    t=p.KLINE_START;asset,start,frames,winner,known=make_row(t)
    for k,v in frames.items():
        d=json.loads(v);old=d['binance_proxy60'];old['status']='opening_gap'
        old['kline1s']={**old,'v':2,'source':SOURCE,'status':'ok','direction':'up'};old['kline1s'].pop('kline1s',None)
        frames[k]=json.dumps(d)
    assert p.candidate(start,frames,9)[0] is None
    assert p.candidate(start,frames,9,kline=True)==chart5.control(start,frames,9)
    assert p.study_rows([(asset,start,frames,winner,known)],t+320,'BTC',kline=True)[3]['Proxy60: полный']==1
