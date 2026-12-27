import json, tempfile, sqlite3
from pathlib import Path
from unittest.mock import patch
from app import proxy_chart5 as p, chart5, adaptive5, reportall
from app.binance_proxy60 import Proxy60
from app.feeds import BinanceCandles
from app.db import DB
from app.research import pack_snapshot


def fill(o,asset,start,end,*,index=0,base=100):
    for i,sec in enumerate(range(start,end)):
        o.ingest(asset,sec+.5,sec+.6,base+sec/100,index+i)


def make_row(epoch,asset='BTC',direction='up',status='ok',winner='up',known=None,mark=True):
    s=epoch*1000
    def snap(t):
        d={'chart5':{'v':1,'state':'normal','prev5':-1,'last5':-1,'body1':-1},'spot':101.,'open_price':100.,
           'up_asks':[[.42,80]],'down_asks':[[.6,80]],'fee_schedule':[.05 if asset=='BTC' else .01,1],
           'book_seen_ms':{'up':s+t,'down':s+t}}
        if mark:d['binance_proxy60']={'v':1,'epoch':epoch,'observed_ms':s+t,'decision_end':(s+t)//1000-1,
            'status':status,'direction':direction,'opening':{'coverage':60,'price':100},
            'decision':{'coverage':60,'price':101 if direction=='up' else 99},'age_ms':200}
        return json.dumps(d)
    return asset,s,{75000:snap(75000),81000:snap(81000)},winner,epoch+310 if known is None else known


def test_exact_rolling_prices_and_separate_assets():
    o=Proxy60();fill(o,'BTC',940,1081);fill(o,'ETH',940,1081,base=50)
    a=o.snapshot('BTC',1000,1081.2);b=o.snapshot('ETH',1000,1081.2)
    assert a['status']==b['status']=='ok' and a['direction']==b['direction']=='up'
    assert a['opening']['coverage']==a['decision']['coverage']==60
    assert a['opening']['actual']==60 and abs(a['opening']['price']-(100+969.5/100))<1e-10
    assert abs(a['decision']['price']-(100+1049.5/100))<1e-10
    assert abs(a['opening']['price']-b['opening']['price']-50)<1e-10


def test_missing_seconds_carry_bounded_and_stale_fail_closed():
    o=Proxy60();fill(o,'BTC',940,970);fill(o,'BTC',975,1081,index=30)
    a=o.snapshot('BTC',1000,1081.2)
    assert a['opening']['coverage']<60 and a['status']=='opening_gap'
    assert o.snapshot('BTC',1000,1085)['status']=='stale'
    # One missing second can carry a close, but actual count is disclosed.
    o=Proxy60();fill(o,'BTC',940,980);fill(o,'BTC',981,1081,index=40)
    a=o.snapshot('BTC',1000,1081.2);assert a['status']=='ok';assert a['opening']['actual']==59


def test_disconnection_sequence_gap_bounded_state():
    o=Proxy60();fill(o,'BTC',940,1080);o.ingest('BTC',1080.5,1080.6,100,999)
    assert len(o.rows['BTC'])==1 and o.health('BTC',1081)['counts']['sequence_gap']==1
    assert o.snapshot('BTC',1000,1081)['status']!='ok'
    fill(o,'BTC',1081,1500,index=1000);assert len(o.rows['BTC'])<=201
    o.reset(reason='stream_reset');assert o.health('BTC',1501)['counts']['stream_reset']==1
    assert o.snapshot('BTC',1400,1501)['status']=='stale'


def test_causality_future_receipt_and_bad_ticks():
    o=Proxy60();fill(o,'BTC',940,1081);before=o.snapshot('BTC',1000,1081.2)
    o.ingest('BTC',1081.3,1081.4,1000,141)
    # Asking for the old cutoff after new receipt never returns the future price.
    after=o.snapshot('BTC',1000,1081.2);assert after['status']!='ok' and after['decision']['price']==before['decision']['price']
    o.ingest('BTC',1081,1081.5,1000,140);assert o.counts['BTC']['unordered']==1
    o.ingest('BTC',1081,1083.1,1000,142);assert o.counts['BTC']['invalid']==1


def test_existing_stream_hook_validated_and_reset():
    s=BinanceCandles(proxy60_enabled=True);assert BinanceCandles().proxy60 is None
    with patch('app.feeds.time.time',return_value=1000.5):
        e={'e':'aggTrade','s':'BTCUSDT','T':1000400,'a':5,'m':False,'p':'100','q':'1'}
        s.ingest_trade({'data':e});s.ingest_trade({'data':e})
    assert s.proxy60.counts['BTC']['accepted']==1
    assert s.proxy60.counts['BTC']['stale_invalid_or_duplicate']==1
    assert s.last_trade['BTC']==(1000.4,100.)
    s._clear_trades();assert not s.proxy60.rows['BTC'] and not s.last_trade


def test_candidate_exact_same_fill_then_proxy_gate():
    r=make_row(p.START);_,s,frames,_,_=r
    assert p.candidate(s,frames,9)==chart5.control(s,frames,9)
    for kw,reason in [({'direction':'down'},'Proxy60: не подтвердил сторону разворота'),({'status':'opening_gap'},'Proxy60: неполный старт 60с'),({'status':'stale'},'Proxy60: устаревшие данные'),({'mark':False},'Proxy60: нет записанного кадра')]:
        _,s,frames,_,_=make_row(p.START,**kw);assert p.candidate(s,frames,9)==(None,reason)
        assert chart5.control(s,frames,9)[0] is not None


def test_future_and_predeploy_rows_never_enter():
    t=p.START;r=make_row(t,known=t+1000);old=make_row(t-300);unmarked=make_row(t+300,mark=False)
    matched,_,rejected,_,_=p.study_rows([r,old,unmarked],t+950,'BTC')
    assert len(matched)==1 and matched[0][3:]==(None,None)
    assert rejected['нет нового журнала Proxy60 на обоих кадрах']==1
    assert not p.study_rows([r],t+80,'BTC')[0]


def test_report_is_readonly_and_keeps_all_guards():
    t=p.START
    with tempfile.TemporaryDirectory() as tmp:
        db=DB(Path(tmp)/'test.db',300);db.pause(True)
        rows=[make_row(t),make_row(t,'ETH',direction='down'),make_row(t+300,'BTC',mark=False)]
        for asset,start,frames,winner,known in rows:
            slug=f'{asset.lower()}-updown-5m-{start//1000}'
            for k,v in frames.items():db.log_market(slug,asset,start//1000+300,k//5000,start+k,.5,v)
            db.finalize_market_log(slug,start//1000+300,known,winner)
        with sqlite3.connect(db.path) as conn:before=list(conn.iterdump())
        output=dict(reportall.collect(db.path,t+700))['chart5']
        assert 'Binance Proxy60 · независимые BTC/ETH PAPER тесты' in output
        assert 'BTC Контроль + Proxy60: 1/1 побед' in output
        assert 'ETH Контроль + Proxy60: 0 закрытий' in output
        assert 'ETH Контроль: 1/1 побед' in output
        assert 'нет нового журнала Proxy60 на обоих кадрах: 1' in output
        assert '5 убытков подряд' in output
        with sqlite3.connect(db.path) as conn:assert list(conn.iterdump())==before
        assert not db.open_trades() and db.state()['paused']


def test_pack_snapshot_keeps_proxy_optional_and_old_payload_equal():
    cfg={'fee_schedule':(.05,1),'fee_pct':0.,'slippage':.02}
    kwargs=dict(open_price=100,spot=101,sigma=1,source='Binance aggTrade',up_asks=[[.42,80]],down_asks=[[.6,80]],cfg=cfg,elapsed=81,acquisition_ms=0,event_ms=0,blocked=False)
    old=pack_snapshot(**kwargs); assert 'binance_proxy60' not in json.loads(old)
    marker={'v':1,'status':'opening_gap'}; new=json.loads(pack_snapshot(**kwargs,binance_proxy60=marker));assert new.pop('binance_proxy60')==marker;assert new==json.loads(old)


def test_proxy_invalid_fees_and_missing_depth_do_not_pass():
    _,s,samples,_,_=make_row(p.START)
    for key in ('fee_schedule','book_seen_ms'):
        bad={t:json.dumps({k:v for k,v in json.loads(payload).items() if k!=key}) for t,payload in samples.items()}
        assert p.candidate(s,bad,9)[0] is None


def test_loss_guard_applied_to_candidate():
    t=p.START
    # Five known losses across distinct local days (guard untriggered streak persists).
    rows=[make_row(t+n*86400,winner='down') for n in range(6)]
    r=adaptive5.replay(rows,t+6*86400,adaptive=True,dynamic=True,protected=True,start_at=t,end_at=p.END,
                      adaptive_entry=p.candidate,market_asset='BTC')
    # The first five lose; the sixth is next day (pause clears). Verify guard is used
    # with precise same-day follow-up rather than backdating or suspending old data.
    extra=make_row(t+4*86400+600,winner='up')
    r=adaptive5.replay(rows[:5]+[extra],t+4*86400+1000,adaptive=True,dynamic=True,protected=True,start_at=t,end_at=p.END,
                      adaptive_entry=p.candidate,market_asset='BTC')
    assert len(r.closed)==5 and r.skips['пауза после 5 убытков подряд']==1
