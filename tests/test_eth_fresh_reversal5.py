import asyncio
import hashlib
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from app import adaptive5, config, eth_fresh_reversal5 as e, btc_fresh_resume5 as b, vol5, research, reportall
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import bars
from test_btc_fresh_reversal5 import windows

T=e.START


def row(t, *, asset='ETH', winner='down', known=None, **kw):
    _,s,w,_,k=windows(t,**kw)
    for ms,raw in w.items():
        p=json.loads(raw); p['fee_schedule']=[.01,1]
        w[ms]=json.dumps(p)
    return asset,s,w,winner,k if known is None else known


def result(sparse,dense,now=None):
    n,m,c,v=e.compare(sparse,dense,T+10000 if now is None else now)
    return n,m,c,tuple(r for _,r in v)


def test_eth_normalization_no_future_candle_or_absolute_usd():
    source=bars(T)
    scaled=[{**x,'o':x['o']*20,'c':x['c']*20} for x in source]
    assert vol5.signal(source,T)==vol5.signal(scaled,T)
    scaled[-1]['c']=1e10
    assert vol5.signal(source,T)==vol5.signal(scaled,T)
    a,b=adaptive5.features(source,T),adaptive5.features(scaled,T)
    assert a['state']==b['state']
    for key in ('z5','z15','e5','e15','body'):
        assert a[key]==pytest.approx(b[key])
    scaled[-2]['t']+=1
    assert vol5.signal(scaled,T) is None


def test_independent_lanes_causal_matched_diagnostic():
    old=[row(T-300),row(T,stale=True),row(T+600),row(T+900),row(T+1200,asset='BTC'),row(e.END)]
    new=[row(T),row(T+300),row(T+600),row(T+1200,asset='BTC'),row(e.END)]
    n,m,c,(a,b)=result(old,new)
    assert (n,m,c['windows'],c['common'])==(3,3,4,2)
    assert c['fresh']==c['both']==1
    assert c['fresh_reason:стаканы или комиссия']==1
    assert len(a.closed)==2 and len(b.closed)==3
    assert a.closed[0][1]==b.closed[0][1]==3
    assert a is not b
    assert [v[2] for v in b.closed]==[v[2] for v in result(old,new,T+10000)[3][1].closed]
    # No future frames are eligible; unknown/modified outcome cannot select a pair.
    assert result(old,new,T+80)[2]['fresh_pairs']==0
    without=[(*r[:3],None,None) for r in new]
    assert result(old,without)[2]==c
    ar,br=result([row(T,known=T+1100),row(T+300)],[row(T,known=T+1100),row(T+300)],T+500)[3]
    assert all(r.opened is not None and not r.closed and r.skips['предыдущая позиция не рассчитана']==1 for r in (ar,br))


def test_unchanged_technical_rejections_and_no_portfolio_pause():
    bad=[row(T,stale=True),row(T+300,growth=.01)]
    for i,changes in enumerate(({'vol5':['high','up']},{'fee_schedule':None},{'down_asks':[[.60,1]]},{'down_asks':[[.71,80]]},{'down_asks':[[.10,80]]},{'adaptive5':None})):
        a,s,w,o,k=row(T+(i+2)*300)
        bad.append((a,s,{ms:json.dumps(json.loads(raw)|changes) for ms,raw in w.items()},o,k))
    _,_,_,(a,b)=result(bad,bad)
    assert not a.closed and not b.closed and a.opened is None and b.opened is None
    good=[row(T+i*300,winner='up') for i in range(10)]
    for r in result(good,good)[3]:
        assert len(r.closed)==10
        assert [x[1] for x in r.closed[:3]]==pytest.approx([3.,2.97,2.94])
        assert r.balance<282
        assert not r.skips['пауза после 5 убытков подряд']
        assert not r.skips['дневной лимит потери/отдачи пика']


def test_dense_capture_and_reportall_user_entrypoint(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    exp=research.TimingExperiment(db,None,None)
    cfg=dict(fee_pct=1.,slippage=.02,fee_schedule=[.01,1],early_entry_seconds=75,min_elapsed=80)
    for t,asset in ((T-300,'ETH'),(T,'ETH'),(T,'BTC'),(T+300,'ETH'),(e.END,'ETH')):
        snap=SimpleNamespace(slug=f'{asset.lower()}-updown-5m-{t}',asset=asset,p_up=.5,regime='normal')
        for sec in (75,81):
            stamp=t+sec
            details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[(.42,80)],down_asks=[(.60,80)],
                acquisition_ms=0,event_ms=None,book_seen_ms={'up':stamp*1000,'down':stamp*1000},
                vol5_signal=['normal','up'],adaptive5_signal=dict(v=1,state='normal',z5=2,z15=2,e5=.8,e15=.7,body=.8),
                chart5_signal=dict(v=1,state='normal',prev5=1,last5=2,body1=.8))
            exp.observe(snap,cfg,{},t,stamp,(),True,details)
        db.finalize_market_log(snap.slug,t+300,t+310,'down')
    with sqlite3.connect(db.path) as c:
        assert c.execute("SELECT asset,end_ts,COUNT(*) FROM market_log_fresh5 GROUP BY asset,end_ts").fetchall()==[('BTC',T+300,2),('ETH',T+300,2),('ETH',T+600,2)]
    before=hashlib.sha256(Path(db.path).read_bytes()).hexdigest()
    now=T+1000
    full=reportall.collect(db.path,now)
    body=dict(full)['chart5']
    at=body.index('\n\n'+e.LABEL)
    end=body.index('\n\n'+b.LABEL,at)
    assert body[at:end].count('Новый ETH PAPER 1% · ')==2
    assert body[at:end].count('2/2 побед')==2
    assert body[end:].count('Новый BTC PAPER 1% · ')==2
    assert not 'ошибка расчёта' in body[at:].lower()
    assert all(len(s.encode('utf-16-le'))//2<4096 for s in reportall.messages(full,now))
    # Exercise the actual user-facing Telegram handler, locally with mock delivery.
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:now)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            handler=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='reportall_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await handler(msg)
            out='\n'.join(x.args[0] for x in msg.answer.await_args_list)
            assert out.count('Новый ETH PAPER 1% · ')==2
            assert 'Реальных ордеров нет' in out
        finally:
            await ui.bot.session.close()
    asyncio.run(simulate())
    monkeypatch.setattr(e,'START',now+300)
    assert [(k,body[:at]+body[end:] if k=='chart5' else v) for k,v in full]==reportall.collect(db.path,now)
    assert hashlib.sha256(Path(db.path).read_bytes()).hexdigest()==before
    assert db.state()['paused'] and not db.open_trades()
