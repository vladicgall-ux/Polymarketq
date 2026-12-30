import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
import sqlite3
import pytest
from app import adaptive5, btc_fresh_reversal5 as old, btc_fresh_resume5 as f, config, paper_epoch5, reportall, research
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_btc_fresh_reversal5 import windows

T=f.START


def row(t, winner='down', **kw):
    a,s,w,o,k=windows(t,**kw)
    return a,s,w,winner,k


def test_exact_old_1_percent_rules_forward_only(monkeypatch):
    sparse=[row(T-300),row(T,stale=True),row(T+300),row(T+600,growth=.01),row(T+900),row(f.END)]
    dense=[row(T),row(T+300),row(T+600,growth=.01),row(T+1200),row(f.END)]
    now=T+1800
    a,b,p,c,variants=f.compare(sparse,dense,now)
    assert (a,b,p)==(4,4,3)
    assert c['both']==c['fresh']==c['neither']==1
    assert c['fresh_reason:стаканы или комиссия']==1
    assert [len(r.closed) for _,r in variants]==[1,2]
    assert all(r.closed[0][1]==3 for _,r in variants)
    # The old 1% rules used the same common-pair gate. Shift only dates in an
    # isolated synthetic test, forcing legacy split just before new windows.
    monkeypatch.setattr(old,'START',T-300)
    monkeypatch.setattr(old,'END',f.END)
    monkeypatch.setattr(paper_epoch5,'START',T)
    _,_,_,_,previous=old.compare(sparse,dense,now)
    for (_,r),(_,prev) in zip(variants,previous):
        assert r.closed==prev.epoch_result.closed
        assert r.dd==prev.epoch_result.dd and r.balance==prev.epoch_result.balance
    assert f.compare(sparse,dense,T+80)[2]==0
    assert f.compare(sparse,[(*x[:3],None,None) for x in dense],now)[3]==c


def test_guard_and_eligibility_stay_the_same():
    assert not f.enrolled(T-1,'BTC') and f.enrolled(T,'BTC') and not f.enrolled(f.END,'BTC')
    assert not f.enrolled(T,'ETH')
    rows=[row(T+i*300,winner='up') for i in range(10)]
    for _,r in f.compare(rows,rows,T+4000)[4]:
        assert len(r.closed)==10
        assert [x[1] for x in r.closed[:3]]==pytest.approx([3.,2.97,2.94])
        assert not r.skips['пауза после 5 убытков подряд'] and not r.skips['дневной лимит потери/отдачи пика']
    bad=[row(T,stale=True),row(T+300,growth=.01)]
    for i,changes in enumerate(({'vol5':['high','up']},{'fee_schedule':None},{'down_asks':[[.60,1]]},{'down_asks':[[.71,80]]},{'down_asks':[[.10,80]]})):
        a,s,w,o,k=row(T+(i+2)*300)
        bad.append((a,s,{ms:json.dumps(json.loads(raw)|changes) for ms,raw in w.items()},o,k))
    assert all(not r.closed and not r.opened for _,r in f.compare(bad,bad,T+4000)[4])


def test_dense_capture_reportall_no_prior_change(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    exp=research.TimingExperiment(db,None,None)
    cfg=dict(fee_pct=1.,slippage=.02,fee_schedule=[.05,1],early_entry_seconds=75,min_elapsed=80)
    # End boundary, future timestamps and different assets aren't enrolled in new BTC test.
    for t,asset in ((T-300,'BTC'),(T,'BTC'),(T+300,'BTC'),(f.END,'BTC')):
        snap=SimpleNamespace(slug=f'{asset.lower()}-updown-5m-{t}',asset=asset,p_up=.5,regime='normal')
        for sec in (75,81):
            stamp=t+sec
            details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[(.42,80)],down_asks=[(.60,80)],
                acquisition_ms=0,event_ms=None,book_seen_ms={'up':stamp*1000,'down':stamp*1000},
                vol5_signal=['normal','up'],adaptive5_signal=dict(v=1,state='normal',z5=2,z15=2,e5=.8,e15=.7,body=.8),
                chart5_signal=dict(v=1,state='normal',prev5=1,last5=2,body1=-.8))
            exp.observe(snap,cfg,{},t,stamp,(),True,details)
        db.finalize_market_log(snap.slug,t+300,t+310,'down')
    with sqlite3.connect(db.path) as c:
        assert c.execute('SELECT asset,end_ts,COUNT(*) FROM market_log_fresh5 WHERE end_ts>? AND end_ts<=? GROUP BY asset,end_ts',(T,T+600)).fetchall()==[('BTC',T+300,2),('BTC',T+600,2)]
    before=hashlib.sha256(Path(db.path).read_bytes()).hexdigest()
    now=T+1000; full=reportall.collect(db.path,now); body=dict(full)['chart5']
    at=body.index('\n\n'+f.LABEL); assert body[at:].count('Новый BTC PAPER 1% · ')==2
    assert body[at:].count('2/2 побед')==2
    assert all(len(s.encode('utf-16-le'))//2<4096 for s in reportall.messages(full,now))
    monkeypatch.setattr(config,'TOKEN','123:test-only');monkeypatch.setattr('time.time',lambda:now)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            h=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='reportall_report')
            msg=SimpleNamespace(answer=AsyncMock());await h(msg)
            result='\n'.join(x.args[0] for x in msg.answer.await_args_list)
            assert result.count('Новый BTC PAPER 1% · ')==2
        finally:await ui.bot.session.close()
    asyncio.run(simulate())
    monkeypatch.setattr(f,'START',now+300)
    assert [(k,body[:at] if k=='chart5' else v) for k,v in full]==reportall.collect(db.path,now)
    assert hashlib.sha256(Path(db.path).read_bytes()).hexdigest()==before
    assert db.state()['paused'] and not db.open_trades()
