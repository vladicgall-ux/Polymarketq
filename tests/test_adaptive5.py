import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from app import adaptive5 as a, config, reverse5, vol5
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from app.research import pack_snapshot


def bars(start):
    out=[]
    price=100.
    for i in range(-59,2):
        c=price*(1.0008 if i%2 else .9995)
        out.append({'t':start+i*60,'o':price,'c':c})
        price=c
    return out


def feature(**kw):
    return dict(v=1,state='normal',z5=2.,z15=2.,e5=.8,e15=.7,body=1.,**{}) | kw


def row(start, winner='up', *, feat=None, known=None, shift=0., stale=False, price=.42, size=80):
    known=start+310 if known is None else known
    base=start*1000
    def snap(t, ask):
        return json.dumps({'vol5':['normal','down'], 'adaptive5':feature() if feat is None else feat,
                           'up_asks':[[ask,size]],'down_asks':[[1.02-ask,80]],'fee_schedule':[.05,1],
                           'book_seen_ms':{s:base+t-(3000 if stale else 0) for s in vol5.SIDES}})
    return 'BTC',base,{75000:snap(75000,price),81000:snap(81000,price+shift)},winner,known


def test_closed_candles_only():
    b=bars(a.START)
    old=a.features(b,a.START)
    assert old is not None
    b[-1]['c']=1e10
    assert a.features(b,a.START)==old
    b[-2]['t']+=1
    assert a.features(b,a.START) is None


@pytest.mark.parametrize('feat,expected',[(feature(),('up','тренд')),(feature(body=-1.),('down','отскок')),
    (feature(state='high'),(None,'защита высокой волатильности')),(feature(z5=-2),(None,'неопределённый тренд')),
    (feature(body=.1),(None,'слабая первая минута')),(feature(v=2),(None,'нет новых признаков'))])
def test_rules(feat,expected):
    assert a.classify(feat)==expected


def test_confirmed_quote_and_costs():
    _,t,s,*_=row(a.START)
    trade,_=a.entry(t,s,9)
    ctrl,_=reverse5.entry(t,s,stake=9)
    assert trade[:3]==ctrl
    for kwargs in ({'shift':-.01},{'shift':.03},{'stale':True},{'price':.69},{'size':2},{'feat':{}}):
        _,t,s,*_=row(a.START,**kwargs)
        assert a.entry(t,s,9)[0] is None


def test_outcome_arrival_before_reentry():
    start=a.START
    rows=[row(start,known=start+401),row(start+300),row(start+600,'down')]
    result=a.replay(rows,start+950,adaptive=True,dynamic=True)
    assert len(result.closed)==2
    assert result.closed[0][1]==9
    assert result.closed[1][1]>9
    assert result.skips['предыдущая позиция не рассчитана']==1
    early=a.replay(rows,start+200,adaptive=True,dynamic=True)
    assert early.opened and not early.closed and early.balance==291


def test_guard_worst_case_and_reset():
    g=a.DayGuard()
    stamp=a.START*1000
    g.observe(stamp,300)
    assert g.permits(9,300)
    g.observe(stamp+1000,330)
    assert not g.permits(9,320) # $19 giveback exceeds cap $18
    assert not g.permits(1,330) # locked until next day
    g.observe(stamp+86400000,320)
    assert g.permits(9.6,320)


def test_protected_limit_preserves_control_and_respects_new_day():
    start=a.START
    rows=[row(start+i*300,'down') for i in range(8)]
    control=a.replay(rows,start+3000,adaptive=False,dynamic=True)
    plain=a.replay(rows,start+3000,adaptive=True,dynamic=True)
    safe=a.replay(rows,start+3000,adaptive=True,dynamic=True,protected=True)
    assert len(control.closed)==len(plain.closed)==8
    assert len(safe.closed)==2 and safe.balance>=282
    assert safe.skips['дневной лимит потери/отдачи пика']==6
    nextday=a.replay(rows+[row(start+86400,'up')],start+86400+400,adaptive=True,dynamic=True,protected=True)
    assert len(nextday.closed)==3


def test_legacy_payload_unchanged():
    args=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[],down_asks=[],cfg={'fee_pct':1,'slippage':.02},elapsed=75,acquisition_ms=2,event_ms=None,blocked=False,vol5_signal=['normal','up'])
    old=json.loads(pack_snapshot(**args)); new=json.loads(pack_snapshot(**args,adaptive5_signal=feature()))
    assert new.pop('adaptive5')==feature()
    assert new==old and old['vol5']==['normal','up']


def test_report_handler_read_only(tmp_path,monkeypatch):
    db=DB(tmp_path/'test.db',300); db.pause(True)
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:a.START+320)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='adaptive5_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return '\n'.join(c.args[0] for c in msg.answer.await_args_list)
        finally:
            await ui.bot.session.close()
    output=asyncio.run(simulate())
    assert 'Контроль разворот $9' in output and 'дневная защита' in output
    assert '0 закрытий' in output and db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()


def test_recovery_requires_two_new_qualified_observations():
    rec=a.Recovery()
    stamp=a.START*1000
    for n in range(3):
        rec.settle(stamp+n*300000,-9)
    t=rec.until
    assert not rec.permits(t-1,'up','тренд')
    assert not rec.permits(t,'up','тренд')
    rec.reject()
    assert not rec.permits(t+300000,'up','тренд')
    assert not rec.permits(t+600000,'down','отскок')
    assert rec.permits(t+900000,'down','отскок')
    assert rec.losses==0 and rec.until==0


def test_report_reads_real_log_and_waits_for_known_outcome(tmp_path):
    db=DB(tmp_path/'journal.db',300)
    start=a.START
    _,base,samples,winner,known=row(start)
    slug=f'btc-updown-5m-{start}'
    for elapsed,sample in samples.items():
        db.log_market(slug,'BTC',start+300,elapsed//5000,base+elapsed,.5,sample)
    db.finalize_market_log(slug,start+300,known,winner)
    before=a.report(db.path,known-1)
    after=a.report(db.path,known+1)
    assert 'пары с признаками v1: 1' in before
    assert 'Режим 3%: 0 закрытий' in before
    assert 'Режим 3%: 1/1 побед' in after
    assert db.state()['balance']==300 and not db.open_trades()
