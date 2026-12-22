import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import adaptive5, combined5 as c, config, fill5audit, vol5
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import feature,row


def test_threshold_causal_and_bounded():
    t=c.START
    data=[row(t+(i-30)*300,feat=feature(z15=.7)) for i in range(30)]
    data += [row(t,feat=feature(z15=10.)),row(t+300,feat=feature(z15=.1))]
    a=c.thresholds(data,t+600)
    assert a[t*1000]==.7
    changed=[(*r[:3],'down' if r[3]=='up' else 'up',r[4]+10000) for r in data]
    assert c.thresholds(changed,t+600)==a
    assert c.thresholds(data[:24],t+600)[data[23][1]]==1.
    assert c.threshold([('normal',.2)]*24,'normal')==.65
    assert c.threshold([('normal',4)]*24,'normal')==1.25
    assert c.threshold([('normal',.6)]*50,'calm')==1.


def test_adaptive_threshold_does_not_remove_other_gates():
    f=feature(z15=-.8,z5=-1.2,body=.8)
    assert c.bounce_signal(f,1.)[0] is None
    assert c.bounce_signal(f,.7)[0]=='up'
    for change in (dict(e15=.1),dict(body=.2),dict(state='high'),dict(body=-.8)):
        assert c.bounce_signal(f|change,.7)[0] is None


def test_one_signal_no_duplicates_and_calm_priority():
    _,s,samples,*_=row(c.START,feat=feature(z15=-2,z5=-2,body=1))
    first=json.loads(samples[75000])
    ss,_=c.signals(first,1.)
    assert {'v1','bounce','route','protected'}==set(ss)
    assert c.choice(first,1.,'combined')[0]=='up'
    trade,reason=c.entry(s,samples,9)
    assert trade and 'Адаптивные режимы' in trade[3] and reason is None
    first['adaptive5']['state']='calm'
    first['vol5']=['calm','up']
    assert c.choice(first,1.,'combined')[0]=='down'


def test_no_fallback_after_price_rejection_and_min_cost():
    _,s,ss,*_=row(c.START,shift=.015)
    # Strict routed protection rejects price increase even if the other branch passes.
    assert c.entry(s,ss,9,kind='v1')[0] is not None
    assert c.entry(s,ss,9)[0] is None
    for kw in (dict(price=.21),dict(price=.68),dict(stale=True),dict(feat=feature(state='high'))):
        _,s,ss,*_=row(c.START,**kw)
        assert c.entry(s,ss,9)[0] is None


def test_fresh_frame_uses_exact_pair_and_not_future_price():
    _,s,ss,*_=row(c.START)
    stale=json.loads(ss[81000]);stale['book_seen_ms']['up']=s+77000
    ss[81000]=json.dumps(stale)
    good=json.loads(ss[75000]);good['book_seen_ms']={x:s+86000 for x in vol5.SIDES}
    ss[86000]=json.dumps(good)
    assert c.entry(s,ss,9)[0] is None
    assert c.entry(s,ss,9,fresh=True)[0][2]==s+86000
    # Fresh confirmation with worse ask must not be swapped for a later better one.
    stale['book_seen_ms']['up']=s+81000
    stale['up_asks'][0][0]=.435
    stale['down_asks'][0][0]=.585
    ss[81000]=json.dumps(stale)
    assert c.entry(s,ss,9,fresh=True)[0] is None


def test_forward_wallet_settlement_and_guard():
    start=c.START
    data=[row(start-300),row(start,known=start+401),row(start+300),row(start+600)]
    r=adaptive5.replay(data,start+1000,adaptive=True,dynamic=True,protected=True,
        start_at=start,end_at=c.END,adaptive_entry=c.entry)
    assert len(r.closed)==2 and r.closed[0][1]==9 and r.closed[1][1]>9
    assert r.skips['предыдущая позиция не рассчитана']==1
    losses=[row(start+300*i,'down') for i in range(8)]
    r=adaptive5.replay(losses,start+2600,adaptive=True,dynamic=True,protected=True,
        start_at=start,end_at=c.END,adaptive_entry=c.entry)
    assert len(r.closed)==2 and r.balance>=282
    assert r.skips['дневной лимит потери/отдачи пика']==6


def test_real_journal_report_and_telegram(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    for start in [c.START-300,c.START,c.START+300]:
        _,base,samples,winner,known=row(start)
        slug=f'btc-updown-5m-{start}'
        for elapsed,p in samples.items():
            db.log_market(slug,'BTC',start+300,elapsed//5000,base+elapsed,.5,p)
        db.finalize_market_log(slug,start+300,known,winner)
    before=db.state()
    assert 'ещё не начались' in c.report(db.path,c.START-1)
    out=c.report(db.path,c.START+620)
    assert 'Новых окон 2' in out
    assert 'Общий: строгий порог: 2/2 побед' in out
    assert 'Общий: относительный порог: 2/2 побед' in out
    assert 'Общий: относительный + свежая пара: 2/2 побед' in out
    assert db.state()==before and not db.open_trades()
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:c.START+620)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='combined5_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return [x.args[0] for x in msg.answer.await_args_list]
        finally:
            await ui.bot.session.close()
    result=asyncio.run(simulate())
    assert result and all(len(s)<4096 for s in result)
    assert 'единый портфель' in result[0]
    assert db.state()==before and not db.open_trades()


def consistent_row(*args,**kwargs):
    asset,start,samples,winner,known=row(*args,**kwargs)
    for t,raw in list(samples.items()):
        f=json.loads(raw);feat=f['adaptive5']
        f['vol5']=[feat['state'],'up' if feat['body']>0 else 'down' if feat['body']<0 else None]
        samples[t]=json.dumps(f)
    return asset,start,samples,winner,known


def test_quality_requires_actual_book_confirmation_for_fallback():
    # A calm reversal with declining normalized UP quote passes old protection
    # but must not pass the new independent candidate.
    _,s,samples,*_=consistent_row(c.QUALITY_START,feat=feature(state='calm',z15=.1,z5=.1,body=-1),shift=-.01)
    assert c.entry(s,samples,9,kind='combined',fresh=True)[0] is not None
    trade,reason=c.entry(s,samples,9,kind='quality',fresh=True)
    assert trade is None and reason=='нет подтверждения стаканом'
    _,s,samples,*_=consistent_row(c.QUALITY_START,feat=feature(state='calm',z15=.1,z5=.1,body=-1))
    assert c.entry(s,samples,9,kind='quality',fresh=True)[0] is not None


def test_quality_rejects_calm_reversal_against_directional_model():
    _,s,samples,*_=consistent_row(c.QUALITY_START,feat=feature(state='calm',body=-1))
    assert c.entry(s,samples,9,kind='combined',fresh=True)[0] is not None
    assert c.entry(s,samples,9,kind='quality',fresh=True)[1]=='сигнал: разворот против направленного сигнала'


def test_quality_report_independent_cutoff_and_outcome():
    from tempfile import TemporaryDirectory
    from pathlib import Path
    with TemporaryDirectory() as d:
        db=DB(Path(d)/'journal.db',300);db.pause(True)
        for start in [c.QUALITY_START-300,c.QUALITY_START,c.QUALITY_START+300]:
            _,base,samples,winner,known=consistent_row(start,feat=feature(state='calm',z15=.1,z5=.1,body=-1),shift=-.01)
            slug=f'btc-updown-5m-{start}'
            for elapsed,p in samples.items():
                db.log_market(slug,'BTC',start+300,elapsed//5000,base+elapsed,.5,p)
            db.finalize_market_log(slug,start+300,known,winner)
        state=db.state()
        assert 'Новые окна проверки качества ещё не начались' in c.report(db.path,c.QUALITY_START-1)
        out=c.report(db.path,c.QUALITY_START+620)
        assert 'Контроль качества: исходный общий: 2/2 побед' in out
        assert 'Кандидат качества: подтверждённый: 0 закрытий' in out
        assert 'нет подтверждения стаканом 2' in out
        assert db.state()==state and not db.open_trades()
