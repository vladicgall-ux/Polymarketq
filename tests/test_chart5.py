import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import chart5, calm5, config, reverse5_sessions, vol5
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import bars, row


def chart_feature(**kw):
    return dict(v=1,state='normal',prev5=1.,last5=1.5,body1=.8)|kw


def test_closed_five_minute_bodies_no_live_tail():
    t=chart5.START
    b=bars(t)
    f=chart5.features(b,t)
    assert f is not None
    b[-1]['c']=1e10
    assert chart5.features(b,t)==f
    b[-15]['t']+=1
    assert chart5.features(b,t) is None


def test_modes_and_rejections():
    assert chart5.classify(chart_feature())==('up','продолжение 5m')
    assert chart5.classify(chart_feature(body1=-1))==('down','отскок 5m')
    for kw in ({'state':'high'},{'prev5':-1},{'last5':.1},{'body1':.1},{'last5':float('nan')}):
        assert chart5.classify(chart_feature(**kw))[0] is None


def test_quote_guards_and_independent_report(tmp_path,monkeypatch):
    def make(t,asset='BTC',**kw):
        _, start, samples, winner, known = row(t,**kw)
        for k,v in samples.items():
            snapshot=json.loads(v);snapshot['chart5']=chart_feature();samples[k]=json.dumps(snapshot)
        return asset,start,samples,winner,known
    t=chart5.START
    ok=make(t)
    assert chart5.entry(ok[1],ok[2],9)[0][0]=='up'
    for kw in ({'shift':.03},{'stale':True},{'price':.69},{'size':2},{'price':.21}):
        r=make(t,**kw);assert chart5.entry(r[1],r[2],9)[0] is None
    db=DB(tmp_path/'scratch.db',300);db.pause(True)
    rows=[make(t-300),ok,make(t,'ETH'),make(chart5.END)]
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    out=chart5.report(db.path,t+311)
    assert out.count('График 5m: 1/1 побед')==2
    assert db.state()['paused'] and db.state()['balance']==300
    assert 'Новые окна ещё не начались' in chart5.report(db.path,t-1)
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:t+311)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='chart5_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    assert 'График 5m: 1/1' in asyncio.run(simulate())


def test_archived_experiments_keep_past_and_reject_new_entries():
    t=reverse5_sessions.END
    assert t==calm5.END
    # New windows at and after cutoff are rejected; an earlier position settles.
    data=[row(t-300),row(t),row(t+300)]
    events,*_=reverse5_sessions.replay(data,t+700,dynamic=True)
    assert [e.kind for e in events]==['open','close']
    assert events[0].start==(t-300)*1000


def test_control_audit_exact_first_cause_without_changing_results(tmp_path, monkeypatch):
    from app import adaptive5
    t=chart5.START
    def make(start, winner='down', **kw):
        a,ts,s,w,k=row(start,winner,**kw)
        for frame,value in s.items():
            snap=json.loads(value); snap['chart5']=chart_feature(); s[frame]=json.dumps(snap)
        return a,ts,s,w,k
    rows=[make(t+i*300, winner='up') for i in range(4)]
    rows += [make(t+1200,stale=True),make(t+1500,price=.95),row(t+1800)]
    now=t+2111
    common=[r for r in rows if chart5.feature_for(r[2],r[1],now) is not None]
    kw=dict(adaptive=True,dynamic=True,protected=True,start_at=t,end_at=chart5.END,adaptive_entry=chart5.control,market_asset='BTC',collect_events=True)
    before=adaptive5.replay(common,now,**kw)
    audit={}
    after=adaptive5.replay(common,now,audit=audit,**kw)
    assert before==after
    assert len(audit)==len(common)
    assert sum(after.skips.values())+sum(x is None for x in audit.values())==len(common)
    assert after.skips['дневной лимит потери/отдачи пика']>0
    assert after.skips['стаканы или комиссия']>0
    db=DB(tmp_path/'audit.db',300); db.pause(True)
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    out=chart5.report(db.path,now)
    assert 'Аудит контроля BTC (первая причина на окно)' in out
    assert 'исключено без пары/признаков 1' in out
    assert 'Последние 2ч' in out and 'Последние 5 решений' in out
    assert 'дневной лимит потери/отдачи пика:' in out
    assert 'стаканы или комиссия:' in out
    assert out.count('Аудит контроля BTC')==1
    assert adaptive5.summary(before.closed) in out
    assert db.state()['balance']==300 and db.state()['paused']
