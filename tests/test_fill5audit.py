import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from app import adaptive5, bounce5, chart5, config, fill5audit, vol5
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import feature,row

def case(kind, **kw):
    feat = feature(z5=0,z15=-2,body=1) if kind=='bounce' else feature(state='calm') if kind=='route' else feature()
    _,start,samples,*_=row(fill5audit.START,feat=feat,**kw)
    if kind=='chart':
        for k,r in samples.items():
            p=json.loads(r);p['chart5']=dict(v=1,state='normal',prev5=1.,last5=2.,body1=1.);samples[k]=json.dumps(p)
    return start,samples

@pytest.mark.parametrize('kind,fn',[('bounce',bounce5.entry),('v1',adaptive5.entry),
    ('protected',bounce5.protected_reverse),('route',bounce5.routed_entry),('chart',chart5.entry)])
@pytest.mark.parametrize('kw',[{},dict(size=2),dict(price=.69),dict(shift=.03),dict(shift=.01),dict(stale=True),dict(shift=-.01)])
def test_strict_same_decision_as_original(kind,fn,kw):
    start,samples=case(kind,**kw)
    expected=fn(start,samples,9)[0]
    actual=fill5audit.entry(start,samples,9,kind=kind)[0]
    assert actual==expected

@pytest.mark.parametrize('kind',['bounce','v1','protected','route','chart'])
def test_depth_changes_only_fill(kind):
    start,samples=case(kind,size=4)
    for k,data in samples.items():
        p=json.loads(data); p['up_asks'].append([p['up_asks'][0][0]+.01,100]); samples[k]=json.dumps(p)
    assert fill5audit.entry(start,samples,9,kind=kind)[0] is None
    t,reason=fill5audit.entry(start,samples,9,kind=kind,depth=True)
    assert reason is None and t[0]=='up' and t[2]==start+81000 and 0.27<9/t[1]<0.70
    # never reach prices above cap to fill leftover stake
    for k,data in samples.items():
        p=json.loads(data); p['up_asks'][-1][0]=.69; samples[k]=json.dumps(p)
    assert fill5audit.entry(start,samples,9,kind=kind,depth=True)[0] is None

def test_forward_reports_do_not_change_db(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300); db.pause(True)
    rows=[]
    for i,epoch in enumerate([fill5audit.START-300,fill5audit.START,fill5audit.START+300]):
        _,base,samples,winner,known=row(epoch,feat=feature(z5=0,z15=-2,body=1),size=4)
        for k,data in samples.items():
            p=json.loads(data); p['up_asks'].append([.43,100]); samples[k]=json.dumps(p)
        rows.append(('BTC',base,samples,winner,known))
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    before=db.state()
    out=fill5audit.report(db.path,fill5audit.START+550)
    assert 'сигналы 3 · исполнимо 0 → 3' in out
    assert '10 уровней: 1/1 побед' in out
    assert 'Диагностика защиты свежей пары ($9, не портфель)' in out
    assert db.state()==before and not db.open_trades()
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:fill5audit.START+550)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='fill5audit_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return [x.args[0] for x in msg.answer.await_args_list]
        finally:
            await ui.bot.session.close()
    result=asyncio.run(simulate())
    assert result and all(len(s)<4096 for s in result)
    assert 'PAPER · воронка' in result[0]


def test_fresh_pair_can_use_only_a_later_fresh_book_not_future_or_cherrypicked_price():
    start,samples=case('bounce')
    first=json.loads(samples[75000])
    bad=json.loads(samples[81000]);bad['book_seen_ms']['up']=start+77000
    samples[81000]=json.dumps(bad)
    good=dict(first);good["book_seen_ms"]={s:start+86000 for s in vol5.SIDES}
    samples[86000]=json.dumps(good)
    assert vol5.select(sorted(samples))==(75000,81000)
    assert fill5audit.fresh_pair(start,samples)==(75000,86000)
    assert fill5audit.entry(start,samples,9,kind='bounce',depth=True)[0] is None
    assert fill5audit.entry(start,samples,9,kind='bounce',depth=True,retry_fresh=True)[0][2]==start+86000
    def fn(s,w,k):return fill5audit.entry(s,w,k,kind='bounce',depth=True,retry_fresh=True)
    opt=dict(adaptive=True,dynamic=True,protected=True,start_at=fill5audit.START,end_at=fill5audit.END,adaptive_entry=fn,pair_selector=fill5audit.fresh_pair)
    data=[('BTC',start,samples,'up',fill5audit.START+310)]
    assert adaptive5.replay(data,fill5audit.START+83,**opt).opened is None
    assert adaptive5.replay(data,fill5audit.START+87,**opt).opened is not None
    # Fresh first confirmation whose cost has moved too far is not silently
    # replaced by a later, cheaper quote.
    bad['book_seen_ms']['up']=start+81000;bad["up_asks"][0][0]=.48;bad["down_asks"][0][0]=.54
    samples[81000]=json.dumps(bad)
    assert fill5audit.fresh_pair(start,samples)==(75000,81000)
    assert fill5audit.entry(start,samples,9,kind='bounce',depth=True,retry_fresh=True)[0] is None


@pytest.mark.parametrize('bad,good,expected',[(.58,.565,'old_reject_new_pass'),(.56,.575,'old_pass_new_reject')])
def test_fresh_protection_audit_uses_selected_pair_and_asof(bad,good,expected):
    start=fill5audit.START*1000
    def frame(up,dn,seen):
        return json.dumps(dict(vol5=['normal','up'],up_asks=[[up,100]],down_asks=[[dn,100]],
                               book_seen_ms={'up':seen,'down':seen},fee_schedule=[.05,1]))
    samples={75000:frame(.45,.56,start+75000),80000:frame(1.01-bad,bad,start+75000),
             85000:frame(1.01-good,good,start+85000)}
    rows=[('BTC',start,samples,'down',fill5audit.START+310)]
    baseline=fill5audit.entry(start,samples,9.,kind='protected',depth=True,retry_fresh=True)
    snapshot=samples.copy()
    assert fill5audit.fresh_pair(start,samples)==(75000,85000)
    assert not fill5audit.fresh_protection_audit(rows,fill5audit.START+84,'protected')
    counts=fill5audit.fresh_protection_audit(rows,fill5audit.START+85,'protected')
    assert counts['different_pair']==1 and counts[expected]==1
    assert counts==fill5audit.fresh_protection_audit([('BTC',start,samples,'up',fill5audit.START+360)],
                                                   fill5audit.START+85,'protected')
    assert samples==snapshot
    assert fill5audit.entry(start,samples,9.,kind='protected',depth=True,retry_fresh=True)==baseline
