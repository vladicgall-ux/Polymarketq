import hashlib
from pathlib import Path
import pytest
from app import adaptive5, chart5, paired_chart5 as pair, smart_window5 as smart, paper_epoch5 as ep, reportall, stake_compare5
from app.db import DB
from test_paired_chart5 import row
from test_smart_window5 import window

T=ep.START

def opts():
    return dict(adaptive=True,dynamic=True,protected=True,start_at=chart5.START,end_at=chart5.END,
                adaptive_entry=chart5.control,market_asset='BTC',collect_events=True)


def test_legacy_identical_and_new_stakes_no_risk_pauses():
    rows=[row(T+i*300,winner='down') for i in range(-4,12)]
    now=T+12*300+30
    fresh=adaptive5.replay(rows,now,**opts(),paper_epoch=True)
    legacy=adaptive5.replay(rows,now,**{**opts(),'end_at':T})
    assert fresh==legacy
    assert fresh.events==legacy.events
    assert all(e.start<T*1000 for e in fresh.events)
    r=fresh.epoch_result
    assert len(legacy.closed)==2
    assert len(r.closed)==12
    assert [x[1] for x in r.closed[:3]]==pytest.approx([3.,2.97,2.94])
    assert r.balance<282
    assert not r.skips['дневной лимит потери/отдачи пика']
    assert not r.skips['пауза после 5 убытков подряд']
    assert all(e.start>=T*1000 for e in r.events)
    # Full result after period cutover is deterministic even when future data present.
    before=adaptive5.replay(rows,T-1,**opts(),paper_epoch=True)
    assert not getattr(before,'epoch_split',False)
    assert before==adaptive5.replay(rows,T-1,**opts())


def test_pending_legacy_waits_and_technical_checks_unchanged():
    rows=[row(T-300,known=T+200),row(T),row(T+300,stale=True),row(T+600,fee=()),row(T+900),row(T+1200)]
    p=adaptive5.replay(rows,T+100,**opts(),paper_epoch=True)
    assert p.opened is not None and p.epoch_result is None
    open_before=p.opened
    assert open_before[2]==9
    r=adaptive5.replay(rows,T+1550,**opts(),paper_epoch=True)
    new=r.epoch_result
    assert new.skips[ep.WAIT_REASON]==1
    assert new.skips['стаканы или комиссия']==2
    assert len(new.closed)==2
    assert new.closed[0][1]==3.
    assert all(e.start>=T*1000+900000 for e in new.events)
    assert r.closed[0][1]==9
    # An archived test remains archived: no new entries or extra portfolio.
    archived=adaptive5.replay(rows,T+1550,**{**opts(),'end_at':T-1},paper_epoch=True)
    assert not getattr(archived,'epoch_split',False)


def test_paired_shared_order_and_no_risk_pause():
    rows=[row(T-300,known=T+100)] + [row(T+i*300,a,winner='down') for i in range(12) for a in ('BTC','ETH')]
    now=T+12*300+30
    items=pair.decisions(rows,now)
    old=pair.replay(items,now,paper_epoch=True)
    prev=pair.replay([d for d in items if d.start<T*1000],now)
    assert old.trace==prev.trace and old.result==prev.result
    new=old.epoch_study
    assert old.result.epoch_result is new.result
    assert len(new.trace)==11 and all(x[1]=='BTC' for x in new.trace)
    assert new.trace[0][2]==(T+300)*1000
    assert new.trace[0][3]==3
    assert new.result.skips[ep.WAIT_REASON]==2
    assert new.result.skips['предыдущая позиция не рассчитана']==11
    assert new.result.balance<282
    assert not new.result.skips['дневной лимит потери/отдачи пика']
    assert not new.result.skips['пауза после 5 убытков подряд']


def test_smart_period_no_reentry_guard_technical_recheck_preserved():
    rows=[window(start=(T-300)*1000,known=T+200)]
    for i in range(12):
        rows.extend(window(a,(T+i*300)*1000,winner='down') for a in ('BTC','ETH'))
    now=T+12*300+30
    old=smart.replay(rows,now,3,10,True,paper_epoch=True)
    prev=smart.replay(rows[:1],now,3,10,True)
    assert old.trace==prev.trace and old.result==prev.result
    new=old.result.epoch_result
    assert len(new.closed)==11
    assert new.closed[0][1]==3
    assert new.balance<282
    assert not new.skips['дневной лимит потери/отдачи пика']
    assert not new.skips['пауза после 5 убытков подряд']
    assert new.skips[ep.WAIT_REASON]==6
    assert new.skips['предыдущая позиция не рассчитана']>0
    # bad recheck frame invalidates candidate; cannot create position by tolerance.
    bad=window(start=T*1000,all_pairs=False)
    bad.frames[2][1]['legacy']=None
    r=smart.replay([bad],T+400,1,1,False,paper_epoch=True)
    assert not r.result.epoch_result.closed and r.result.epoch_result.opened is None


def test_36_old_32_unique_new_plus_4_explicit_alias_readonly(tmp_path):
    db=DB(tmp_path/'journal.db',300)
    db.pause(True)
    before=hashlib.sha256(Path(db.path).read_bytes()).hexdigest()
    result=reportall.collect(db.path,T+1)
    body=dict(result)['chart5']
    rows=[l for l in body.splitlines() if l.startswith('  Новый PAPER 1% · ')]
    assert len(rows)==36
    assert sum('портфель не создаётся' in l for l in rows)==4
    assert sum('портфель не создаётся' not in l for l in rows)==32
    assert 'Разделение периодов PAPER' in body
    assert 'Реальных ордеров нет' in body
    assert 'Сравнение на одинаковых' in body
    assert 'независимая оценка направления flow2' in body
    assert 'ошибка расчёта' not in body.lower()
    assert all(len(m.encode('utf-16-le'))//2<4096 for m in reportall.messages(result,T+1))
    assert hashlib.sha256(Path(db.path).read_bytes()).hexdigest()==before
    assert db.state()['paused'] and not db.open_trades()
    _,old=stake_compare5.compare([],T+1,'BTC')
    assert [r.epoch_alias for _,r,_ in old]==[False,True,True]
    assert old[0][1].epoch_result.balance==300
