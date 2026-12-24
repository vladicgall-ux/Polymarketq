import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import triple5 as t, config, reportall
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import row, feature


def sample(start, winner='up', **kwargs):
    a,s,w,y,k=row(start,winner,feat=feature(body=-1),**kwargs)
    for ts,raw in list(w.items()):
        d=json.loads(raw);d['chart5']={'v':1,'state':'normal','prev5':-1.,'last5':-1.,'body1':-1.}
        w[ts]=json.dumps(d)
    return a,s,w,y,k


def test_shared_wallet_and_duplicates():
    x=t.START; rows=[sample(x),sample(x+300)]
    r,s=t.replay(rows,x+700)
    assert len(r.closed)==2 and len(r.events)==4
    assert len(s[x*1000])==3 and r.skips['совпавшие входы объединены']==4
    assert r.closed[0][1]==9 and r.closed[1][1]>9
    assert r.events[0].cost>=.27 and r.events[0].cost<=.70
    assert r.balance>300
    # Controls are independent, not three times the exposure in one window.
    for n in t.NAMES:
        control,_=t.replay(rows,x+700,(n,))
        assert len(control.closed)==2


def test_unsettled_blocks_and_risk_guard():
    x=t.START
    r,_=t.replay([sample(x,known=x+401),sample(x+300),sample(x+600)],x+1000)
    assert len(r.closed)==2 and r.skips['предыдущая позиция не рассчитана']==1
    r,_=t.replay([sample(x+i*300,'down') for i in range(8)],x+3000)
    assert len(r.closed)==2 and r.balance>=282 and r.skips['дневной лимит потери/отдачи пика']==6
    r,_=t.replay([sample(x,known=x+401)],x+200)
    assert len(r.events)==1 and r.opened and not r.closed


def test_conflict_and_no_future_veto(monkeypatch):
    x=t.START;a,s,w,y,k=sample(x)
    def enter(side,stamp):
        return lambda start,visible,stake: ((side,stake/.5,stamp,'test'),None)
    def plan(start,samples,now):
        return [(s+81000,t.NAMES[0],enter('up',s+81000)),(s+81000,t.NAMES[1],enter('down',s+81000))]
    monkeypatch.setattr(t,'candidates',plan)
    r,_=t.replay([(a,s,w,y,k)],x+400)
    assert not r.events and r.skips['конфликт направлений']==1
    def delayed_plan(start,samples,now):
        return [(s+81000,t.NAMES[0],enter('up',s+81000)),(s+86000,t.NAMES[1],enter('down',s+86000))]
    monkeypatch.setattr(t,'candidates',delayed_plan)
    r,_=t.replay([(a,s,w,y,k)],x+400)
    assert len(r.closed)==1 and r.events[0].entered==s+81000


def test_no_backdating_or_missing_features():
    x=t.START
    r,_=t.replay([sample(x-300),sample(x)],x+75)
    assert not r.events
    r,_=t.replay([row(x)],x+500)
    assert not r.events
    # Case in original lower 20c ask band, but outside shared 27c all-in.
    r,_=t.replay([sample(x,price=.21)],x+500)
    assert not r.events
    r,_=t.replay([sample(t.END)],t.END+400)
    assert not r.events


def test_db_readonly_report_handler_and_notice_dedupe(tmp_path,monkeypatch):
    x=t.START; db=DB(tmp_path/'journal.db',300);db.pause(True)
    _,base,samples,winner,known=sample(x)
    slug=f'btc-updown-5m-{x}'
    for elapsed,p in samples.items():
        db.log_market(slug,'BTC',x+300,elapsed//5000,base+elapsed,.5,p)
    db.finalize_market_log(slug,x+300,known,winner)
    state=db.state(); now=x+400
    assert 'три контроля' in t.report(db.path,now)
    assert t.COMBINED+': 1/1 побед' in t.report(db.path,now)
    assert 'triple5' in dict(reportall.collect(db.path,now))
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:now)
    async def verify():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            h=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='triple5_report')
            msg=SimpleNamespace(answer=AsyncMock());await h(msg)
            assert '1/1 побед' in msg.answer.await_args.args[0]
        finally:await ui.bot.session.close()
        mock=SimpleNamespace(admin_id=lambda:1,notify=AsyncMock(return_value=True))
        ledger=tmp_path/'notices.db'
        await t.notify_recent(db.path,ledger,mock,now,x*1000)
        await t.notify_recent(db.path,ledger,mock,now,x*1000)
        assert mock.notify.await_count==2
        for call in mock.notify.await_args_list:
            assert call.args[1] == f'https://polymarket.com/event/btc-updown-5m-{x}'
            assert 'виртуально' in call.args[0]
    asyncio.run(verify())
    assert db.state()==state and not db.open_trades()


def test_five_loss_guard_isolated_same_window_control():
    x=t.GUARD_START
    rows=[sample(x-300,'down')]+[sample(x+i*300,'down') for i in range(8)]
    control,_=t.replay(rows,x+3000,start_at=x)
    candidate,_=t.replay(rows,x+3000,start_at=x,loss_streak=True)
    assert len(control.closed)==2
    assert len(candidate.closed)==5 and candidate.loss_streak.losses==5
    assert candidate.skips['пауза после 5 убытков подряд']==3
    assert candidate.balance<control.balance and abs(candidate.balance-257.64)<.1
    assert len(candidate.events)==10
    # Unsettled results are never counted as losses.
    pending,_=t.replay([sample(x,'down',known=x+500)],x+200,start_at=x,loss_streak=True)
    assert pending.opened and pending.loss_streak.losses==0
    assert 'ещё не начались' in '\n'.join(t.guard_lines(rows,x-1))
    assert 'Защита 5 убытков подряд: 0/5' in '\n'.join(t.guard_lines(rows,x+3000))


def test_five_losses_pause_until_next_day_and_win_resets():
    g=t.LossStreakGuard(); x=t.GUARD_START*1000
    for i in range(4):
        g.settle(x+i*1000,-9)
    assert g.permits(x+4000)
    g.settle(x+4000,5)
    assert g.losses==0 and g.max_losses==4
    for i in range(5):
        g.settle(x+10000+i*1000,-9)
    assert not g.permits(x+15000)
    assert g.permits(x+86400000) and g.losses==0
    assert g.max_losses==5


def test_five_loss_streak_crosses_midnight_before_pause():
    g=t.LossStreakGuard()
    midnight=int(t.datetime(2026,12,25,0,0,tzinfo=t.vol5.LOCAL).timestamp())*1000
    for i in range(4):g.settle(midnight-5000+i*1000,-1)
    assert g.permits(midnight+1000) and g.losses==4
    g.settle(midnight+1000,-1)
    assert not g.permits(midnight+2000)
    assert g.permits(midnight+86400000)


def test_guard_variant_notify_independent_ledger(tmp_path):
    x=t.GUARD_START; db=DB(tmp_path/'journal.db',300);db.pause(True)
    _,base,samples,winner,known=sample(x)
    for elapsed,p in samples.items():
        db.log_market(f'btc-updown-5m-{x}','BTC',x+300,elapsed//5000,base+elapsed,.5,p)
    db.finalize_market_log(f'btc-updown-5m-{x}',x+300,known,winner)
    before=db.state()
    async def verify():
        mock=SimpleNamespace(admin_id=lambda:1,notify=AsyncMock(return_value=True))
        for variant in (False,True):
            ledger=tmp_path/f'{variant}.db'
            await t.notify_recent(db.path,ledger,mock,x+400,x*1000,loss_streak=variant)
            await t.notify_recent(db.path,ledger,mock,x+400,x*1000,loss_streak=variant)
        assert mock.notify.await_count==4
        assert all('защита 5 убытков' in call.args[0] for call in mock.notify.await_args_list[2:])
    asyncio.run(verify())
    assert db.state()==before and not db.open_trades()
