import asyncio
import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock
from app import config, diagnostics5 as d
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from app.reverse5_sessions import Event


def frame(t=10000, bid=.40, ask=.42):
    return {'up_asks':[[ask,100]],'down_asks':[[.60,100]],
            'book_seen_ms':{'up':t,'down':t},
            'bid_snapshot':{'up':[t-100,[[bid,100]]],'down':[t-100,[[.58,100]]]}}


def test_freshness_joint_and_crossing():
    assert d.quote(frame(),10000,'up')[4:6]==('чистый',100)
    assert d.quote(frame(bid=.43),10000,'up')[4]=='пересечён'
    assert d.quote(frame(bid=.42),10000,'up')[4]=='заперт'
    f=frame(bid=.80);f['bid_snapshot']['up'][0]=7900
    assert d.quote(f,10000,'up')[1]=='устарел' and d.quote(f,10000,'up')[4]=='не сопоставимы'
    f['bid_snapshot']['up'][0]=10001
    assert d.quote(f,10000,'up')[1]=='ошибка метки'
    f['bid_snapshot']['up']=None
    assert d.quote(f,10000,'up')[1:4]==('нет метки','уровни','нет данных')
    f=frame();f['bid_snapshot']['up'][1]=[]
    assert d.quote(f,10000,'up')[3:5]==('пустой','не сопоставимы')
    f=frame();f['up_asks']=[[float('nan'),100]]
    assert d.quote(f,10000,'up')[2:5]==('некорректный','уровни','не сопоставимы')


def test_overlap_counts_market_side_cost_no_summing():
    s=d.START*1000; t=s+300000; u=t+300000; outsider=s-300000
    def row(x):return ('BTC',x,{81000:json.dumps(frame(x+81000))},'up',x//1000+310)
    def event(x,side,cost=.5,pnl=None):
        return Event('open' if pnl is None else 'close',x+(81000 if pnl is None else 310000),x,x+81000,side,9,cost,291,0,pnl)
    a=({x:row(x) for x in (s,t,u,outsider)},
       {s:event(s,'up'),t:event(t,'up'),u:event(u,'down'),outsider:event(outsider,'up')},
       {s:event(s,'up',pnl=9),t:event(t,'up',pnl=9)})
    b=({x:row(x) for x in (s,t,u)},
       {s:event(s,'up'),t:event(t,'down')},
       {s:event(s,'up',pnl=8),t:event(t,'down',pnl=-9)})
    assert d.overlap(a,b)==(3,3,2,1,0,1,1,1,2,18,2,-1)
    b[1][s]=event(s,'up',cost=.51)
    assert d.overlap(a,b)[7]==0


def test_report_and_telegram_read_only(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    s=d.fresh5.START; slug=f'btc-updown-5m-{s}'
    payload=json.dumps(frame(s*1000+75000))
    db.log_market(slug,'BTC',s+300,15,s*1000+75000,.5,payload)
    db.log_fresh5(slug,'BTC',s+300,75,s*1000+75000,payload)
    db.finalize_market_log(slug,s+300,s+311,'UP')
    with sqlite3.connect(db.path) as c:before=list(c.iterdump())
    now=s+620; out=d.report(db.path,now)
    assert 'чистые 1' in out and 'Brier=' in out and 'медиана получения 11с' in out
    assert 'Реальных ордеров нет' in out
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:now)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            h=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='diagnostics5_report')
            m=SimpleNamespace(answer=AsyncMock());await h(m)
            assert m.answer.await_count>=1
            assert all(len(call.args[0].encode('utf-16-le'))//2<4096 for call in m.answer.await_args_list)
            assert 'PAPER' in m.answer.await_args_list[0].args[0]
        finally:await ui.bot.session.close()
    asyncio.run(simulate())
    with sqlite3.connect(db.path) as c:assert list(c.iterdump())==before
    assert not db.open_trades() and db.state()['paused']

def test_occupied_attribution_does_not_count_invalid_or_backdate():
    s=d.START*1000
    rows={s:('BTC',s,{'sentinel':'ok'},'up',s//1000+900),
          s+300000:('BTC',s+300000,{'sentinel':'no'},'down',None)}
    calls=[]
    def fn(start,samples,stake):
        calls.append((start,samples,stake))
        if samples['sentinel']=='ok':return ('up',20,s,'test'),None
        return None,'нет сигнала'
    audit={s:'предыдущая позиция не рассчитана',s+300000:'предыдущая позиция не рассчитана',
           s+600000:'дневной лимит потери/отдачи пика',s-300000:'предыдущая позиция не рассчитана'}
    total,eligible,other=d.blocked_windows(rows,audit,fn)
    assert (total,eligible)==(2,1) and other=={'нет сигнала':1}
    assert calls==[(s,{'sentinel':'ok'},9.),(s+300000,{'sentinel':'no'},9.)]
