import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiogram.types import Message
from app import config, reportall, fresh5
from app.bot import Guard, TelegramUI
from app.db import DB
from app.settings import Settings
from app.main import Runtime

OWNER=1769458013
PEER=9031730371


def event(uid=PEER,text='/reportall',chat_id=None,chat_type='private',is_bot=True,**extra):
    body={'message_id':1,'date':1,'chat':{'id':uid if chat_id is None else chat_id,'type':chat_type},
          'from':{'id':uid,'is_bot':is_bot,'first_name':'Test'},'text':text}
    body.update(extra)
    return Message.model_validate(body)


def guard_ui(admin=OWNER):
    return SimpleNamespace(admin_id=lambda:admin,rate_ok=Mock(return_value=True),
                           bridge_report_rate_ok=Mock(return_value=True),report_all=AsyncMock())


def test_bridge_fail_closed_and_no_admin_dispatch(monkeypatch):
    monkeypatch.setattr(config,'MODE','paper')
    monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',PEER)
    ui=guard_ui(); handler=AsyncMock(); guard=Guard(ui)
    async def go():
        for message in [event(uid=9),event(uid=OWNER,is_bot=True),event(uid=PEER,is_bot=False),
                        event(chat_id=9),event(chat_type='group'),event(text='/start'),
                        event(text='/setstake 90'),event(text='/reset CONFIRM'),event(text='/pause'),
                        event(text='/resume'),event(text='/reportall x'),event(text='/reportall@Polymarkertest_bot'),
                        event(text='/reportall\n/reset CONFIRM'),event(text='reportall'),
                        event(via_bot={'id':8,'is_bot':True,'first_name':'Other'}),
                        event(forward_origin={'type':'hidden_user','date':1,'sender_user_name':'Fake'})]:
            await guard(handler,message,{})
        assert ui.report_all.await_count==0 and handler.await_count==0
        assert ui.bridge_report_rate_ok.call_count==0
        await guard(handler,event(),{})
        assert ui.report_all.await_count==1 and handler.await_count==0
        assert ui.report_all.await_args.kwargs=={"bridge":True}
        await guard(handler,event(uid=OWNER,is_bot=False,text='/status'),{})
        assert handler.await_count==1 and ui.report_all.await_count==1
        monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',0)
        await guard(handler,event(),{})
        monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',9)
        await guard(handler,event(uid=9),{})
        monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',PEER)
        monkeypatch.setattr(config,'MODE','live')
        await guard(handler,event(),{})
        monkeypatch.setattr(config,'MODE','paper')
        other=guard_ui(0)
        await Guard(other)(handler,event(),{})
        assert handler.await_count==1 and ui.report_all.await_count==1 and other.report_all.await_count==0
    asyncio.run(go())


def test_rate_limit_and_normal_owner_independent(tmp_path,monkeypatch):
    monkeypatch.setattr(config,'TOKEN','123456:test-only')
    monkeypatch.setattr(config,'ADMIN_ID',OWNER)
    monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',PEER)
    monkeypatch.setattr(config,'MODE','paper')
    t=[10.]
    monkeypatch.setattr('app.bot.time.monotonic',lambda:t[0])
    db=DB(tmp_path/'journal.db',300);before=db.state()
    async def go():
        ui=TelegramUI(db,Settings(db),Runtime()); ui.report_all=AsyncMock(); guard=Guard(ui); handler=AsyncMock()
        try:
            await guard(handler,event(),{}); await guard(handler,event(),{})
            t[0]=309.9
            await guard(handler,event(),{}); assert ui.report_all.await_count==1
            await guard(handler,event(uid=OWNER,is_bot=False,text='/reportall'),{})
            assert handler.await_count==1
            t[0]=310.0
            await guard(handler,event(),{}); assert ui.report_all.await_count==2
            assert handler.await_count==1 and db.state()==before
        finally:await ui.bot.session.close()
    asyncio.run(go())


@pytest.mark.parametrize('bad',[1,-1,OWNER,1234])
def test_invalid_bridge_config_fail_closed(monkeypatch,bad):
    monkeypatch.setattr(config,'TOKEN','123456:test-only')
    monkeypatch.setattr(config,'MODE','paper')
    monkeypatch.setattr(config,'ADMIN_ID',OWNER)
    monkeypatch.setattr(config,'PAPER_REPORT_BRIDGE_ID',bad)
    with pytest.raises(RuntimeError,match='reports-only bridge'):config.validate()


def test_actual_bridge_report_is_read_only_and_correlated(tmp_path,monkeypatch):
    monkeypatch.setattr(config,'TOKEN','123456:test-only')
    monkeypatch.setattr(config,'ADMIN_ID',OWNER)
    monkeypatch.setattr('time.time',lambda:fresh5.START+620)
    db=DB(tmp_path/'journal.db',300);db.pause(True);before=db.state()
    async def go():
        ui=TelegramUI(db,Settings(db),Runtime()); msg=SimpleNamespace(message_id=55,answer=AsyncMock())
        try:
            await ui.report_all(msg,bridge=True)
            assert len(msg.answer.await_args_list)>=11
            for call in msg.answer.await_args_list:
                assert '/reportall' in call.args[0] and 'Реальных ордеров нет' in call.args[0]
                assert call.kwargs['reply_parameters'].message_id==55
            assert db.state()==before and not db.open_trades()
        finally:await ui.bot.session.close()
    asyncio.run(go())
