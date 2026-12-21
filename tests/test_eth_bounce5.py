import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import bounce5, config, eth_bounce5 as eth
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import feature, row

VALID = feature(z5=0, z15=-2, body=1)


def write_window(db, asset, epoch, winner="up", *, feat=VALID, known=None, **kw):
    _, base, samples, actual, resolved = row(epoch,winner,feat=feat,known=known,**kw)
    slug = f"{asset.lower()}-updown-5m-{epoch}"
    for elapsed, sample in samples.items():
        db.log_market(slug,asset,epoch+300,elapsed//5000,base+elapsed,.5,sample)
    db.finalize_market_log(slug,epoch+300,resolved,actual)


def test_separate_assets_cutoff_real_handler(tmp_path,monkeypatch):
    db = DB(tmp_path/'journal.db',300)
    db.pause(True)
    s = eth.START
    write_window(db,'ETH',s-300)
    write_window(db,'BTC',s-300)
    write_window(db,'ETH',s)
    write_window(db,'BTC',s,'down')
    write_window(db,'ETH',s+300,shift=-.01)
    write_window(db,'BTC',s+300,feat=feature(state='high'))
    write_window(db,'ETH',s+600,price=.69)
    write_window(db,'ETH',s+900,stale=True)

    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:s+1250)
    state = db.state()
    btc_before = bounce5.report(db.path,s+1250)
    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='ethbounce5_report')
            m=SimpleNamespace(answer=AsyncMock())
            await fn(m)
            return m.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    out = asyncio.run(simulate())
    assert 'ETH: 1/1 побед' in out
    assert 'BTC 1 + ETH 1 = 2' in out and 'у обоих: 1' in out
    assert 'с парой и признаками 4' in out
    assert 'просадка $0.00' in out
    assert db.state() == state and not db.open_trades()
    assert bounce5.report(db.path,s+1250)==btc_before


def test_alert_is_only_for_observed_entries_and_settled_outcomes(tmp_path):
    db = DB(tmp_path/'journal.db',300)
    s = eth.START
    write_window(db,'ETH',s-300)
    write_window(db,'BTC',s-300)
    write_window(db,'ETH',s,known=s+405)
    write_window(db,'BTC',s,'down')
    write_window(db,'ETH',s+300)
    ledger=tmp_path/'notices.sqlite3'
    notify=AsyncMock(return_value=True)
    async def send():
        ui=SimpleNamespace(admin_id=lambda:7,notify=notify)
        await eth.notify_recent(db.path,ledger,ui,s+100,s*1000)
        assert notify.await_count==2
        assert all('Вход' in c.args[0] and 'PAPER' in c.args[0] for c in notify.await_args_list)
        assert not any('Победа' in c.args[0] or 'Убыток' in c.args[0] for c in notify.await_args_list)
        await eth.notify_recent(db.path,ledger,ui,s+404,s*1000)
        assert notify.await_count==3 and 'BTC' in notify.await_args.args[0] and 'Убыток' in notify.await_args.args[0]
        await eth.notify_recent(db.path,ledger,ui,s+900,s*1000)
        assert notify.await_count==4 and 'ETH' in notify.await_args.args[0] and 'Победа' in notify.await_args.args[0]
        assert notify.await_args.args[1].endswith(f'eth-updown-5m-{s}')
        await eth.notify_recent(db.path,ledger,ui,s+900,s*1000)
        assert notify.await_count==4
    asyncio.run(send())


def test_stop_excludes_future_window_but_old_one_can_settle(tmp_path):
    db=DB(tmp_path/'journal.db',300)
    write_window(db,'ETH',eth.END-300,known=eth.END+10)
    write_window(db,'ETH',eth.END)
    assert 'ещё не начались' in eth.report(db.path,eth.START-1)
    events = eth.events_since(db.path,eth.END+100,(eth.END-300)*1000)
    assert [(a,e.kind) for a,e in events] == [('ETH','open'),('ETH','close')]
    assert 'Новые входы завершены' in eth.report(db.path,eth.END+100)
