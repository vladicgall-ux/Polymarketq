"""Regression tests for isolated forward-only PAPER hardening."""
import asyncio
import sqlite3
import time

import pytest

from app import market_data
from app.db import DB
from app.engine import Engine
from app.health import supervise_critical
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy
from test_engine import EPOCH, FakeFeed, FakeMD, Notes


@pytest.mark.parametrize('bad',[None, (True,1), (float('nan'),1), (.05,0)])
def test_unknown_or_invalid_tariff_cannot_enter_any_new_main_paper_path(tmp_path,bad):
    class Market(FakeMD):
        async def event(self,slug):
            return {**await super().event(slug),'fee_schedule':bad}
    db=DB(tmp_path/'audit.db',1000)
    settings=Settings(db)
    settings.set('assets','BTC')
    engine=Engine(db,settings,Market(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    async def go():
        await engine.step(EPOCH+150)
        await engine.step(EPOCH+155)
        assert db.state()['balance']==1000
        assert not db.open_trades()
        assert not db.comparison_rows(EPOCH,EPOCH+400)
        assert 'комиссия' in engine.rt.skip['BTC']
        with sqlite3.connect(db.path) as c:
            assert c.execute('SELECT count(*) FROM timing_entries').fetchone()[0]==0
            assert c.execute('SELECT count(*) FROM market_log').fetchone()[0]>0
    asyncio.run(go())


def test_official_market_tariff_zero_is_distinct_from_unknown():
    assert market_data.market_fee({'feesEnabled':False})==(0.,1.)
    assert market_data.market_fee({'feeSchedule':{'rate':'.05','exponent':1}})==(.05,1.)
    assert market_data.market_fee({'feeSchedule':{'rate':True,'exponent':1}}) is None
    assert market_data.market_fee({}) is None


@pytest.mark.parametrize('path',['foreground','fast-check'])
def test_all_settlement_paths_record_actual_response_receipt(tmp_path,monkeypatch,path):
    now=EPOCH+330
    clock=[now]
    monkeypatch.setattr(time,'time',lambda:clock[0])
    slug=f'btc-updown-5m-{EPOCH}'
    db=DB(tmp_path/'audit.db',1000)
    db.log_market(slug,'BTC',EPOCH+300,15,EPOCH*1000+75000,.5,'{}')
    assert db.open_trade(dict(slug=slug,asset='BTC',side='Up',shares=20,stake=9,entry=.44,fee=.2,opened_ts=EPOCH+75,end_ts=EPOCH+300))
    class Market(FakeMD):
        async def resolve(self,slug):
            clock[0]=now+4.25
            return 'Up'
    settings=Settings(db)
    engine=Engine(db,settings,Market(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    async def go():
        if path=='foreground':
            await engine.settle(now,settings.all())
        else:
            await engine.check_open_trades(now)
    asyncio.run(go())
    with sqlite3.connect(db.path) as c:
        assert c.execute('SELECT known_ts FROM market_log_outcomes').fetchone()[0]==now+5
        assert c.execute('SELECT closed_ts FROM trades').fetchone()[0]==now+4
    assert db.state()['balance']==1011


@pytest.mark.parametrize('mode',['clean','error','cancelled'])
def test_stopped_critical_worker_stops_ui_for_host_restart(mode):
    async def go():
        ui_stopped=asyncio.Event()
        async def ui():
            try:
                await asyncio.Future()
            finally:
                ui_stopped.set()
        async def worker():
            await asyncio.sleep(0)
            if mode=='cancelled':
                raise asyncio.CancelledError()
            if mode=='error':
                raise ValueError('test failure')
        t=asyncio.create_task(worker(),name='test-worker')
        try:
            with pytest.raises(RuntimeError,match='Critical PAPER worker stopped: test-worker'):
                await supervise_critical(ui(),[t])
            assert ui_stopped.is_set()
        finally:
            await asyncio.gather(t,return_exceptions=True)
    asyncio.run(go())


def test_normal_ui_exit_preserves_normal_shutdown():
    async def go():
        async def ui():
            return None
        worker=asyncio.create_task(asyncio.sleep(100))
        try:
            await supervise_critical(ui(),[worker])
            assert not worker.done()
        finally:
            worker.cancel()
            await asyncio.gather(worker,return_exceptions=True)
    asyncio.run(go())


def test_fresh_local_receipt_is_not_proof_of_fresh_exchange_data(monkeypatch):
    from types import SimpleNamespace
    now=EPOCH+100
    monkeypatch.setattr(time,'time',lambda:now)
    monkeypatch.setattr(time,'monotonic',lambda:100.)
    md=object.__new__(market_data.MarketData)
    md._streams={'btc':SimpleNamespace(task=SimpleNamespace(done=lambda:False),
        books={'fresh':{.4:20},'delayed':{.4:20},'missing':{.4:20},'old-local':{.4:20}},
        updated_at={'fresh':99.95,'delayed':99.95,'missing':99.95,'old-local':99.},
        ask_source_ms={'fresh':now*1000-50,'delayed':now*1000-3000,'missing':None,'old-local':now*1000-50})}
    assert md.cached_book_frame('BTC')=={'fresh':(99.95,[(.4,20)])}
    md._streams['btc'].task.done=lambda:True
    assert md.cached_book_frame('BTC')=={}


def test_prospective_main_daily_guard_reserves_open_and_next_stake(tmp_path):
    from app import risk
    from datetime import datetime
    now=EPOCH+200
    db=DB(tmp_path/'risk.db',1000)
    cfg={'max_open_trades':4,'daily_loss_limit_pct':6}
    def enter(slug,stake):
        return db.open_trade(dict(slug=slug,asset='BTC',side='Up',shares=stake*2,stake=stake,
            entry=.5,fee=0.,opened_ts=now-80,end_ts=now-50))
    lost=enter('loss',30)
    db.close_trade(lost,'Down',False,now=now-10)
    opened=enter('open',15)
    assert opened
    assert risk.check(db,cfg,now) is None
    assert risk.check(db,cfg,now,next_stake=15) is None  # exact hard cap
    assert 'с риском ставки' in risk.check(db,cfg,now,next_stake=15.01)
    assert risk.check(db,cfg|{'daily_loss_limit_pct':0},now,next_stake=100) is None
    assert db.state()['balance']==955  # check does not alter portfolio or past rows
