"""Prospective five-loss stop: real closed PAPER results only, no historical rewrite."""
from datetime import datetime, timedelta
import asyncio
import sqlite3

from app import adaptive5, chart5, loss_guard5 as lg, paired_chart5 as pair, reportall, risk
from app.db import DB
from app.engine import Engine
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy
from test_adaptive5 import row
from test_engine import FakeMD, FakeFeed, Notes
from test_paired_chart5 import row as pair_row


def next_day(t):
    return int((datetime.fromtimestamp(t,lg.LOCAL).replace(hour=0,minute=0,second=0,microsecond=0)+timedelta(days=1)).timestamp())


def test_guard_cutover_zero_win_pending_and_midnight():
    t=lg.START*1000
    g=lg.LossGuard()
    for i in range(9):g.settle(t-1000,-1)
    assert g.losses==0 and g.permits(t)
    for i in range(4):g.settle(t+i*1000,-1)
    assert g.losses==4 and g.permits(t+4000)
    g.settle(t+4000,0)
    assert g.losses==0
    for i in range(4):g.settle(t+5000+i*1000,-1)
    midnight=next_day(lg.START)*1000
    assert g.permits(midnight) and g.losses==4
    g.settle(midnight,-1)
    assert g.losses==5 and not g.permits(midnight+1000)
    # Late settlements from already-open positions do not lift today's stop.
    g.settle(midnight+2000,1)
    assert g.losses==0 and not g.permits(midnight+3000)
    assert g.permits(midnight+86400000) and g.losses==0
    assert lg.from_closed([(t,-1),(t+1,None),(t+2,-1),(t+10000,-1)],t+2).losses==2


def test_adaptive_replay_preserves_past_and_blocks_only_after_fifth_known_loss():
    t=lg.START
    past=[row(t-2400+i*300,'down') for i in range(6)]
    new=[row(t+i*300,'down') for i in range(7)]
    kwargs=dict(adaptive=True,dynamic=True,start_at=t-3000,end_at=t+86400*3,collect_events=True)
    before=adaptive5.replay(past,t-1,**kwargs)
    assert len(before.closed)==6
    after=adaptive5.replay(past+new,t+3000,**kwargs)
    assert after.closed[:6]==before.closed
    assert len(after.closed)==11
    assert after.skips[lg.REASON]==2
    assert after.prospective_loss_streak.losses==5
    tomorrow=next_day(t)
    restarted=adaptive5.replay(past+new+[row(tomorrow,'up')],tomorrow+400,**kwargs)
    assert len(restarted.closed)==12
    assert restarted.prospective_loss_streak.losses==0
    # Original 6% cap is still independent (two losses then daily stop).
    safe=adaptive5.replay(new,t+3000,**kwargs,protected=True)
    assert len(safe.closed)==2 and safe.skips['дневной лимит потери/отдачи пика']==5


def test_legacy_five_loss_test_not_reset_or_rewritten_at_new_cutoff():
    t=lg.START
    rows=[row(t-2400+i*300,'down') for i in range(6)]+[row(t,'down')]
    result=adaptive5.replay(rows,t+400,adaptive=True,dynamic=True,loss_streak=True,start_at=t-3000,end_at=t+1000)
    assert len(result.closed)==5 and result.skips[lg.REASON]==2
    assert result.loss_streak.losses==5


def test_shared_pair_counts_cross_asset_streak_but_controls_independent():
    t=lg.START
    tomorrow=next_day(t)
    day3=tomorrow+86400
    rows=[]
    for day in (t,tomorrow,day3):
        rows += [pair_row(day,'BTC',winner='down'),pair_row(day+300,'ETH',winner='down')]
    items=pair.decisions(rows,day3+700)
    combined=pair.replay(items,day3+700)
    assert len(combined.result.closed)==5 and combined.result.skips[lg.REASON]==1
    assert combined.result.prospective_loss_streak.losses==5
    for asset in pair.ASSETS:
        control=pair.replay(items,day3+700,(asset,))
        assert len(control.result.closed)==3
        assert control.result.prospective_loss_streak.losses==3
        assert control.result.skips[lg.REASON]==0
    nxt=day3+86400
    val=pair.replay(pair.decisions(rows+[pair_row(nxt,'ETH',winner='up')],nxt+400),nxt+400)
    assert len(val.result.closed)==6 and val.result.prospective_loss_streak.losses==0


def test_main_guard_durable_after_restart_protects_only_next_entries_and_resets(tmp_path):
    t=lg.START
    db=DB(tmp_path/'main.db',1000)
    def enter(i,stamp):
        return db.open_trade(dict(slug=f'z{i}',asset='BTC',side='Up',shares=2,stake=1,entry=.5,fee=0.,opened_ts=stamp-300,end_ts=stamp-1))
    for i in range(6):
        stamp=t-10+i
        assert db.close_trade(enter(i,stamp),'Down',False,stamp)
    for i in range(6,11):
        stamp=t+1+i
        assert db.close_trade(enter(i,stamp),'Down',False,stamp)
    void=enter(99,t+20);db.void_trade(void,t+20)
    assert enter(100,t+21)
    cfg={'max_open_trades':4,'daily_loss_limit_pct':99}
    db2=DB(db.path,1000)
    g=risk.main_loss_guard(db2,t+22)
    assert g.losses==5 and not g.permits((t+23)*1000)
    assert risk.check(db2,cfg,t+23,next_stake=1)==lg.REASON
    assert risk.check(db2,cfg,next_day(t),next_stake=1) is None
    db2.pause(True)
    assert risk.main_loss_guard(db2,next_day(t)).permits(next_day(t)*1000)
    assert db2.state()['paused']  # local-day reset cannot clear manual pause


def test_main_engine_uses_daily_not_indefinite_default_autopause(tmp_path):
    t=lg.START
    db=DB(tmp_path/'main.db',1000)
    settings=Settings(db)
    settings.set('max_loss_streak',5)
    settings.set('daily_loss_limit_pct',99)
    notes=Notes()
    eng=Engine(db,settings,FakeMD(),FakeFeed(),AdaptiveStrategy(),notes,Runtime())
    async def close():
        for i in range(5):
            stamp=t+300+i*300
            tid=db.open_trade(dict(slug=f'z{i}',asset='BTC',side='Up',shares=2,stake=1,entry=.5,fee=0.,opened_ts=stamp-290,end_ts=stamp-1))
            trade=db.open_trades()[0]
            assert trade['id']==tid
            await eng._close(trade,'Down',stamp,settings.all())
    asyncio.run(close())
    assert not db.state()['paused']
    assert risk.check(db,settings.all(),t+1700,next_stake=1)==lg.REASON
    assert any('Дневная защитная пауза' in msg for msg in notes.msgs)
    assert risk.check(db,settings.all(),next_day(t),next_stake=1) is None


def test_reportall_cutover_text_only_future_and_preserves_journal(tmp_path):
    db=DB(tmp_path/'paper.db',300)
    with sqlite3.connect(db.path) as c: before=list(c.iterdump())
    assert lg.STAMP not in dict(reportall.collect(db.path,lg.START-1))['chart5']
    text=dict(reportall.collect(db.path,lg.START))['chart5']
    assert lg.STAMP in text and 'архивы сохранены' in text
    with sqlite3.connect(db.path) as c:assert list(c.iterdump())==before


def test_legacy_eth_wallets_gate_only_individually_active_ledgers(tmp_path):
    from app.eth_wallet import EthWallet
    t=lg.START
    db=DB(tmp_path/'legacy.db',300)
    all_wallets=[EthWallet(db),EthWallet(db,parallel=True),EthWallet(db,band=True)]
    for w in all_wallets:
        with db._tx() as c:
            c.execute(f"INSERT INTO {w._wallet} VALUES(1,?,1,'[]',255)",(t-3600,))
            for i in range(5):
                c.execute(f"INSERT INTO {w._windows}(window_end,slug,status,side,stake,shares,pnl,release_ms) VALUES(?,?,'CLOSED','up',9,20,-9,?)",(t-3000+i*300,f'z{i}',(t+i*300+10)*1000))
        w.tick(t+1900)
        with db._ro() as c:
            assert c.execute(f"SELECT status,reason FROM {w._windows} WHERE window_end=?",(t+2100,)).fetchone()['reason']==lg.REASON
            assert c.execute(f"SELECT cash FROM {w._wallet}").fetchone()[0]==255
            assert c.execute(f"SELECT COUNT(*) FROM {w._windows} WHERE status='OPEN'").fetchone()[0]==0
    # Main balance remains independent, even when three legacy wallets are enabled.
    assert db.state()['balance']==300


def test_legacy_lag15_shared_guard_blocks_new_confirmed_signal(tmp_path):
    from app import lag15, research15
    from test_lag15 import sequence, meta
    from contextlib import closing
    t=lg.START
    research=research15.Research15(tmp_path/'main.db')
    research.setup()
    w=lag15.Lag15Wallet(research)
    w.toggle(True,t-100)
    with closing(w.connect()) as c,c:
        for i in range(5):
            c.execute("INSERT INTO fills(asset,start,stamp,side,stake,qty,winner,pnl,known) VALUES(?,?,?,?,?,?,?,?,?)",('BTC',t-7200+i*900,(t-6500+i*900)*1000,'up',9,20,'down',-9,t+i+1))
    start=t+900
    w.observe('ETH',start,meta(),*sequence(start))
    with closing(w.connect()) as c:
        assert c.execute('SELECT reason FROM observations WHERE start=?',(start,)).fetchone()==(lg.REASON,)
        assert c.execute('SELECT COUNT(*) FROM fills').fetchone()==(5,)
        assert c.execute('SELECT cash FROM state').fetchone()==(300.,)


def test_eth15_new_settlements_persist_confirmed_receipt_and_block(tmp_path):
    from app import research15
    from app.eth15_wallet import Eth15Wallet
    from test_eth15_wallet import frame
    from contextlib import closing
    t=lg.START
    research=research15.Research15(tmp_path/'main.db')
    research.setup()
    w=Eth15Wallet(research)
    w.toggle(True,t-7200)
    with closing(w.connect()) as c,c,closing(research.connect()) as src,src:
        # One pre-cutover known closure is preserved but never seeded into new guard.
        for i in range(6):
            start=t-7200+i*900
            known=t-1 if i==0 else t+i
            c.execute("INSERT INTO decisions(start,stamp,reason,side,stake,qty) VALUES(?,?, 'test','up',9,20)",(start,(start+300)*1000))
            src.execute("INSERT INTO markets(asset,start,source,winner,known_ts,retry_at) VALUES('ETH',?,'test','down',?,?)",(start,known,known))
    w.settle()
    start=t+900
    plan=w.prepare('ETH',start,frame(start+300),[.01,1])
    assert plan and plan.reason==lg.REASON
    with closing(w.connect()) as c:
        assert c.execute('SELECT COUNT(*) FROM guard5_closures').fetchone()==(5,)
        assert c.execute('SELECT COUNT(*) FROM decisions WHERE winner IS NOT NULL').fetchone()==(6,)
        assert c.execute('SELECT COUNT(*) FROM decisions WHERE winner IS NULL AND side IS NOT NULL').fetchone()==(0,)


def test_legacy_late15_and_book_model_guard_independent_no_debit(tmp_path,monkeypatch):
    from app import late15,book15
    from contextlib import closing
    from test_late15 import setup,sample,frame
    from types import SimpleNamespace
    t=lg.START
    main,research=setup(tmp_path,active=False)
    monkeypatch.setattr(late15.time,'time_ns',lambda:(t-60)*10**9)
    research.late.toggle(True)
    with closing(research.connect()) as c,c:
        for model in (0,5):
            for i in range(5):
                c.execute("INSERT INTO late15(model,asset,start,side,qty,status,won,known,watch) VALUES(?,'BTC',?,'up',20,'paper',0,?,0)",(model,t-7200+i*900,t+i+1))
        c.execute("INSERT OR IGNORE INTO late15_cash VALUES(5,300)")
    start=t+900
    sample(research,monkeypatch,start=start)
    with closing(research.connect()) as c,c:
        assert c.execute('SELECT status FROM late15 WHERE model=0 AND start=?',(start,)).fetchone()==('guard5',)
        assert c.execute('SELECT status FROM late15 WHERE model=1 AND start=?',(start,)).fetchone()==('paper',)
        before=c.execute('SELECT cash FROM late15_cash WHERE model=5').fetchone()
        first,after=frame(start+300,.56),frame(start+306,.56)
        signal=SimpleNamespace(side='up',quote=.58,raw=.97)
        second=SimpleNamespace(quote=.58,qty=20)
        book15.record(c,'ETH',start,first,after,signal,second,.97,9,300,.55,.06)
        assert c.execute('SELECT reason FROM late15_book WHERE asset=? AND start=?',('ETH',start)).fetchone()==(lg.REASON,)
        assert c.execute('SELECT cash FROM late15_cash WHERE model=5').fetchone()==before
    assert main.state()['balance']==300
