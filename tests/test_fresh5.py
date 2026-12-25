import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from app import adaptive5, combined5, fresh5, vol5, config
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from app.research import TimingExperiment
from test_adaptive5 import feature
from test_combined5 import consistent_row as row

def test_forward_entry_price_growth_and_first_frame_reference():
    for kwargs in (dict(shift=.01),dict(price=.24,shift=.01)):
        _,s,samples,*_=row(fresh5.START,**kwargs)
        assert fresh5.entry(s,samples,9)[0] is None
        result,reason=fresh5.entry(s,samples,9,execution=True)
        assert result and reason is None and .27<=9/result[1]<=.70
    _,s,samples,*_=row(fresh5.START)
    first=json.loads(samples[75000]);first['up_asks']=[[.42,5]]
    samples[75000]=json.dumps(first)
    assert fresh5.entry(s,samples,9)[0] is None
    assert fresh5.entry(s,samples,9,execution=True)[0] is not None
    for kw in (dict(shift=.03),dict(price=.69),dict(stale=True),dict(feat=feature(state='high'))):
        _,s,samples,*_=row(fresh5.START,**kw)
        assert fresh5.entry(s,samples,9,execution=True)[0] is None

def test_first_fresh_reference_and_no_cherry_pick():
    _,s,samples,*_=row(fresh5.START)
    first=json.loads(samples[75000]);first['book_seen_ms']={x:s+72000 for x in vol5.SIDES}
    samples[75000]=json.dumps(first)
    first['book_seen_ms']={x:s+77000 for x in vol5.SIDES};samples[77000]=json.dumps(first)
    first['book_seen_ms']={x:s+83000 for x in vol5.SIDES};samples[83000]=json.dumps(first)
    assert fresh5.pair(s,samples)==(77000,83000)

def test_wait_for_actual_prior_result_only():
    start=fresh5.START
    first=row(start,known=start+383)
    a,t,samples,w,k=row(start+300)
    extra=json.loads(samples[75000]);extra['book_seen_ms']={x:t+86000 for x in vol5.SIDES};samples[86000]=json.dumps(extra)
    data=[first,(a,t,samples,w,k)]
    assert len(fresh5.replay(data,start+700,'BTC',execution=True).closed)==1
    r=fresh5.replay(data,start+700,'BTC',execution=True,wait=True)
    assert len(r.closed)==2 and r.events[2].entered==t+86000
    assert not fresh5.replay(data,start+382,'BTC',execution=True,wait=True).closed
    # If the first valid price is rejected, a later cheaper quote isn't chosen.
    bad=json.loads(samples[81000]);bad['up_asks'][0][0]=.49;bad['down_asks'][0][0]=.53
    samples[81000]=json.dumps(bad)
    r=fresh5.replay([data[1]],start+700,'BTC',execution=True,wait=True)
    assert not r.closed

def test_new_journal_keeps_old_samples_and_reads_official_outcome(tmp_path):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    _,base,samples,winner,known=row(fresh5.START)
    slug=f'btc-updown-5m-{fresh5.START}'
    for elapsed,p in samples.items():
        db.log_market(slug,'BTC',fresh5.START+300,elapsed//5000,base+elapsed,.5,p)
        db.log_fresh5(slug,'BTC',fresh5.START+300,elapsed//1000,base+elapsed,p)
    db.finalize_market_log(slug,fresh5.START+300,known,winner)
    state=db.state()
    assert fresh5.rows(db.path,fresh5.START+200)[0][3] is None
    assert 'Исполнение + расчёт: 1/1 побед' in fresh5.report(db.path,fresh5.START+320)
    assert db.state()==state and not db.open_trades()

def test_quality_report_telegram_journal_readonly(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:fresh5.START+620)
    async def simulate():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='quality5_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return [x.args[0] for x in msg.answer.await_args_list]
        finally:
            await ui.bot.session.close()
    assert 'новый журнал' in asyncio.run(simulate())[0]
    assert db.state()['paused']

def test_fresh_sampler_does_not_replace_old_bucket(tmp_path):
    db=DB(tmp_path/'journal.db',300)
    class NoTrade:
        def evaluate(self,*a,**kw): return SimpleNamespace(action='PASS')
    obs=TimingExperiment(db,NoTrade(),lambda *a,**kw:False)
    epoch=fresh5.START
    slug=f'btc-updown-5m-{epoch}'
    for elapsed,stale in [(75,True),(77,False),(83,False)]:
        snap=SimpleNamespace(slug=slug,asset='BTC',elapsed=elapsed,p_up=.5,regime='normal')
        details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[[.42,100]],down_asks=[[.6,100]],
            acquisition_ms=2,event_ms=None,vol5_signal=['normal','down'],adaptive5_signal=feature(),
            book_seen_ms={k:(epoch+elapsed)*1000-(3000 if stale else 0) for k in vol5.SIDES})
        cfg=dict(fee_pct=1,slippage=.02,fee_schedule=[.05,1],early_entry_seconds=60,min_elapsed=75)
        obs.observe(snap,cfg,{},epoch,epoch+elapsed,None,True,details)
    r=fresh5.rows(db.path,epoch+84)[0]
    assert set(r[2])=={77000,83000}
    assert fresh5.pair(r[1],r[2])==(77000,83000)
    import sqlite3
    with sqlite3.connect(db.path) as conn:
        old=conn.execute('select observed_ms from market_log where bucket=15').fetchone()[0]
    assert old==(epoch+75)*1000

def test_final_average_not_best_level_lower_bound():
    _,s,samples,*_=row(fresh5.START,price=.24)
    for t,raw in list(samples.items()):
        f=json.loads(raw);f['up_asks']=[[.24,5],[.27,100]]
        samples[t]=json.dumps(f)
    assert fresh5.entry(s,samples,9)[0] is None
    trade,_=fresh5.entry(s,samples,9,execution=True)
    assert trade and .27<=9/trade[1]<=.70

def test_wait_does_not_skip_rejected_first_postsettlement_quote():
    s=fresh5.START
    first=row(s,known=s+383)
    a,t,samples,w,k=row(s+300)
    bad=json.loads(samples[75000]);bad['book_seen_ms']={x:t+84000 for x in vol5.SIDES}
    bad['up_asks']=[[.66,100]];bad['down_asks']=[[.36,100]]
    samples[84000]=json.dumps(bad)
    good=json.loads(samples[75000]);good['book_seen_ms']={x:t+86000 for x in vol5.SIDES}
    samples[86000]=json.dumps(good)
    r=fresh5.replay([first,(a,t,samples,w,k)],s+700,'BTC',execution=True,wait=True)
    assert len(r.closed)==1 and r.skips['рост ask больше 2¢']==1

def test_schema_upgrade_preserves_existing_state_and_journal(tmp_path):
    import sqlite3
    path=tmp_path/'existing.db'
    old=DB(path,300);old.pause(True)
    old.put_setting('stake_percent','3')
    _,base,samples,winner,known=row(fresh5.START-300)
    slug=f'btc-updown-5m-{fresh5.START-300}'
    for elapsed,p in samples.items():
        old.log_market(slug,'BTC',fresh5.START,elapsed//5000,base+elapsed,.5,p)
    old.finalize_market_log(slug,fresh5.START,known,winner)
    with sqlite3.connect(path) as c:
        c.execute('DROP TABLE market_log_fresh5')
        baseline=c.execute('SELECT * FROM market_log ORDER BY slug,bucket').fetchall()
        before_outcomes=c.execute('SELECT * FROM market_log_outcomes').fetchall()
        state=c.execute('SELECT * FROM state').fetchall()
    migrated=DB(path,300)
    with sqlite3.connect(path) as c:
        assert c.execute('SELECT * FROM market_log ORDER BY slug,bucket').fetchall()==baseline
        assert c.execute('SELECT * FROM market_log_outcomes').fetchall()==before_outcomes
        assert c.execute('SELECT * FROM state').fetchall()==state
        assert c.execute('SELECT count(*) FROM market_log_fresh5').fetchone()==(0,)
    assert migrated.state()['paused'] and migrated.get_setting('stake_percent')=='3'


def test_sparse_journal_bucket_uses_observed_clock_not_earlier_model_elapsed(tmp_path):
    import sqlite3
    db=DB(tmp_path/'clock-journal.db',300)
    class NoTrade:
        def evaluate(self,*a,**kw): return SimpleNamespace(action='PASS')
    obs=TimingExperiment(db,NoTrade(),lambda *a,**kw:False)
    epoch=fresh5.START;slug=f'btc-updown-5m-{epoch}'
    snap=SimpleNamespace(slug=slug,asset='BTC',elapsed=74.9,p_up=.5,regime='normal')
    details=dict(open_price=100,spot=101,sigma=.01,source='Binance',up_asks=[[.42,100]],down_asks=[[.6,100]],
        acquisition_ms=2,event_ms=None,vol5_signal=['normal','down'],adaptive5_signal=feature(),
        book_seen_ms={k:(epoch+75.2)*1000 for k in vol5.SIDES})
    cfg=dict(fee_pct=1,slippage=.02,fee_schedule=[.05,1],early_entry_seconds=60,min_elapsed=75)
    obs.observe(snap,cfg,{},epoch,epoch+75.2,None,True,details)
    obs.observe(snap,cfg,{},epoch,epoch+300.01,None,True,details)
    with sqlite3.connect(db.path) as conn:
        rows=conn.execute('SELECT bucket,observed_ms,snapshot FROM market_log').fetchall()
    assert len(rows)==1 and rows[0][0]==15
    assert abs(json.loads(rows[0][2])['elapsed']-75.2)<1e-5
