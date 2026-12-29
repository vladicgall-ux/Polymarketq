import html
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from app import adaptive5, chart5, paired_chart5 as pair, reportall
from app.db import DB
from app.execution import fee_per_share


def row(t, asset='BTC', winner='up', known='normal', second=81000,
        price=.42, stale=False, fee=None, future=False):
    start = t*1000
    fee = fee if fee is not None else (.05 if asset=='BTC' else .01, 1)
    def snap(at, ask):
        return json.dumps({'chart5':{'v':1,'state':'normal','prev5':-1,
                                     'last5':-1,'body1':-1},
                           'up_asks':[[ask,80]],'down_asks':[[1.02-ask,80]],
                           'fee_schedule':fee,
                           'book_seen_ms':{s:start+at-(3000 if stale else 0)
                                           for s in ('up','down')}})
    samples = {75000:snap(75000,price),second:snap(second,price)}
    if future:
        samples[87000] = snap(87000,.3)
    return asset,start,samples,winner,t+310 if known=='normal' else known


class PairedChart5Tests(unittest.TestCase):
    def test_exact_timestamp_tie_and_first_eligible(self):
        t=pair.START
        rows=[row(t,'ETH',price=.31),row(t,'BTC')]
        items=pair.decisions(rows,t+400)
        shared=pair.replay(items,t+400)
        self.assertEqual([x[1] for x in shared.trace],['BTC'])
        self.assertEqual(shared.result.skips['предыдущая позиция не рассчитана'],1)
        for asset in ('ETH','BTC'):
            self.assertEqual(pair.replay(items,t+400,(asset,)).trace[0][1],asset)
        # If first decision fails, allow the next eligible asset, without
        # retrying the failed BTC decision at a later price.
        rows=[row(t,'ETH',second=82000),row(t,'BTC',stale=True)]
        self.assertEqual(pair.replay(pair.decisions(rows,t+400),t+400).trace[0][1],'ETH')

    def test_chronological_single_position_waits_official_result(self):
        t=pair.START
        rows=[row(t+600,'BTC'),row(t,'BTC'),row(t+300,'BTC'),
              row(t,'ETH',second=80000,known=t+400)]
        study=pair.replay(pair.decisions(rows,t+1000),t+1000)
        self.assertEqual([(x[1],x[2]) for x in study.trace],
                         [('ETH',t*1000),('BTC',(t+600)*1000)])
        self.assertEqual(len(study.result.closed),2)
        self.assertEqual(study.result.closed[0][0],(t+400)*1000)
        self.assertEqual(study.result.skips['предыдущая позиция не рассчитана'],2)

    def test_no_future_samples_and_no_outcome_leak(self):
        t=pair.START
        correct=row(t,'BTC',winner='up',future=True)
        flipped=row(t,'BTC',winner='down',future=True)
        self.assertEqual(pair.decisions([correct],t+80),[])
        a=pair.replay(pair.decisions([correct],t+82),t+82)
        b=pair.replay(pair.decisions([flipped],t+82),t+82)
        self.assertEqual(a.trace,b.trace)
        self.assertEqual(a.result,b.result)
        self.assertIsNotNone(a.result.opened)
        self.assertEqual(a.result.closed,[])
        self.assertEqual(a.trace[0][0],t*1000+81000)
        self.assertEqual(a.trace[0][-1],9/(.44+fee_per_share(.44,(.05,1))))
        # Future outcome changes P/L only at official recorded receipt time.
        after_win=pair.replay(pair.decisions([correct],t+310),t+310)
        after_loss=pair.replay(pair.decisions([flipped],t+310),t+310)
        self.assertEqual(after_win.trace,after_loss.trace)
        self.assertGreater(after_win.result.closed[0][2],0)
        self.assertEqual(after_loss.result.closed[0][2],-9)

    def test_official_outcome_time_and_missing_fail_closed(self):
        t=pair.START
        for known in (None,t+250,t+1000):
            rows=[row(t,'BTC',known=known),row(t+300,'ETH')]
            val=pair.replay(pair.decisions(rows,t+800),t+800)
            self.assertEqual(len(val.trace),1)
            self.assertEqual(val.result.closed,[])
            self.assertIsNotNone(val.result.opened)

    def test_fee_and_slippage_unchanged_vs_exact_chart5(self):
        t=pair.START
        # Each control uses observed asset-specific schedule, not a guessed rate.
        for asset,rate in [('BTC',.05),('ETH',.01)]:
            rows=[row(t,'BTC') if asset=='BTC' else row(t,'ETH')]
            val=pair.replay(pair.decisions(rows,t+400),t+400,(asset,))
            old=adaptive5.replay(rows,t+400,adaptive=True,dynamic=True,protected=True,
                                 start_at=pair.START,end_at=pair.END,
                                 adaptive_entry=chart5.control,market_asset=asset)
            self.assertEqual(val.result,old)
            self.assertAlmostEqual(val.trace[0][-1],9/(.44+rate*.44*.56))
        # Missing or changed fee snapshot must reject instead of guess.
        invalid=row(t,'ETH',fee=())
        val=pair.replay(pair.decisions([invalid],t+400),t+400)
        self.assertFalse(val.trace)

    def test_stress_same_closed_stakes_outcomes_and_price_rejection(self):
        t=pair.START
        rows=[row(t,'BTC'),row(t+300,'ETH',price=.65)]
        items=pair.decisions(rows,t+700)
        study=pair.replay(items,t+700)
        self.assertEqual(len(study.result.closed),2)
        before=study.trace[:]
        scores=pair.stress_on_closed(study,items,t+700)
        self.assertEqual(study.trace,before)
        two=scores[2]
        self.assertEqual(two.feasible,2)
        self.assertEqual(two.rejected,0)
        self.assertAlmostEqual(two.stake,sum(x[1] for x in study.result.closed))
        self.assertAlmostEqual(two.pnl,sum(x[2] for x in study.result.closed))
        for cents in (6,8):
            value=scores[cents]
            self.assertEqual(value.feasible,1)
            self.assertEqual(value.rejected,1)
            self.assertEqual(value.stake,9)
            cost=.42+cents/100
            self.assertAlmostEqual(value.pnl,9/(cost+fee_per_share(cost,(.05,1)))-9)
        self.assertGreater(scores[6].pnl,scores[8].pnl)
        # Pending baseline outcomes are not used in sensitivity.
        early=pair.decisions(rows,t+100)
        result=pair.replay(early,t+100)
        self.assertTrue(all(x.feasible==x.rejected==0 for x in pair.stress_on_closed(result,early,t+100).values()))

    def test_shared_daily_guard_counts_both_assets(self):
        t=pair.START
        rows=[row(t+i*300,('BTC','ETH')[i%2],winner='down') for i in range(5)]
        val=pair.replay(pair.decisions(rows,t+2000),t+2000)
        self.assertEqual(len(val.result.closed),2)
        self.assertGreaterEqual(val.result.balance,282)
        self.assertEqual(val.result.skips['дневной лимит потери/отдачи пика'],3)
        controls=[pair.replay(pair.decisions(rows,t+2000),t+2000,(asset,)) for asset in pair.ASSETS]
        self.assertEqual(sum(len(s.result.closed) for s in controls),4)

    def test_start_cutoff_missing_coverage_and_reportall_readonly(self):
        t=pair.START
        with tempfile.TemporaryDirectory() as tmp:
            db=DB(Path(tmp)/'journal.db',300)
            db.pause(True)
            rows=[row(t-300),row(t,'ETH'),row(t+300,'BTC'),row(pair.END)]
            for asset,start,samples,winner,known in rows:
                slug=f'{asset.lower()}-updown-5m-{start//1000}'
                for elapsed,payload in samples.items():
                    db.log_market(slug,asset,start//1000+300,elapsed//5000,start+elapsed,.5,payload)
                db.finalize_market_log(slug,start//1000+300,known,winner)
            with sqlite3.connect(db.path) as conn:
                before=list(conn.iterdump())
            self.assertNotIn('BTC + ETH 5m · два контроля',dict(reportall.collect(db.path,t-1))['chart5'])
            out=reportall.collect(db.path,t+700)
            section=dict(out)['chart5']
            self.assertEqual(len(out),12)
            self.assertIn('BTC + ETH 5m · два контроля',section)
            self.assertIn('наблюдалось BTC/ETH 1/1',section)
            self.assertIn('BTC только: 1/1 побед',section)
            self.assertIn('ETH только: 1/1 побед',section)
            self.assertIn('BTC+ETH общий: 2/2 побед',section)
            messages=reportall.messages(out,t+700)
            self.assertTrue(any('BTC + ETH 5m · два контроля' in html.unescape(m) for m in messages))
            self.assertTrue(all(len(m.encode('utf-16-le'))//2<4096 for m in messages))
            self.assertIn('Реальных ордеров нет.',html.unescape(messages[0]))
            with sqlite3.connect(db.path) as conn:
                self.assertEqual(list(conn.iterdump()),before)
            self.assertEqual(db.state()['balance'],300)
            self.assertTrue(db.state()['paused'])
            self.assertFalse(db.open_trades())
        self.assertEqual(pair.decisions([row(t-300),row(pair.END)],pair.END+400),[])


    def test_actual_bridge_reportall_after_new_start(self):
        import asyncio
        import importlib.util
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        if importlib.util.find_spec('aiogram') is None:
            self.skipTest('aiogram not installed')
        from app import config
        from app.bot import TelegramUI
        from app.runtime import Runtime
        from app.settings import Settings
        with tempfile.TemporaryDirectory() as tmp:
            db=DB(Path(tmp)/'journal.db',300)
            db.pause(True)
            before=db.state()
            async def go():
                ui=TelegramUI(db,Settings(db),Runtime())
                msg=SimpleNamespace(message_id=55,answer=AsyncMock())
                try:
                    await ui.report_all(msg,bridge=True)
                    calls=msg.answer.await_args_list
                    self.assertTrue(any('BTC + ETH 5m · два контроля' in html.unescape(c.args[0]) for c in calls))
                    for c in calls:
                        self.assertIn('/reportall',c.args[0])
                        self.assertEqual(c.kwargs['reply_parameters'].message_id,55)
                    self.assertFalse(ui._reportall_busy)
                    self.assertEqual(db.state(),before)
                    self.assertFalse(db.open_trades())
                finally:
                    await ui.bot.session.close()
            with patch.object(config,'TOKEN','123456:test-only'), patch('time.time',lambda:pair.START+700):
                asyncio.run(go())


if __name__=='__main__':
    unittest.main()


def test_engine_captures_paired_features_after_previous_trials_end(tmp_path, monkeypatch):
    import asyncio
    from app import bid_quality5, btc_fresh_reversal5, eth_chart_relax5
    from app.engine import Engine
    from app.feeds import PriceFeed
    from app.runtime import Runtime
    from app.settings import Settings
    from app.strategy import AdaptiveStrategy
    from test_adaptive5 import bars
    from test_engine import FakeMD, Notes

    start=max(chart5.END,bid_quality5.END,btc_fresh_reversal5.END,eth_chart_relax5.END)+300
    assert pair.START<=start<pair.END
    assert pair.enrolled(start,'BTC') and pair.enrolled(start,'ETH')
    assert not pair.enrolled(start,'DOGE') and not pair.enrolled(pair.END,'BTC')
    db=DB(tmp_path/'pair_capture.db',300)
    db.pause(True)
    settings=Settings(db)
    settings.set('assets','BTC,ETH')
    class Market(FakeMD):
        async def event(self,slug):
            info=await super().event(slug)
            asset=slug.split('-')[0]
            return dict(info,resolution_source=f'https://data.chain.link/streams/{asset}-usd-twap-60s-streams',fee_schedule=(.05 if asset=='btc' else .01,1))
        def book_seen_ms(self,token):
            import time
            return int(time.time()*1000)
    feed=PriceFeed(None,ttl=50)
    for asset in pair.ASSETS:
        feed._cache[asset]=(start+75,bars(start),True)
    engine=Engine(db,settings,Market(),feed,AdaptiveStrategy(),Notes(),Runtime())
    async def go():
        for sec in (76,82):
            monkeypatch.setattr('time.time',lambda:start+sec)
            await engine.step(start+sec)
    asyncio.run(go())
    with sqlite3.connect(db.path) as conn:
        samples=list(conn.execute('SELECT asset,snapshot FROM market_log WHERE bucket=15 ORDER BY asset'))
    assert [a for a,_ in samples]==['BTC','ETH']
    assert all(json.loads(value)['chart5']['v']==chart5.VERSION for _,value in samples)
    assert db.state()['balance']==300 and not db.open_trades()


def test_stress_paired_repricing_cannot_improve_roi_by_excluding_losses():
    t=pair.START
    rows=[row(t,'BTC',winner='up'),row(t+300,'ETH',price=.65,winner='down')]
    items=pair.decisions(rows,t+700)
    study=pair.replay(items,t+700)
    scores=pair.stress_on_closed(study,items,t+700)
    assert len(study.result.closed)==2
    assert scores[2].matched_baseline_pnl == scores[2].pnl
    for c in (6,8):
        x=scores[c]
        assert x.feasible==1 and x.rejected_losses==1 and x.rejected_wins==0
        assert x.matched_baseline_pnl == study.result.closed[0][2]
        assert x.pnl < x.matched_baseline_pnl
    assert 'исключены 0 побед и 1 убытков' in scores[8].matched_line(8)
