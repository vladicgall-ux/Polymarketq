"""Offline paired replay through Engine.run -> SQLite PAPER entry, no network."""
import asyncio
import statistics
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from app import config, engine as module
from app.db import DB
from app.engine import Engine
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy

EPOCH=1800000000

class Market:
    def fast_path_ready(self, asset): return True
    async def event(self,slug):
        return {'slug':slug,'tokens':['U','D'],'outcomes':['Up','Down'], 'closed':False,
                'tradable':True,'fee_schedule':(.05,1),'url':'https://example.invalid/'+slug}
    async def book_asks(self,token): return [(.60,1000)] if token=='U' else [(.42,1000)]

class Spot:
    price=100.4
    def fast_path_ready(self, asset, now): return True
    async def klines(self,asset):
        kl=[{'t':t,'o':100.,'c':100.+(.01 if i%2 else -.01)} for i,t in enumerate(range(EPOCH-3540,EPOCH+61,60))]
        kl[-1]['c']=self.price
        return kl

async def replay(enabled, delay):
    start=time.monotonic()
    wall=lambda: EPOCH+75+(time.monotonic()-start)
    old_time=module.time
    module.time=SimpleNamespace(time=wall,monotonic=time.monotonic,strftime=time.strftime,gmtime=time.gmtime)
    config.PAPER_FAST_ENTRY_CADENCE=enabled
    with tempfile.TemporaryDirectory() as tmp:
        db=DB(Path(tmp)/'paper.db',300); cfg=Settings(db); cfg.set('assets','BTC')
        spot=Spot(); market=Market(); eng=Engine(db,cfg,market,spot,AdaptiveStrategy(),None,Runtime())
        eng.latency.capture=lambda *args:None
        done=asyncio.Event(); first=asyncio.Event(); actual=[]; event_at=None
        open_trade=db.open_trade
        def record(trade, **kwargs):
            tid=open_trade(trade,**kwargs)
            if tid:
                actual.append((1000*(time.monotonic()-event_at), trade['side'],trade['entry'],trade['stake']))
                done.set()
            return tid
        db.open_trade=record
        step=eng.step
        async def run_step(*args,**kwargs):
            await step(*args,**kwargs)
            first.set()
        eng.step=run_step
        task=asyncio.create_task(eng.run())
        try:
            await asyncio.wait_for(first.wait(),2)
            assert eng._entry_candidates.get('BTC') and not db.open_trades()
            await asyncio.sleep(delay)
            event_at=time.monotonic(); spot.price=100.41; eng.market_updated('BTC','agg')
            await asyncio.wait_for(done.wait(),2)
            assert len(db.open_trades())==1
            return actual[0]
        finally:
            task.cancel(); await asyncio.gather(task,return_exceptions=True)
            module.time=old_time

def p95(a): return sorted(a)[(95*len(a)+99)//100-1]

async def main():
    a,b=[],[]
    for i,delay in enumerate([.010,.020,.030,.040]*4):
        # Alternate order to resist runtime warming drift.
        for fast in ((False,True) if i%2==0 else (True,False)):
            (b if fast else a).append(await replay(fast,delay))
    assert [r[1:] for r in a]==[r[1:] for r in b]
    for label,rows in [('100ms',a),('50ms',b)]:
        values=[r[0] for r in rows]
        print(label,'n',len(rows),'median',round(statistics.median(values),2),'p95',round(p95(values),2),'fills',set(r[1:] for r in rows))

if __name__=='__main__': asyncio.run(main())
