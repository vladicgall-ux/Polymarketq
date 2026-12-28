"""Offline scheduler-only comparison under an intentionally stalled ETH source."""
import asyncio
import statistics
import tempfile
import time
from pathlib import Path
from app import config
from app.db import DB
from app.engine import Engine
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy

class Stub:
    def fast_path_ready(self, *args): return True

async def trial(isolated, delay):
    with tempfile.TemporaryDirectory() as d:
        db=DB(Path(d)/"bench.db",300)
        settings=Settings(db)
        settings.set("assets","BTC,ETH")
        e=Engine(db,settings,Stub(),Stub(),AdaptiveStrategy(),None,Runtime())
        config.PAPER_FAST_ENTRY_CADENCE=True
        # Both sources ready, same 50ms cadence, except ETH's I/O stalls.
        cadence=e.event_interval
        phase=(int(time.time())//300)*300+75
        e.event_interval=lambda now,a=None: cadence(phase,a)
        visits=[]
        async def sample(asset,*args):
            if asset=="ETH": await asyncio.sleep(delay)
            else: visits.append(time.monotonic())
        e.process_asset=sample
        worker=asyncio.create_task(e.run_isolated() if isolated else e.run())
        start=time.monotonic()
        try:
            while time.monotonic()-start<1.6:
                e.market_updated("BTC","book")
                e.market_updated("ETH","book")
                await asyncio.sleep(.01)
        finally:
            worker.cancel()
            await asyncio.gather(worker,return_exceptions=True)
        values=e.latency.metrics_snapshot().get("BTC",{}).get("queue_first",())
        return len(visits),round(statistics.median(values),2),round(sorted(values)[max(0,(len(values)*95+99)//100-1)],2)

async def main():
    for delay in (.003,.4):
        for isolated in (False,True):
            results=[await trial(isolated,delay) for _ in range(3)]
            print(delay,"isolated" if isolated else "shared",results)
if __name__=="__main__":asyncio.run(main())
