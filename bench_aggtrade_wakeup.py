"""Offline harness; real Engine run loop / Binance ingestion; no networking or trade actions."""
import asyncio
import statistics
import time
from types import SimpleNamespace
from app import config
from app.engine import Engine
from app.feeds import BinanceCandles
from app.market_data import MarketData, slug_for, window_epoch

config.POLL_SECONDS=2

async def run():
    # The engine's real scheduling loop, with an inert fake step that records
    # dispatch. No DB, API, signals or PAPER trades in the benchmark itself.
    engine=Engine.__new__(Engine)
    engine._updates=asyncio.Event()
    engine._pending_updates={}
    engine._active_assets={"BTC"}
    engine._last_market_event={}
    engine._fast_mode=False
    engine.rt=SimpleNamespace()
    engine.md=MarketData.__new__(MarketData)
    engine.md._cache={}
    engine.md._streams={}
    engine.md._rest_books={}
    initialized=asyncio.Event()
    done=asyncio.Event()
    result=[]
    event_at=None
    async def record(now, *, updates, full_cycle, cycle_started=None):
        if event_at is None:
            initialized.set()
        else:
            result.append(((time.monotonic()-event_at)*1000, full_cycle))
            done.set()
    engine.step=record
    stream=BinanceCandles()
    task=asyncio.create_task(engine.run())
    try:
        await initialized.wait()
        await asyncio.sleep(.15)
        now=time.time()
        minute=int(now)//60*60
        stamp=int(now*1000)
        stream.ingest({"data":{"s":"BTCUSDT","E":stamp,"k":{
            "i":"1m","t":minute*1000,"o":"100","c":"100","x":False}}})
        history=[{"t":t,"o":100,"c":100} for t in range(minute-660,minute,60)]
        assert len(stream.merge("BTC",history,now))>=12
        # On legacy code there is no dedicated trade callback and ingest does
        # not invoke on_update; feature detection keeps this harness comparable.
        if hasattr(engine,"fast_spot_updated"):
            engine.md._cache[slug_for("BTC",window_epoch(now))] = (
                now, {"closed":False,"tradable":True,"tokens":["A","B"]})
            mono=time.monotonic()
            engine.md._streams["btc"]=SimpleNamespace(tokens=("A","B"),
                task=SimpleNamespace(done=lambda:False),books={"A":{},"B":{}},
                updated_at={"A":mono,"B":mono},ask_source_ms={"A":stamp,"B":stamp})
            stream.on_trade_update=engine.fast_spot_updated
        else:
            stream.on_update=engine.market_updated
        event_at=time.monotonic()
        stream.ingest_trade({"data":{"e":"aggTrade","s":"BTCUSDT","T":stamp,"p":"123.45","a":1,"q":"1","m":False}})
        await asyncio.wait_for(done.wait(),3)
        return result[0]
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

async def main():
    samples=[await run() for _ in range(5)]
    print("dispatch ms, full-poll?",samples)
    print("median ms",statistics.median(s[0] for s in samples))
    print("p95 ms (nearest rank, n=5)",max(s[0] for s in samples))

asyncio.run(main())
