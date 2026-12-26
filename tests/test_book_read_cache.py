import asyncio
import time

from app.order_book_stream import OrderBookStream

def snapshot(token, seq, asks, bids, stamp):
    return {"event_type":"book","asset_id":token,"epoch":"e","seq":seq,"timestamp":stamp,
            "asks":[{"price":str(p),"size":str(q)} for p,q in asks],
            "bids":[{"price":str(p),"size":str(q)} for p,q in bids]}

def change(token, seq, side, p, q, stamp):
    return {"event_type":"price_change","timestamp":stamp,"price_changes":[
        {"asset_id":token,"epoch":"e","seq":seq,"side":side,"price":str(p),"size":str(q)}]}

def test_cache_exact_order_and_isolated_copy(monkeypatch):
    async def idle(self):
        await asyncio.sleep(1000)
    monkeypatch.setattr(OrderBookStream,'run',idle)
    async def check():
        b=OrderBookStream(["A"])
        try:
            t=int(time.time()*1000)
            b.apply(snapshot("A",1,[(.45,8),(.42,20),(1.,9)],[(.40,6),(.39,8)],t))
            assert b.asks("A")==[(.42,20),(.45,8)]
            assert b.top_asks("A",1)==[(.42,20)]
            assert b.top_bids("A")==[(.40,6),(.39,8)]
            first=b._ask_order["A"]
            b.asks("A").clear()
            b.top_bids("A").clear()
            assert b.asks("A")==[(.42,20),(.45,8)] and b.top_bids("A")==[(.40,6),(.39,8)]
            b.apply(change("A",2,"SELL",.42,20,t+1))
            assert b.asks("A")==[(.42,20),(.45,8)] and b._ask_order["A"] is first
            assert b.ask_source_ms["A"]==t+1
            b.apply(change("A",3,"SELL",.42,0,t+2))
            assert b.asks("A")==[(.45,8)] and b._ask_order["A"] is not first
            b.apply(change("A",4,"BUY",.41,12,t+3))
            assert b.top_bids("A")==[(.41,12),(.40,6),(.39,8)]
            b.apply(change("A",6,"SELL",.45,5,t+4))
            assert b.asks("A") is None and b.top_bids("A") is None
            b.apply(snapshot("A",10,[(.51,7)],[(.49,10)],t+5))
            assert b.asks("A")==[(.51,7)] and b.top_bids("A")==[(.49,10)]
            b.updated_at["A"]=time.monotonic()-13
            assert b.asks("A") is None
        finally:
            b.task.cancel()
            await asyncio.gather(b.task,return_exceptions=True)
    asyncio.run(check())
