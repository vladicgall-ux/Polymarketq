"""Offline local book-read microbenchmark; no sockets, external data or orders."""
import asyncio
import statistics
import time
from heapq import nsmallest
from app.order_book_stream import OrderBookStream

async def main():
    async def idle(self): await asyncio.sleep(1000)
    OrderBookStream.run=idle
    s=OrderBookStream(("A",))
    try:
        # Randomize order deterministically, 80 distinct price levels per side.
        asks=[((i*37%83+1)/100,100.+i) for i in range(80)]
        bids=[((i*43%83+1)/100,50.+i) for i in range(80)]
        stamp=int(time.time()*1000)
        s.apply({"event_type":"book","asset_id":"A","timestamp":stamp,
                 "asks":[{"price":str(p),"size":str(q)} for p,q in asks],
                 "bids":[{"price":str(p),"size":str(q)} for p,q in bids]})
        def old():
            a=sorted((p,q) for p,q in s.books["A"].items() if 0<p<1)
            b=sorted(s.bids["A"].items(),reverse=True)[:10]
            f=nsmallest(12,((p,q) for p,q in s.books["A"].items() if 0<p<1 and q>0))
            return a,b,f
        def new(): return s.asks("A"),s.top_bids("A"),s.top_asks("A",12)
        assert old()==new()
        for reuse in (1,2,5,20):
            stats=[]
            for method in (old,new):
                times=[]
                for _ in range(7):
                    begin=time.perf_counter_ns()
                    for i in range(1000):
                        # Apply a genuine change once per group. Include the
                        # same update parsing in both paths.
                        s.apply({"event_type":"price_change","timestamp":stamp,
                                 "price_changes":[{"asset_id":"A","side":"SELL","price":"0.4","size":str(100+i%2)}]})
                        for j in range(reuse): method()
                    times.append((time.perf_counter_ns()-begin)/1e6)
                stats.append(statistics.median(times))
            print(f"reuse={reuse} old={stats[0]:.2f}ms new={stats[1]:.2f}ms reduction={(1-stats[1]/stats[0]):.1%}")
    finally:
        s.task.cancel()
        await asyncio.gather(s.task,return_exceptions=True)
asyncio.run(main())
