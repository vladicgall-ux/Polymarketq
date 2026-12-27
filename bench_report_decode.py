"""Offline synthetic historical report benchmark; no network, orders or production DB."""
import json, tempfile, time, sqlite3, hashlib, sys, cProfile, pstats, resource
from pathlib import Path
from app import reportall, fresh5, bounce5, diagnostics5, report_decode
from app.db import DB

def build(path):
    DB(path,300)
    # 6 days, 2 assets, 5 sparse and up to 17 dense frames/window, varying prices and outcomes.
    start=bounce5.START; now=min(fresh5.END-1,start+6*86400)
    with sqlite3.connect(path) as db:
        sparse=[];dense=[];out=[]
        for i,t in enumerate(range(start,now-300,300)):
            for asset in ('BTC','ETH'):
                slug=f'{asset.lower()}-updown-5m-{t}';end=t+300
                shift=(i%21-10)*.005
                for sec in range(70,95):
                    if sec%5 and not 75<=sec<=91:continue
                    p=.42+shift+(sec-75)*.0004
                    f={'vol5':['normal','up' if i%2 else 'down'],'adaptive5':{'v':1,'state':'normal','z5':2 if i%3 else -2,'z15':2,'e5':.8,'e15':.7,'body':1 if i%4 else -1},
                       'chart5':{'v':1,'body1':1 if i%3 else -1,'body2':1,'body3':1,'minute':1,'state':'normal'},
                       'up_asks':[[round(p+j*.001,6),80+j] for j in range(10)],'down_asks':[[round(1.02-p+j*.001,6),80+j] for j in range(10)],
                       'fee_schedule':[.05,1], 'book_seen_ms':{a:(t+sec)*1000 for a in ('up','down')},'source':'Binance aggTrade','open_price':40000,'spot':40000+i}
                    raw=json.dumps(f);stamp=(t+sec)*1000
                    if sec%5==0:sparse.append((slug,asset,end,sec//5,stamp,.5,raw))
                    if t>=fresh5.START and 75<=sec<=91:dense.append((slug,asset,end,sec,stamp,raw))
                out.append((slug,end,end+40+i%250,'Up' if i%3 else 'Down'))
        db.executemany('insert or ignore into market_log values(?,?,?,?,?,?,?)',sparse)
        db.executemany('insert or ignore into market_log_fresh5 values(?,?,?,?,?,?)',dense)
        db.executemany('insert or ignore into market_log_outcomes values(?,?,?,?)',out)
    return now,len(out),len(sparse),len(dense)

def compare(path,now):
    def old_best(levels,*,bid=False):
        if levels is None:return 'нет данных',None
        if not isinstance(levels,(list,tuple)):return 'некорректный',None
        if not levels:return 'пустой',None
        if any(not isinstance(level,(list,tuple)) or len(level)!=2 or not all(map(diagnostics5.number,level)) or not 0<level[0]<1 or level[1]<=0 for level in levels):return 'некорректный',None
        return 'уровни',(max if bid else min)(p for p,q in levels)
    new_best=diagnostics5.best
    try:
        for i in range(3):
            for name,fn,use_cache in [('baseline',old_best,False),('onepass',new_best,False),('bounded',new_best,True)]:
                diagnostics5.best=fn;t=time.perf_counter()
                if use_cache:
                    with report_decode.report_cache() as cache:
                        result=reportall._collect(path,now);info=cache.cache_info()
                else:result=reportall._collect(path,now);info=None
                print(name,round(time.perf_counter()-t,3),hashlib.sha256(repr(result).encode()).hexdigest(),info,resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,flush=True)
    finally:
        diagnostics5.best=new_best

def main():
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'bench.sqlite'; now,*counts=build(path)
        if '--compare' in sys.argv:
            print('rows',counts);compare(path,now);return
        times=[]
        for _ in range(3):
            t=time.perf_counter(); result=reportall.collect(path,now);times.append(time.perf_counter()-t)
        print('rows',counts,'seconds',times,'sha',hashlib.sha256(repr(result).encode()).hexdigest())
        if '--profile' in sys.argv:
            pr=cProfile.Profile();pr.enable();reportall.collect(path,now);pr.disable();pstats.Stats(pr).sort_stats('cumtime').print_stats(30)
if __name__=='__main__':main()
