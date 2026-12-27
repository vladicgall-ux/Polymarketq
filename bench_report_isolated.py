"""Offline paired full-report process vs thread test, fixed synthetic journal."""
import asyncio, json, hashlib, statistics, tempfile, time, sqlite3
from pathlib import Path
from app import reportall, report_worker
from bench_report_decode import build
from bench_sqlite_report_lock import writing,quantiles

async def measure(path,now,kind):
    lag=[];commits=[];done=asyncio.Event();seq=0
    async def writer():
        nonlocal seq
        while not done.is_set():
            seq+=1;_,commit=writing(path,now,seq);commits.append(commit);await asyncio.sleep(.025)
    async def heartbeat():
        while not done.is_set():
            start=time.perf_counter();await asyncio.sleep(.025);lag.append(max(0,(time.perf_counter()-start-.025)*1000))
    tasks=[asyncio.create_task(writer()),asyncio.create_task(heartbeat())];start=time.perf_counter()
    try:
        data=await (asyncio.to_thread(reportall.collect,path,now) if kind=='thread' else report_worker.collect_isolated(path,now))
    finally:done.set();await asyncio.gather(*tasks)
    with sqlite3.connect(path) as db:
        assert db.execute('pragma integrity_check').fetchone()[0]=='ok'
        assert db.execute("select count(*) from market_log_fresh5 where slug like 'bench-writer-%'").fetchone()[0]==seq
        assert db.execute('select balance from state').fetchone()[0]==300
        db.execute("delete from market_log_fresh5 where slug like 'bench-writer-%'")
    return {'kind':kind,'seconds':round(time.perf_counter()-start,3),'loop_lag_ms':quantiles(lag),'commit_ms':quantiles(commits),'hash':hashlib.sha256(repr(data).encode()).hexdigest(),'writes':seq}

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'bench.sqlite';now,*counts=build(path);print('rows',counts,flush=True)
        seen=set()
        for kind in ('thread','process','process','thread'):
            r=asyncio.run(measure(path,now,kind));print(json.dumps(r),flush=True);seen.add(r['hash'])
        assert len(seen)==1
