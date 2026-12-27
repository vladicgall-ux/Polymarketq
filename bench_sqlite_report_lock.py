"""Synthetic offline contention benchmark. No live DB or network.

Run once on baseline source and again on candidate with the same fixture seed.
Dense reads repeat to make writer collisions measurable; full report is real
reportall.collect. Writer uses the production SQLite INSERT+BEGIN IMMEDIATE+
COMMIT path, with future rows invisible to fixed report cutoff. Every write
and untouched business state is checked. Metrics are local, not BotHost.
"""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time
from bench_report_decode import build
from app import fresh5, reportall


def digest(value):
    return hashlib.sha256(repr(value).encode()).hexdigest()


def quantiles(samples):
    data=sorted(samples)
    if not data:return {'n':0}
    def p(q):return round(data[int(q*(len(data)-1))],3)
    return dict(n=len(data),p50=p(.5),p95=p(.95),p99=p(.99),max=round(data[-1],3))


def writing(path, now, i):
    # Same connection timeout, autocommit mode and transaction shape as DB._tx.
    start=time.perf_counter()
    conn=sqlite3.connect(path,timeout=15,isolation_level=None)
    try:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('INSERT OR IGNORE INTO market_log_fresh5 VALUES (?,?,?,?,?,?)',
                     (f'bench-writer-{i}', 'BTC', now+3600,75,(now+3300)*1000+75000,'{}'))
        then=time.perf_counter()
        conn.execute('COMMIT')
        finished=time.perf_counter()
    finally:conn.close()
    return (finished-start)*1000,(finished-then)*1000


async def measure(path,now,kind,repeats):
    elapsed=[];commits=[];writes=[];lag=[];done=asyncio.Event()
    async def writer():
        i=0
        while not done.is_set():
            i+=1
            total,commit=writing(path,now,i)
            writes.append(total);commits.append(commit)
            await asyncio.sleep(.025)
    async def heartbeat():
        while not done.is_set():
            start=time.perf_counter()
            await asyncio.sleep(.025)
            lag.append(max(0.,(time.perf_counter()-start-.025)*1000))
    def read():
        values=[];result=None
        for _ in range(repeats):
            at=time.perf_counter()
            current=fresh5.rows(path,now) if kind=='dense' else reportall.collect(path,now)
            elapsed.append((time.perf_counter()-at)*1000)
            h=digest(current)
            if result is not None:assert result==h,'read result changed despite future-only writes'
            result=h;values.append(len(current))
        return result,values[-1]
    tasks=[asyncio.create_task(writer()),asyncio.create_task(heartbeat())]
    start=time.perf_counter()
    try:
        hash_result,rows=await asyncio.to_thread(read)
    finally:
        done.set()
        await asyncio.gather(*tasks)
    wall=(time.perf_counter()-start)*1000
    with sqlite3.connect(path) as db:
        assert db.execute('pragma integrity_check').fetchone()[0]=='ok'
        assert db.execute("select count(*) from market_log_fresh5 where slug like 'bench-writer-%'").fetchone()[0]==len(writes)
        assert db.execute('select balance from state').fetchone()[0]==300
        assert db.execute('select count(*) from trades').fetchone()[0]==0
    return {'kind':kind,'wall_ms':round(wall,3),'read_ms':quantiles(elapsed),
            'write_ms':quantiles(writes),'commit_ms':quantiles(commits),'loop_lag_ms':quantiles(lag),
            'hash':hash_result,'result_rows':rows,'writes_integrity':'ok'}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--label',default='candidate');parser.add_argument('--rounds',type=int,default=3);args=parser.parse_args()
    with tempfile.TemporaryDirectory() as d:
        source=Path(d)/'seed.sqlite'; now,*counts=build(source)
        print(json.dumps({'label':args.label,'fixture_counts':counts,'db_bytes':source.stat().st_size,'now':now}),flush=True)
        for kind,count in [('dense',20),('full',1)]:
            for i in range(args.rounds):
                path=Path(d)/'round.sqlite';shutil.copyfile(source,path) # closed fixture only
                print(json.dumps(asyncio.run(measure(path,now,kind,count))|{'label':args.label,'round':i+1}),flush=True)
                path.unlink()
if __name__=='__main__':main()
