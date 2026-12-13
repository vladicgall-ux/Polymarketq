"""Linux, offline: python tools/bench_paper.py. Writes only disposable fixtures."""
import hashlib
import json
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
from time import perf_counter
from contextlib import closing

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

NOW = 1797130800
N5 = 300
N15 = 180


def generate(folder):
    from app.db import DB
    from app.research15 import Research15

    db = DB(folder/"five.sqlite3", 300)
    journal = Research15(db.path)
    journal.setup()
    sides = ("up", "down")
    asks = {s: [[p + k/100, 8.] for k in range(12)] for s, p in zip(sides, (.40, .61))}
    with db._tx() as con:
        for j in range(N5):
            end = NOW - 300*(j+1)
            slug = f"eth-{end}"
            con.execute("INSERT INTO market_log_outcomes(slug,end_ts,known_ts,winner) VALUES(?,?,?,?)",
                        (slug, end, end+4, "Up" if j%3 else "Down"))
            for k in range(60):
                ms = (end-300+5*k)*1000
                x = dict(up_asks=asks["up"][:10], down_asks=asks["down"][:10], elapsed=5*k,
                         spot_guard=False, event_ms=2, open_price=100, spot=100+.001*k,
                         fee_schedule=[.05,1], source="Chainlink", btc_impulse_bps=j%7,
                         binance_flow={"imbalance": .1, "trades": 14}, book_seen_ms=dict.fromkeys(sides,ms))
                con.execute("INSERT INTO market_log(slug,asset,end_ts,bucket,observed_ms,p_up,snapshot) "
                            "VALUES(?,?,?,?,?,?,?)", (slug,"ETH",end,k,ms,.70,json.dumps(x)))
    def frame(t):
        return dict(received_ms=t*1000, books={
            s:dict(stamp_ms=t*1000, asks=asks[s], bids=asks[s]) for s in sides},
            reference_spot=dict(ts=t,price=100+t%900/10000,source="Binance aggTrade"))
    with closing(journal.connect()) as con, con:
        for asset in ("BTC", "ETH"):
            for j in range(N15):
                start = NOW-900*(j+2)
                con.execute("INSERT INTO markets VALUES(?,?,?,?,?,?)",
                            (asset,start,"test","up" if j%3 else "down",start+905,0))
                for k in range(15):
                    t = start+k*60
                    p = dict(fee=[.05,1], first=frame(t), after=frame(t+6))
                    con.execute("INSERT INTO snapshots VALUES(?,?,?,?,?,?)",
                                (asset,start,k,t*1000,1,json.dumps(p)))
    return journal.path


def measure(case, base):
    from app import edge, paper_learning, unified15, eth15_wallet, research15, paper_candidate
    db = base/"five.sqlite3"
    journal = research15.Research15(db)
    t = perf_counter()
    if case == "forecast":
        with closing(journal.connect()) as con:
            p = json.loads(con.execute("SELECT payload FROM snapshots WHERE asset='ETH' AND minute=5 LIMIT 1").fetchone()[0])
            p["first"]["received_ms"] = (NOW+300)*1000
            for b in p["first"]["books"].values():
                b["stamp_ms"] = (NOW+300)*1000
            for _ in range(20):
                output = eth15_wallet.Eth15Wallet.forecast(con, NOW, (NOW+300)*1000, True, current=p)[:2]
    else:
        output = {"edge": lambda: edge.report(db,NOW,["ETH"]),
                  "learn": lambda: paper_learning.summarize(db,NOW,["ETH"],return_weights=True),
                  "candidate": lambda: paper_candidate.report(db,NOW),
                  "model": lambda: unified15.report(journal.path,NOW)}[case]()
    print(case, f"{perf_counter()-t:.3f}s", f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024:.1f} MiB",
          hashlib.sha256(repr(output).encode()).hexdigest()[:16], flush=True)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        measure(sys.argv[1], Path(sys.argv[2]))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            generate(Path(tmp))
            for name in ("edge", "candidate", "learn", "forecast", "model"):
                subprocess.run([sys.executable, "-B", __file__, name, tmp], check=True)
