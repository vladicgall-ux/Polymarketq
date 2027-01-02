import json
import sqlite3

from app import paper_adaptive_forward5 as study
from test_paper_eth4_forward5 import market


def test_separate_price_cap_and_control_and_payout_arithmetic():
    epoch = study.parse_time(study.ETH55_START)
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE market_log(asset,slug,end_ts,bucket,observed_ms,p_up,snapshot);
            CREATE TABLE timing_entries(slug,asset,end_ts,entry_sec,side,threshold_sec,variant);
            CREATE TABLE market_log_outcomes(slug,end_ts,known_ts,winner);
        """)
        market(db, epoch-study.SPAN)
        market(db, epoch)
        market(db, epoch+study.SPAN)
        second = f"eth-updown-5m-{(epoch+study.SPAN)//1000}"
        for stamp, raw in db.execute("SELECT observed_ms,snapshot FROM market_log WHERE slug=?", (second,)).fetchall():
            frame = json.loads(raw)
            frame["up_asks"][0][0] = .50
            frame["down_asks"][0][0] = .51
            frame["bid_snapshot"]["up"][1][0][0] = .49
            frame["bid_snapshot"]["down"][1][0][0] = .50
            db.execute("UPDATE market_log SET snapshot=? WHERE slug=? AND observed_ms=?",
                       (json.dumps(frame), second, stamp))
        lo, end = epoch-study.SPAN, epoch+2*study.SPAN
        control = study.run(db, lo, end, end+40_000, ledger=True)["portfolios"]
        early = study.run(db, lo, end, epoch, eth55_start=epoch)["portfolios"]
        assert all(p["name"] not in study.ETH55_ARMS for p in early)
        actual = study.run(db, lo, end, end+40_000, ledger=True, eth55_start=epoch)["portfolios"]
        assert actual[:-3] == control
        cap, stressed, aligned = actual[-3:]
        assert (cap["name"], stressed["name"], aligned["name"]) == study.ETH55_ARMS
        assert cap["fills_closed"] == stressed["fills_closed"] == 1
        assert aligned["fills_closed"] == 2
        for p in (cap, stressed, aligned):
            assert p["trades"][0]["stake"] == 3.
            assert all(t["decision_ms"] >= epoch for t in p["trades"])
        assert cap["trades"][0]["all_in"] < stressed["trades"][0]["all_in"] <= .55
        assert 99.999 < cap["realized_share_win_pct"] <= 100.001
        assert abs(cap["breakeven_pct"] / 100 - cap["trades"][0]["all_in"]) < 1e-10
