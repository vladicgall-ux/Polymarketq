import json
import sqlite3
from contextlib import closing


from app.binance_flow import BinanceFlow
from app import flow_learning, oracle_learning, paper_learning
from app.db import DB
from test_oracle_learning import series


def trade(i, stamp, sell=False):
    return {"e": "aggTrade", "s": "ETHUSDT", "a": i, "T": int(stamp * 1000),
            "m": sell, "p": "100", "q": "1"}


def test_flow_is_causal_and_drops_stale_gapped_or_duplicate_data():
    flow = BinanceFlow()
    for i in range(13):
        flow.ingest(trade(i, 100+i, i % 4 == 0), 100+i)
    flow.ingest(trade(12, 112, True), 112)  # Duplicate must not change size.
    flow.ingest(trade(13, 135, True), 112)  # Future time must not affect old rows.
    assert flow.snapshot(112) == {"imbalance": .6, "trades": 10}
    assert flow.snapshot(116) is None
    flow.ingest(trade(16, 113), 113)  # Stream gap forces a clean warm-up.
    assert flow.snapshot(113) is None


def fill_db(path, cases):
    db = DB(path, 300)
    db.pause(True)
    for window in cases:
        for row in window:
            db.log_market(row["slug"], "ETH", row["end_ts"], row["features"]["elapsed"], row["observed_ms"],
                          row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
    return db


def test_learn_compares_flow_only_on_paired_new_windows_and_charges_stress_costs(tmp_path):
    cases = [series(i) for i in range(95)]
    for i, win in enumerate(cases[5:], start=5):
        row = win[1]
        row["features"]["binance_flow"] = {"imbalance": 1 if i % 2 else -1, "trades": 50}
    # Make the first stress attempt fail without invalidating the signal.
    cases[55][2]["features"]["book_seen_ms"]["up"] = None
    db = fill_db(tmp_path / "learn.db", cases)
    before = (tmp_path / "learn.db").read_bytes()
    text = paper_learning.summarize(db.path, cases[-1][0]["end_ts"] + 200, ["ETH"])
    assert "поток сделок Binance · пригодных окон: 90 · проверка: 40" in text
    assert "5 с/+2¢ с комиссией: стакан 0/0 входов; стакан + поток 39/40" in text
    assert "Пропуски: нет свежего стакана после задержки: 1." in text
    assert (tmp_path / "learn.db").read_bytes() == before and db.state()["paused"]
    n, checked, (market, candidate) = oracle_learning.evaluate(
        cases, snapshot_fn=flow_learning.snapshot, forward_since=0)
    assert (n, checked) == (90, 40)
    assert candidate["brier"] < market["brier"]
    assert candidate["forward_pnl"][0] < candidate["scenarios"][(5, .01)][0][-1]


def test_engine_logs_flow_on_paper_pause_without_trade(tmp_path):
    import asyncio
    from test_engine import FakeMD, FakeFeed, Notes, EPOCH
    from app.engine import Engine
    from app.runtime import Runtime
    from app.settings import Settings
    from app.strategy import AdaptiveStrategy

    observed_flow = {"imbalance": .4, "trades": 25}
    class FlowStub:
        def snapshot(self, _now):
            return observed_flow

    class ImpulseFeed(FakeFeed):
        def btc_impulse(self, _now):
            return -3.25

    path = tmp_path / "eth.db"
    db = DB(path, 300)
    db.pause(True)
    settings = Settings(db)
    settings.set("assets", "ETH")
    engine = Engine(db, settings, FakeMD(), ImpulseFeed(), AdaptiveStrategy(), Notes(), Runtime(), eth_flow=FlowStub())
    asyncio.run(engine.step(EPOCH + 150))
    with closing(sqlite3.connect(path)) as conn:
        row = conn.execute("SELECT snapshot FROM market_log").fetchone()
    assert json.loads(row[0])["binance_flow"] == observed_flow
    assert json.loads(row[0])["btc_impulse_bps"] == -3.25
    assert not db.open_trades()


def test_btc_feature_improves_only_the_candidate_on_paired_forward_samples(tmp_path):
    cases = [series(i) for i in range(95)]
    for i, win in enumerate(cases):
        features = win[1]["features"]
        features["binance_flow"] = {"imbalance": 0.0, "trades": 50}
        if i >= 5:
            features["btc_impulse_bps"] = 10. if i % 2 else -10.
    db = fill_db(tmp_path / "btc-impulse.db", cases)
    n, checked, (base, candidate) = oracle_learning.evaluate(
        cases, snapshot_fn=flow_learning.btc_snapshot, forward_since=0, baseline_features=4)
    assert (n, checked) == (90, 40)
    def without_impulse(window):
        found = flow_learning.btc_snapshot(window)
        return None if found is None else (*found[:3], found[3][:-1])

    assert base == oracle_learning.evaluate(cases, snapshot_fn=without_impulse, forward_since=0)[2][1]
    assert candidate["brier"] < base["brier"]
    assert len(base["forward_losses"]) == len(candidate["forward_losses"]) == 40
    text = paper_learning.summarize(db.path, cases[-1][0]["end_ts"] + 200, ["ETH"])
    assert "импульс BTC · пригодных окон: 90 · проверка: 40" in text
    assert f"Brier: стакан + поток ETH {base['brier']/checked:.4f}" in text
    assert "С BTC: 40/40 входов" in text
    assert db.state()["paused"] and db.state()["balance"] == 300 and not db.open_trades()
