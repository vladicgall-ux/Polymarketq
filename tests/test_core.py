import math

import pytest

from app import calibration, risk
from app.db import DB
from app.execution import settle_pnl, simulate_buy, vwap_fill
from app.market_data import parse_asks, parse_event, winner
from app.settings import Settings, parse
from app.strategy import AdaptiveStrategy, Snapshot, classify, prob_up, side_edge

CFG = dict(min_edge=0.06, fee_pct=1.0, slippage=0.01, min_elapsed=60, min_seconds_left=40,
           min_price=0.10, max_price=0.90)


def test_prob_up_basics():
    assert prob_up(100, 100, 0.001, 120) == pytest.approx(0.5)
    assert prob_up(100, 101, 0.0001, 100) > 0.9
    assert prob_up(100, 99, 0.0001, 100) < 0.1
    assert prob_up(100, 100.5, 0.0001, 100, confidence=0.5) < prob_up(100, 100.5, 0.0001, 100, confidence=1.0)
    assert 0.01 <= prob_up(100, 200, 1e-9, 10) <= 0.99


def test_edge_and_decision():
    assert side_edge(0.7, 0.6, 0.01, 0.01) == pytest.approx(0.7 - 0.61 / 0.99)
    s = Snapshot("BTC", "x", 0.9, 150, 150, "calm", "Up", "U", 0.60, "Down", "D", 0.42)
    d = AdaptiveStrategy().evaluate(s, CFG)
    assert d.action == "BUY" and d.side == "Up"
    # слишком рано / слишком поздно / нет преимущества
    assert AdaptiveStrategy().evaluate(Snapshot("BTC", "x", 0.9, 10, 290, "calm", "Up", "U", .6, "Down", "D", .42), CFG).action == "SKIP"
    assert AdaptiveStrategy().evaluate(Snapshot("BTC", "x", 0.9, 270, 20, "calm", "Up", "U", .6, "Down", "D", .42), CFG).action == "SKIP"
    assert AdaptiveStrategy().evaluate(Snapshot("BTC", "x", 0.5, 150, 150, "calm", "Up", "U", .5, "Down", "D", .5), CFG).action == "SKIP"
    assert AdaptiveStrategy().evaluate(Snapshot("BTC", "x", 0.9, 150, 150, "insufficient_data", "Up", "U", .6, "Down", "D", .4), CFG).action == "SKIP"


def test_entry_rejects_low_probability_even_with_positive_edge():
    s = Snapshot("BTC", "x", 0.66, 150, 150, "calm", "Up", "U", 0.75, "Down", "D", 0.24)
    strategy = AdaptiveStrategy()
    assert strategy.evaluate(s, {**CFG, "min_model_probability": 0.0}).side == "Down"
    assert strategy.evaluate(s, CFG).action == "SKIP"


def test_classify():
    assert classify([100.0] * 5) == "insufficient_data"
    flat = [100 + (0.01 if i % 2 else -0.01) for i in range(40)]
    assert classify(flat) == "calm"
    spike = flat + [100, 103, 97, 104, 96]
    assert classify(spike) == "volatile"


def test_execution():
    asks = [(0.50, 100), (0.55, 100)]
    avg, sh = vwap_fill(asks, 50)
    assert avg == pytest.approx(0.5) and sh == pytest.approx(100)
    avg, sh = vwap_fill(asks, 80)  # 50$ по 0.50 + 30$ по 0.55
    assert 0.5 < avg < 0.55
    assert vwap_fill(asks, 500) is None
    sim = simulate_buy(asks, 50, 1.0, 0.01)
    assert sim["fee"] == pytest.approx(0.5)
    assert sim["shares"] == pytest.approx(49.5 / 0.51)
    assert settle_pnl(sim["shares"], 50, True) > 0
    assert settle_pnl(sim["shares"], 50, False) == -50


def test_polymarket_parsing():
    ev = {"slug": "btc-updown-5m-1", "title": "t", "markets": [
        {"clobTokenIds": '["a","b"]', "outcomes": '["Up","Down"]', "closed": True, "outcomePrices": '["1","0"]'}]}
    meta = parse_event(ev)
    assert meta["tokens"] == ["a", "b"] and winner(meta) == "Up"
    meta["closed"] = False
    assert winner(meta) is None
    assert parse_event({"markets": []}) is None
    assert parse_asks({"asks": [{"price": "0.6", "size": "10"}, {"price": "0.5", "size": "5"}, {"price": "x"}]}) == [(0.5, 5.0), (0.6, 10.0)]


def test_settings_validation(tmp_path):
    db = DB(tmp_path / "t.db", 1000)
    st = Settings(db)
    assert st.get("stake_percent") == 3.0
    assert st.set("stake_percent", "12,5") == 12.5          # ставка настраивается свободно, не только до 5%
    assert st.get("stake_percent") == 12.5
    for key, bad in (("stake_percent", "0"), ("stake_percent", "101"), ("max_open_trades", "1.5"),
                     ("min_edge", "nan"), ("nope", "1"), ("assets", "DOGE,XXX")):
        with pytest.raises(ValueError):
            st.set(key, bad)
    with pytest.raises(ValueError):
        st.set("max_price", "0.05")
    assert parse("assets", "btc eth,btc") == "BTC,ETH"


def test_db_trade_lifecycle(tmp_path):
    db = DB(tmp_path / "t.db", 1000)
    t = dict(slug="btc-updown-5m-300", url="u", asset="BTC", side="Up", token="U", entry=0.6, shares=80.0,
             stake=50.0, fee=0.5, p_model=0.8, edge=0.1, regime="calm", open_price=1.0, opened_ts=1000, end_ts=1300)
    tid = db.open_trade(t)
    assert tid and db.state()["balance"] == 950 and db.equity() == 1000
    assert db.open_trade(t) is None                          # одна сделка на рынок
    pnl, bal = db.close_trade(tid, "Up", True, now=1400)
    assert pnl == pytest.approx(30) and bal == pytest.approx(1030)
    assert db.close_trade(tid, "Up", True) is None           # нельзя закрыть дважды
    t2 = dict(t, slug="btc-updown-5m-600", opened_ts=1500, end_ts=1800)
    t2id = db.open_trade(t2)
    assert db.void_trade(t2id) and db.state()["balance"] == pytest.approx(1030)
    assert db.open_trade(dict(t, slug="z", stake=5000)) is None   # больше баланса
    s = db.stats()
    assert s["n"] == 1 and s["wins"] == 1 and s["pnl"] == pytest.approx(30)
    assert db.reset() and db.state()["balance"] == 1000


def test_risk_limits(tmp_path):
    db = DB(tmp_path / "t.db", 1000)
    cfg = dict(max_open_trades=1, daily_loss_limit_pct=10.0, max_loss_streak=2)
    now = 10_000_000
    base = dict(url="u", asset="BTC", side="Up", token="U", entry=0.6, shares=80.0, fee=0.5, p_model=.8, edge=.1,
                regime="calm", open_price=1.0)
    assert risk.check(db, cfg, now) is None
    a = db.open_trade(dict(base, slug="a", stake=60.0, opened_ts=now - 400, end_ts=now - 100))
    assert "открытых" in risk.check(db, cfg, now)
    db.close_trade(a, "Down", False, now=now - 50)           # -60$ = -6%
    assert risk.check(db, cfg, now) is None
    b = db.open_trade(dict(base, slug="b", stake=50.0, opened_ts=now - 300, end_ts=now - 10))
    db.close_trade(b, "Down", False, now=now - 5)            # итого -110$ → больше 10%
    assert "дневной стоп" in risk.check(db, cfg, now)
    assert risk.loss_streak_hit(db, cfg)
    db.put_setting("_streak_reset", db.max_closed_id())
    assert not risk.loss_streak_hit(db, cfg)


def test_calibration_report():
    rows = [{"p_up": 0.8, "up_ask": 0.6, "down_ask": 0.42, "outcome_up": 1 if i % 5 else 0} for i in range(40)]
    txt = calibration.report(rows, dict(CFG))
    assert "Brier" in txt and "входов" in txt
    assert "мало данных" in calibration.report(rows[:5], dict(CFG))


def test_calibration_first_eligible_bucket_per_market():
    # Reverse chronological input, as supplied by SQLite.
    rows = [
        {"slug": "one", "bucket": 210, "p_up": .99, "up_ask": .20, "down_ask": .81, "outcome_up": 1},
        {"slug": "one", "bucket": 150, "p_up": .90, "up_ask": .50, "down_ask": .51, "outcome_up": 1},
        {"slug": "one", "bucket": 60, "p_up": .50, "up_ask": .50, "down_ask": .51, "outcome_up": 1},
        {"slug": "two", "bucket": 210, "p_up": .90, "up_ask": .40, "down_ask": .61, "outcome_up": 0},
        {"slug": "two", "bucket": 60, "p_up": .90, "up_ask": .40, "down_ask": .61, "outcome_up": 0},
    ]
    rows += [{"slug": f"none-{i}", "bucket": 60, "p_up": .50, "up_ask": .50,
              "down_ask": .51, "outcome_up": 1} for i in range(15)]
    result = calibration.report(rows, CFG)
    assert "Проб: 20 · отдельных рынков: 17" in result
    assert "2 входов, винрейт 50%, ROI на ставку -2.9%" in result
    assert "n=16" in result  # The calibration table still sees all 20 snapshots.


def test_calibration_paired_brier_has_fair_comparison_and_full_model_score():
    paired = {"slug": "yes", "bucket": 60, "p_up": .6, "up_ask": .8,
              "down_ask": .2, "outcome_up": 1}
    missing = {**paired, "slug": "no", "p_up": 1, "down_ask": None}
    result = calibration.report([paired] * 10 + [missing] * 10, CFG)
    assert "Brier по всем пробам: 0.0800" in result
    assert "Brier модели 0.1600 · Brier рынка 0.0400 · модель хуже рынка (сопоставимых проб: 10)" in result
    assert "модель лучше рынка" in calibration.report([{**paired, "p_up": .9}] * 20, CFG)
    assert "сравнение невозможно" in calibration.report([missing] * 20, CFG)
