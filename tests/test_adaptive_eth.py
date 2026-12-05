import json

from app import adaptive_eth, eth_fast
from app.db import DB


def row(i, *, side="up", p=.72, winner="Up", seen=900, status="fill", decision=None):
    fills = {"1000": {"status": status, "shares": 20, "stress_shares": 19}}
    if decision:
        fills["_adaptive"] = {"version": adaptive_eth.VERSION, "decision": decision}
    return {"slug": f"eth-{i:03}", "side": side, "probability": p,
            "winner": winner, "known_ts": seen, "fills": json.dumps(fills)}


def test_only_causally_available_executions_train(monkeypatch, tmp_path):
    model = adaptive_eth.AdaptiveEth(DB(tmp_path / "r.db", 300))
    monkeypatch.setattr(adaptive_eth.time, "time", lambda: 1000)
    rows = [row(i) for i in range(20)] + [row(100, winner="Down", seen=1000),
            row(101, winner="Down", seen=999, status="price"), row(102, winner=None)]
    model.snapshot = (1000, adaptive_eth.fit(rows, 1000))
    plan = model.plan("up", .72)
    assert plan["n"] == 20 and plan["floor"] == .72
    assert model.plan("down", .72)["floor"] is None
    assert model.plan("up", .88)["floor"] is None
    model.snapshot = (399, model.snapshot[1])
    assert model.plan("up", .72)["floor"] is None


def test_filter_holds_on_missing_evidence_and_expensive_book():
    ok = {"status": "fill", "stress_shares": 17}
    assert adaptive_eth.decide({"floor": .68}, ok, 10) == "keep"
    assert adaptive_eth.decide({"floor": .68}, {**ok, "stress_shares": 13}, 10) == "cost_or_risk"
    assert adaptive_eth.decide({"floor": None}, ok, 10) == "insufficient"
    assert adaptive_eth.decide({"floor": .68}, {"status": "no_quote"}, 10) == "no_fill"


def test_report_compares_same_series_and_counts_lost_winners():
    rows = [row(1, decision="keep"), row(2, decision="cost_or_risk"),
            row(3, decision="cost_or_risk", winner="Down"), row(4)]
    result = "\n".join(adaptive_eth.summary(rows, 10))
    assert "Замеров 3" in result and "Пропущено прибыльных 1, убыточных 1." in result
    assert "База на новых сигналах: 3 входов" in result
    assert "После фильтра и ещё +1¢: 1 входов · убытков 0 · P/L $+9.00" in result
    assert "Прогресс: 1/50" in result


def test_stressed_book_preserves_less_value():
    result = eth_fast.execute([(.50, 1000)], .85, (.05, 1))
    assert result["shares"] > result["stress_shares"] > 0


def test_training_uses_30_day_fills_and_prunes_only_old_shadow_labels(tmp_path, monkeypatch):
    day = 86400
    now = 100 * day
    monkeypatch.setattr(adaptive_eth.time, "time", lambda: now)
    db = DB(tmp_path / "r.db", 300)

    def store(slug, age, captured):
        end = now - age * day
        db.log_market(slug, "ETH", end, 10, (end - 30) * 1000, .72, "{}")
        db.finalize_market_log(slug, end, end + 20, "Up")
        if captured:
            db.record_eth_fast(slug, end, (end - 30) * 1000, "up", .72, row(1)["fills"])

    store("recent", 2, True)
    store("old-but-trainable", 29, True)
    store("expired", 31, True)
    store("old-no-execution", 20, False)
    db.prune_market_log(now - 14 * day, eth_cutoff=now - 30 * day)
    rows = db.eth_fast_rows(0)
    assert [r["slug"] for r in rows] == ["old-but-trainable", "recent"]
    assert all(r["winner"] == "Up" for r in rows)
    with db._ro() as c:
        assert c.execute("SELECT COUNT(*) FROM market_log").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM market_log_outcomes").fetchone()[0] == 2

    adaptive = adaptive_eth.AdaptiveEth(DB(db.path, 300))
    adaptive.snapshot = adaptive.refresh()
    assert adaptive.plan("up", .72)["n"] == 2
    assert "30 дней: 2 пригодных примеров" in adaptive.training_status()
    assert "2/20" in adaptive.training_status()
    assert adaptive.plan("up", .72)["floor"] is None
