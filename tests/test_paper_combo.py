from dataclasses import replace

import json
import pytest

from app import paper_combo
from app.db import DB
from test_btc_filters import window


def test_portfolio_uses_one_global_slot_until_outcome_is_available(monkeypatch):
    row = window(0, .65)[0]
    opening = paper_combo.Offer("ETH", "x", 1000, 5000, True, 0, row, ())
    blocked = replace(opening, asset="BTC", slug="y", timestamp=4999)
    next_trade = replace(opening, asset="BTC", slug="z", timestamp=5000, release=7000, won=False)
    stakes = []
    def fill(_quote, _target, _candidate, _cfg, *, stake):
        stakes.append(stake)
        return {"shares": stake * 2}, None
    monkeypatch.setattr(paper_combo.filters, "delayed_fill", fill)
    fills, skips = paper_combo.simulate([next_trade, blocked, opening])
    assert stakes == [9.0, 9.27]
    assert fills == [("ETH", True, 9.0), ("BTC", False, -9.27)]
    assert skips["занята общая позиция"] == 1


def test_legacy_rules_require_a_repeated_distinct_signal_and_charge_expenses():
    rows = window(1, .65)
    chosen = paper_combo.candidate(rows, "BTC")
    assert chosen.release > chosen.timestamp
    assert paper_combo.simulate([chosen])[0][0][2] == pytest.approx(17.42, abs=.1)
    assert paper_combo.candidate(window(1, .65, changed=False), "BTC") is None
    assert paper_combo.candidate(window(1, .54), "BTC") is None


def test_report_reads_shared_cohort_without_writing_to_db(tmp_path):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    rows = window(0, .65)
    for asset in ("BTC", "ETH"):
        for i, row in enumerate(rows):
            db.log_market(asset, asset, row["end_ts"], i, row["observed_ms"], row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(asset, rows[0]["end_ts"], rows[0]["known_ts"], "Up")
    before = path.read_bytes()
    result = paper_combo.report(path, rows[0]["known_ts"] + 86400)
    assert "BTC 1/288, ETH 1/288" in result
    assert "1 сделок, 1 побед · BTC 1, ETH 0" in result
    assert "из-за открытой позиции: 1" in result
    assert "Цель достигнута" not in result
    assert before == path.read_bytes() and db.state()["paused"]
