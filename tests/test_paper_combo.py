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
    costs = paper_combo.cost_report(path, rows[0]["known_ts"] + 86400)
    assert "Одни и те же исполнения: 2/2" in costs
    assert "BTC + ETH · всего" in costs and "без общей позиции" in costs
    assert before == path.read_bytes() and db.state()["paused"]


def test_cost_cases_keep_signal_and_reprice_exact_same_delayed_book():
    rows = window(1, .65)
    i, row, pick = paper_combo.first_signal(rows)
    assert i == 1
    later = rows[i+1]
    later["features"]["up_asks"] = [[.34, 1000]]
    fills = [fill for fill, _ in paper_combo.cost_fills(row, rows[i+1:], pick)]
    assert [f["entry"] for f in fills] == pytest.approx([.31, .35, .37])
    assert fills[0]["shares"] > fills[1]["shares"] > fills[2]["shares"]
    later["features"]["book_seen_ms"]["up"] = later["observed_ms"] - 3000
    again = paper_combo.cost_fills(row, rows[i+1:], pick)
    assert again[0][0] == fills[0]
    assert again[1:] == [(None, "нет свежего стакана")] * 2


def test_cost_comparison_separates_all_and_common_executions():
    lines = "\n".join(paper_combo._cost_line("BTC", [(3., 2., 1.), (8., None, None)]))
    assert "Сразу: 2/2 входов" in lines and "P/L $+11.00" in lines
    assert "5 с / +2¢: 1/2 входов" in lines
    assert "Одни и те же исполнения: 1/2" in lines
    assert "P/L на общих входах: $+3.00 → $+2.00 → $+1.00" in lines
    assert "задержка $-1.00; ещё +2¢ $-1.00" in lines
