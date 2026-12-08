import json

import pytest

from app import paper_signal
from app.db import DB
from app.strategy import Decision
from test_btc_filters import window


def test_pair_uses_selected_side_and_requires_two_fresh_prices():
    row = window(0, .2, winner="Down")[1]
    row["features"]["up_asks"] = [[.32, 100]]
    row["features"]["down_asks"] = [[.72, 100]]
    side = Decision("BUY", side="down", p=.8)
    _, model, market, won = paper_signal.pair(row, side)
    assert model == .8 and market == pytest.approx(.72 / 1.04) and won == 1
    row["features"]["book_seen_ms"]["up"] -= 3000
    assert paper_signal.pair(row, side) is None


def test_interval_uses_hour_blocks_and_minimum_sample():
    pairs = [(hour, .8, .6, 1) for hour in range(10) for _ in range(3)]
    assert paper_signal.scores(pairs) == pytest.approx((.04, .16))
    assert paper_signal.interval(pairs) == pytest.approx((-.12, -.12))
    assert paper_signal.interval(pairs[:-1]) is None
    assert paper_signal.interval([(1, .8, .6, 1)] * 100) is None


def test_report_separates_old_and_new_windows_and_skips_unresolved(tmp_path):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    start = paper_signal.FORWARD_START
    now = start + 2000

    def add(asset, opens, winner, known, *, stale_opposite=False):
        slug = f"{asset}-{opens}"
        rows = window(0, .65, winner=winner)
        for i, row in enumerate(rows):
            f = row["features"]
            ms = (opens + f["elapsed"]) * 1000
            f["book_seen_ms"] = {"up": ms - 100, "down": ms - (3000 if stale_opposite else 100)}
            db.log_market(slug, asset, opens + 300, i, ms, row["p_up"], json.dumps(f))
        db.finalize_market_log(slug, opens + 300, known, winner)

    add("BTC", start-86400, "Up", start-86000)
    add("BTC", start-300, "Up", start+20)  # Completed during forward, but opened before it.
    add("BTC", start, "Down", start+320)
    add("ETH", start+300, "Up", start+620, stale_opposite=True)
    add("ETH", start+600, "Up", now+100)
    before = path.read_bytes()
    result = paper_signal.report(path, now)
    assert "BTC · история 05–07.12 (ориентир): 1/1" in result
    assert "BTC · новые окна с 08.12 10:10 UTC: 1/1" in result
    assert "ETH · новые окна с 08.12 10:10 UTC: 0/1" in result
    assert "модель 65.0%, стакан 30.0%; факт 0.0%" in result
    assert "Пока рано" in result
    assert before == path.read_bytes() and db.state()["paused"]
