import pytest

from app import eth_depth
from app.db import DB
from test_eth_wallet import record
from test_oracle_learning import observation


def test_imbalance_sums_only_near_ask_share_sizes():
    row = observation(1, 65)
    row["features"].update(up_asks=[[.55, 900], [.52, 60], [.50, 40]],
                           down_asks=[[.53, 25], [.551, 900]])
    assert eth_depth.imbalance(row) == pytest.approx(.6)
    row["features"]["down_asks"] = []
    assert eth_depth.imbalance(row) is None


def test_forward_depth_and_baseline_share_windows_and_costs(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    cases = [record(db, i, outcome=True) for i in range(54)]
    for window in cases:
        window[1]["features"]["up_asks"] = [[.51, 1000]]
        window[1]["features"]["down_asks"] = [[.51, 400]]
    window = cases[52]
    window[2]["features"]["up_asks"] = [[.60, 1000]]
    since = cases[52][1]["end_ts"] - 300
    folds = []
    def fit(history):
        folds.append((len(history), len(history[0][1])))
        return ()
    monkeypatch.setattr(eth_depth.oracle_learning, "fit", fit)
    monkeypatch.setattr(eth_depth.oracle_learning, "predict", lambda _m, f, _w: .74 if len(f) == 5 else .55)
    n, pairs = eth_depth.compare([*reversed(cases), cases[-1]], since=since)
    assert n == 54
    assert [row[0] for row in pairs] == [case[1]["end_ts"] for case in cases[52:]]
    assert sorted(folds) == [(52, 4), (52, 5), (53, 4), (53, 5)]
    assert all(r[3][1] is None for r in pairs)
    assert pairs[0][4] == (True, None, "цена с комиссией вне 40–<60¢")
    assert pairs[1][4][1] > 0


def test_depth_report_leaves_wallet_and_pause_untouched(tmp_path):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    before = path.read_bytes()
    output = eth_depth.report(path, eth_depth.FORWARD_START)
    assert "новые окна с 07.12 19:00 UTC" in output
    assert "0/30" in output and path.read_bytes() == before and db.state()["paused"]
