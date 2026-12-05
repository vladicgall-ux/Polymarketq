import json

import pytest

from app import oracle_learning as oracle, paper_learning
from app.db import DB


def observation(index, elapsed, *, source="Chainlink", sign=1):
    end = 1_800_000_000 + (index + 1) * 300
    ms = (end - 300 + elapsed) * 1000
    return {"slug": f"btc-{index}", "end_ts": end, "known_ts": end + 20,
            "observed_ms": ms, "p_up": .5, "winner": "Up" if sign == 1 else "Down",
            "features": {"elapsed": elapsed, "source": source, "open_price": 100,
                         "spot": 100 + sign * elapsed / 250, "spot_guard": False,
                         "fee_schedule": [0.05, 1], "up_asks": [[.51, 1000]], "down_asks": [[.51, 1000]],
                         "book_seen_ms": {"up": ms - 100, "down": ms - 100}}}


def series(index):
    return [observation(index, sec, sign=1 if index % 2 else -1) for sec in (57, 65, 71, 77)]


def test_snapshot_only_uses_earlier_chainlink_price():
    rows = series(1)
    first = oracle.snapshot(rows)
    assert first[0] == 1 and first[2] == .5 and first[3][2] > 0
    rows[-1]["features"]["spot"] = 10000
    assert oracle.snapshot(rows) == first
    rows[0]["features"]["source"] = "spot"
    assert oracle.snapshot(rows)[0] == 2
    rows[1]["features"]["open_price"] = 110
    assert oracle.snapshot(rows)[0] == 3
    assert oracle.snapshot([observation(0, 65), observation(0, 95, source="spot")]) is None


def test_weights_learn_and_delayed_comparison_remains_paper():
    n, checked, (market, corrected) = oracle.evaluate([series(i) for i in range(90)])
    assert (n, checked) == (90, 40)
    assert corrected["brier"] < market["brier"]
    assert market["signals"] == 0
    assert len(corrected["scenarios"][(5, .01)]) == 40
    assert max(oracle.predict(0, (1, 2, 2, 2), (1, 1, 1, 1)), .5) == pytest.approx(.7109495)


def test_current_and_same_second_outcomes_are_excluded(monkeypatch):
    cases = [series(i) for i in range(56)]
    cutoff = cases[50][1]["observed_ms"] // 1000
    for row in cases[0]:
        row["known_ts"] = cutoff
    real = oracle.fit
    seen = []

    def spy(training):
        seen.append(tuple(training))
        return real(training)

    monkeypatch.setattr(oracle, "fit", spy)
    n, checked, _ = oracle.evaluate(cases)
    assert (n, checked) == (56, 5)
    before = next(x for x in seen if len(x) == 51)
    for row in cases[51]:
        row["winner"] = "Down"
    seen.clear()
    oracle.evaluate(cases)
    assert next(x for x in seen if len(x) == 51) == before
    assert next(x for x in seen if len(x) == 52)[-1][-1] is False


def test_report_uses_existing_journal_without_writes(tmp_path):
    path = tmp_path / "paper.sqlite3"
    db = DB(path, 300)
    db.pause(True)
    for index in range(81):
        for row in series(index):
            db.log_market(row["slug"], "BTC", row["end_ts"], row["features"]["elapsed"], row["observed_ms"],
                          row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
    before = path.read_bytes()
    text = paper_learning.summarize(path, row["end_ts"] + 200, ["BTC"])
    assert "Chainlink · годных окон 81 · проверка 31." in text
    assert "Стакан на тех же окнах" in text and "Стакан + Chainlink" in text
    assert path.read_bytes() == before and db.state()["balance"] == 300 and db.state()["paused"] == 1


def test_eth_forward_uses_only_markets_opened_since_cutoff_and_reports_actual_costs():
    windows = [series(i) for i in range(90)]
    start = windows[60][0]["end_ts"] - 300
    total, checked, (market, corrected) = oracle.evaluate(windows, forward_since=start)
    assert (total, checked) == (90, 40)
    assert len(market["forward_losses"]) == len(corrected["forward_losses"]) == 30
    assert market["forward_signals"] == 0
    assert corrected["forward_signals"] == 30
    assert corrected["forward_pnl"][0] < corrected["scenarios"][(5, .01)][-30][-1]
    assert len(oracle.evaluate(windows, forward_since=start + 1)[2][1]["forward_losses"]) == 29
    text = "\n".join(oracle.report(windows, forward_since=start))
    assert "парных прогнозов: 30" in text
    assert "Brier: стакан 0.2500" in text
    assert "Стакан + Chainlink: 30/30 входов" in text
    assert "5 с/+2¢" in text
    assert "Мало новых окон (29/30)" in "\n".join(oracle.report(windows, forward_since=start + 1))


def test_learn_shows_forward_cohort_for_eth_only(tmp_path, monkeypatch):
    path = tmp_path / "empty-paper.sqlite3"
    db = DB(path, 300)
    db.pause(True)
    monkeypatch.setattr(oracle, "ETH_FORWARD_START", 1_800_000_000)
    text = paper_learning.summarize(path, 1_800_000_001, ["BTC", "ETH"])
    assert text.count("новые окна с") == 1
    assert "ETH · новые окна с" in text and "Мало новых окон (0/30)" in text
    assert db.state()["balance"] == 300 and db.state()["paused"]


def test_learn_counts_first_forward_miss_without_changing_paper_account(tmp_path, monkeypatch):
    cases = [series(i) for i in range(90)]
    start = cases[60][0]["end_ts"] - 300
    # The signal is at 65 s and the first post-delay snapshot at 71 s.
    cases[59][2]["features"]["fee_schedule"] = None  # Pre-cutoff; must not appear.
    for index in (60, 61):
        side = "up" if index % 2 else "down"
        cases[index][2]["features"]["book_seen_ms"][side] = None
    cases[62][2]["features"]["down_asks"] = [[.94, 1000]]
    path = tmp_path / "eth-learn.db"
    db = DB(path, 300)
    db.pause(True)
    for window in cases:
        for row in window:
            db.log_market(row["slug"], "ETH", row["end_ts"], row["features"]["elapsed"], row["observed_ms"],
                          row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
    before = path.read_bytes()
    monkeypatch.setattr(oracle, "ETH_FORWARD_START", start)
    report = paper_learning.summarize(path, cases[-1][0]["end_ts"] + 200, ["ETH"])
    forward = report.split("ETH · новые окна", 1)[1]
    assert "Стакан: 0/0 входов" in forward
    assert "Стакан + Chainlink: 27/30 входов" in forward
    assert "Причины пропуска по журналу: нет свежего стакана после задержки: 2; цена выше лимита: 1." in forward
    assert "нет известной комиссии" not in forward
    assert path.read_bytes() == before and db.state()["balance"] == 300 and db.state()["paused"]
