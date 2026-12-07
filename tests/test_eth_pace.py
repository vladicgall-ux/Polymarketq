from app import eth_pace
from app.db import DB
from test_eth_wallet import record
from test_oracle_learning import observation


def test_pace_changes_one_rule_at_a_time_and_keeps_realized_outcomes(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    cases = [record(db, i) for i in range(52)]
    for case in cases:
        for i in (0, 3):
            case[i]["features"]["spot_guard"] = True
    for i, ask in ((50, .60), (51, .77)):
        cases[i][2]["features"]["up_asks"] = [[ask, 1000]]
        cases[i].insert(2, observation(i, 67, sign=1 if i % 2 else -1))
    monkeypatch.setattr(eth_pace.replay.oracle_learning, "predict", lambda *args, **kwargs: .74)
    n, seconds, signals, results = eth_pace.compare([*reversed(cases), cases[-1]])
    assert (n, seconds, signals) == (2, 600, 2)
    assert [len(row[1]) for row in results] == [0, 2, 1]
    assert results[1][1][0] == -9 and results[1][1][1] > 0
    assert results[2][1] == [-9]


def test_pace_report_is_read_only_and_distinguishes_short_sample(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    cases = [record(db, i, outcome=True) for i in range(52)]
    monkeypatch.setattr(eth_pace.replay.oracle_learning, "predict", lambda *args, **kwargs: .60)
    before = path.read_bytes()
    result = eth_pace.report(path, cases[-1][0]["known_ts"] + 100)
    assert "Общих закрытых окон: 2 · сигналов: 2" in result
    assert "База: 5 с, 40–<60¢: 2/2" in result
    assert "Пересчёт короткого периода" in result
    assert "не менее суток" in result
    assert db.state()["paused"] and path.read_bytes() == before
