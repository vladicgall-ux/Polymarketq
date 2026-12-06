import json

from app import eth_models, oracle_learning
from app.db import DB
from app.eth_wallet import EthWallet
from test_eth_wallet import record


def test_model_report_compares_only_closed_post_start_windows_without_writes(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    EthWallet(db, parallel=True)
    windows = [record(db, i, outcome=i < 89) for i in range(90)]
    starts = windows[80][0]["end_ts"] - 300
    with db._tx() as c:
        c.execute("INSERT INTO eth_wallet4 VALUES (1, ?, 1, ?, 300)", (starts, json.dumps([1, 0, 0, 0])))

    observations = []
    def fit(training):
        observations.append(len(training))
        return (2, 0, 0, 0) if len(training) >= 50 else None
    monkeypatch.setattr(oracle_learning, "fit", fit)
    monkeypatch.setattr(oracle_learning, "predict", lambda _offset, _features, weights: .55 if weights[0] == 1 else .60)
    before = path.read_bytes()
    text = eth_models.report(path, windows[-1][0]["end_ts"] + 120)
    assert "Общих закрытых окон: 9." in text
    assert "Зафиксирована при запуске: 0/0" in text
    assert "Переобучается на уже известных исходах: 9/9" in text
    assert "медиана" in text and "Мало окон для вывода: 9/30" in text
    assert observations == list(range(80, 89))
    assert db.state()["paused"] and path.read_bytes() == before


def test_model_report_on_database_before_wallet_creation_is_read_only(tmp_path):
    path = tmp_path / "paper.db"
    DB(path, 300)
    before = path.read_bytes()
    assert "/ethpaper4_start" in eth_models.report(path, 1_800_000_000)
    assert path.read_bytes() == before
