import json

from app import btc_band
from app.db import DB
from test_oracle_learning import series


def _store(db, index, *, asset="BTC", ask=.51, winner="Up"):
    for row in series(index):
        features = row["features"]
        if features["elapsed"] >= 71:
            features["up_asks"] = [[ask, 1000]]
        db.log_market(row["slug"], asset, row["end_ts"], features["elapsed"],
                      row["observed_ms"], row["p_up"], json.dumps(features))
    db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], winner)
    return row["known_ts"]


def test_btc_band_trains_on_btc_and_filters_delayed_price_read_only(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    for i in range(50):
        _store(db, i)
    _store(db, 50)
    _store(db, 51, winner="Down")
    now = _store(db, 52, ask=.60)
    now = _store(db, 53, asset="ETH")
    monkeypatch.setattr(btc_band.oracle_learning, "predict", lambda offset, features, weights, **kw: .5 if not features else .74)
    old = path.read_bytes()
    text = btc_band.report(path, now + 1)
    assert "пригодных рынков: 53 · проверено: 3" in text
    assert "BTC +2: 2/3 исполнений" in text
    assert "без лучшей $-9.00" in text
    assert "цена с комиссией вне 40–<60¢ (1)" in text
    assert "покрыто 3/288 окон" in text and "результат не пересчитывается" in text
    assert "Мало данных" in text and db.state()["paused"] and path.read_bytes() == old


def test_btc_band_does_not_train_on_labels_known_in_signal_second(tmp_path):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    for i in range(51):
        now = _store(db, i)
    signal_second = series(50)[1]["observed_ms"] // 1000
    with db._tx() as conn:
        conn.execute("UPDATE market_log_outcomes SET known_ts=? WHERE slug='btc-49'", (signal_second,))
    text = btc_band.report(path, now)
    assert "пригодных рынков: 51 · проверено: 0" in text and "Мало данных" in text
