from app import eth_prices, eth_thresholds, oracle_learning, paper_learning
from app.db import DB
from test_eth_wallet import record


def test_price_report_reconciles_with_threshold_report_and_does_not_write(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    cases = [record(db, i, outcome=True) for i in range(90)]
    now = cases[-1][0]["known_ts"] + 100
    before = path.read_bytes()
    monkeypatch.setattr(oracle_learning, "predict", lambda *args, **kwargs: .60)
    with db._ro() as c:
        windows = list(paper_learning.windows_for(c, "ETH", now))
    checked, fills = eth_prices.compare(windows)
    _, reference = eth_thresholds.compare(windows)
    assert checked == len(reference) == 40
    for threshold, rows in fills.items():
        assert [row[2] for row in rows] == eth_thresholds._metrics(reference, threshold)[1]
    assert all(.54 < price < .60 for _, price, _ in fills[.04])  # Includes the fee and delayed slippage.
    report = eth_prices.report(path, now)
    assert "40–<60¢: 40 вх." in report
    assert "без лучшей" in report and "Ранние / поздние окна:" in report
    assert "Порог +6 п.п.\nНет исполнений." in report
    assert db.state()["paused"] and path.read_bytes() == before


def test_price_bucket_boundaries_and_single_winner():
    rows = [(1, .199, -9), (2, .20, 36), (3, .40, -9), (4, .60, -9), (5, .80, -9)]
    assert [len(g) for g in eth_prices._group(rows)] == [1, 1, 1, 1, 1]
    lines = eth_prices._describe(rows, 5)
    assert "цена 20.00¢ с учётом комиссии." in lines[0]
    assert "без лучшей нет входов" in lines[2]
