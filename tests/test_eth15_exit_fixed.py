import sqlite3

import pytest

from app.eth15_exit_fixed import proceeds, report
from app.eth15_wallet import Eth15Wallet
from app.research15 import Research15


def frame(t, depth=100):
    return {"received_ms": t*1000,
            "books": {s: {"stamp_ms": t*1000, "asks": [[.6, 100]], "bids": [[.5, depth]]}
                      for s in ("up", "down")}}


def test_exit_requires_fresh_full_depth_and_charges_expenses():
    payload = {"fee": [0, 1], "first": frame(2400), "after": frame(2405)}
    assert proceeds(payload, "up", 10) == pytest.approx(4.8)
    payload["fee"] = [.05, 1]
    assert 0 < proceeds(payload, "up", 10) < 4.8
    payload["after"] = frame(2405, 5)
    assert proceeds(payload, "up", 10) is None
    payload["after"] = frame(2404)
    assert proceeds(payload, "up", 10) is None


def test_exit_uses_fixed_window_or_holds_without_touching_ledger(tmp_path):
    r = Research15(tmp_path/"main.sqlite3")
    r.setup()
    w = Eth15Wallet(r)
    assert "недоступен" in report(w)
    w.report()
    with sqlite3.connect(w.path) as db:
        db.executemany("INSERT INTO decisions VALUES (?,?,?,?,?,?,?,?)", [
            (1800, 2100000, "открыто", "up", 9., 10., "down", -9.),
            (2700, 3000000, "открыто", "up", 9., 10., "down", -9.),
        ])
    meta = {"source": "test", "fee": [0, 1]}
    r.save("ETH", 1800, 40, meta, frame(2400), frame(2405))
    r.save("ETH", 2700, 56, meta, frame(3360), frame(3365))  # too late
    before = w.path.read_bytes()
    result = report(w)
    assert "выход возможен: 1/2" in result
    assert "удержание $-18.00; с правилом выхода $-13.20; разница $+4.80" in result
    assert w.path.read_bytes() == before
