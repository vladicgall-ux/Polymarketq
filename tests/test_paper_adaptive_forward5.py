import json
import sqlite3

import pytest

from app import paper_adaptive_forward5 as study


START = study.parse_time("2027-01-01T05:30:00+05:00")


def snapshot(at, age=100):
    return {
        "spot_guard": False, "fee_schedule": [.01, 1], "regime": "calm",
        "sigma_per_sec": .0001, "chart5": {"body1": .5},
        "up_asks": [[.53, 100]], "down_asks": [[.48, 100]],
        "bid_snapshot": {"up": [at-age, [[.52, 100]]], "down": [at-age, [[.47, 100]]]},
        "book_seen_ms": {"up": at-age, "down": at-age},
    }


@pytest.fixture
def journal():
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE market_log(asset,slug,end_ts,bucket,observed_ms,p_up,snapshot);
            CREATE TABLE timing_entries(slug,asset,end_ts,entry_sec,side,threshold_sec,variant);
            CREATE TABLE market_log_outcomes(slug,end_ts,known_ts,winner);
        """)
        yield db


def window(db, epoch, later_probability=.65, quote_age=100, winner="Up"):
    end = (epoch + study.SPAN) // 1000
    slug = f"eth-updown-5m-{epoch//1000}"
    for sec in (65, 70, 75):
        time = epoch + sec * 1000
        db.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                   ("ETH", slug, end, sec//5, time, .65 if sec==65 else later_probability,
                    json.dumps(snapshot(time, quote_age if sec==70 else 100))))
    db.execute("INSERT INTO timing_entries VALUES(?,?,?,?,?,?,?)",
               (slug, "ETH", end, 62., "Up", 60, "standard"))
    db.execute("INSERT INTO market_log_outcomes VALUES(?,?,?,?)", (slug, end, end+35, winner))


def test_frozen_policy_uses_observed_delay_and_free_balance(journal):
    window(journal, START)
    window(journal, START + study.SPAN)
    end = START + 2 * study.SPAN
    report = study.run(journal, START, end, end + 40_000, ledger=True)
    a = report["portfolios"][0]
    assert a["fills_closed"] == 2
    first, second = a["trades"]
    assert first["stake"] == 3.
    assert first["fill_ms"] - first["decision_ms"] == 5000
    assert first["known_ms"] <= second["decision_ms"]
    assert second["stake"] == pytest.approx(.01 * first["balance"])
    assert report["portfolios"][-1]["trades"][0]["fill_ms"] - first["decision_ms"] == 10000


def test_stale_first_frame_is_not_replaced_by_next_frame(journal):
    window(journal, START, quote_age=3000)
    end = START + study.SPAN
    report = study.run(journal, START, end, end + 40_000)
    assert report["portfolios"][0]["skips"] == {"execution_book_source_fee": 1}
    assert report["portfolios"][-1]["fills_closed"] == 1


def test_after_delay_probability_must_cover_all_in_price(journal):
    window(journal, START, later_probability=.56)
    end = START + study.SPAN
    report = study.run(journal, START, end, end + 40_000)
    assert report["portfolios"][0]["skips"] == {"probability": 1}
    assert report["portfolios"][3]["fills_closed"] == 1


def test_no_future_settlement_and_no_backfill(journal):
    window(journal, START - study.SPAN)
    window(journal, START)
    end = START + study.SPAN
    assert study.run(journal, START, end, START)["status"] == "no_forward_data"
    before = study.run(journal, START, end, end+35_000)["portfolios"][0]
    assert before["open"] == 1 and before["fills_closed"] == 0
    after = study.run(journal, START, end, end+36_000)["portfolios"][0]
    assert after["open"] == 0 and after["fills_closed"] == 1


def test_rotation_only_uses_results_known_before_window():
    shadow = {route: [] for route in study.ROUTES}
    shadow["BTC", "minute"] = [(START+i, 1.) for i in range(6)]
    assert study.choose(START, shadow) == study.BASE
    assert study.choose(START+10, shadow) == ("BTC", "minute")


def test_reportall_worker_adds_one_new_section(journal, monkeypatch, capsys):
    import sys
    from types import SimpleNamespace

    from app import report_worker, reportall

    window(journal, START)
    end = START + study.SPAN

    # Inject the synthetic DB at the new renderer's open, while exercising the
    # real report worker and collector with deterministic legacy section bodies.
    class BorrowedDB:
        def __getattr__(self, name):
            return getattr(journal, name)

        def close(self):
            pass

    real_sqlite = study.sqlite3
    opens = []

    def connect(database, **kwargs):
        opens.append((database, kwargs))
        return BorrowedDB()

    monkeypatch.setattr(study, "sqlite3", SimpleNamespace(
        connect=connect, OperationalError=real_sqlite.OperationalError,
        SQLITE_BUSY=real_sqlite.SQLITE_BUSY, SQLITE_LOCKED=real_sqlite.SQLITE_LOCKED,
        SQLITE_INTERRUPT=real_sqlite.SQLITE_INTERRUPT,
    ))
    monkeypatch.setattr(report_worker.os, "nice", lambda value: None, raising=False)
    monkeypatch.setattr(reportall, "REPORTS", (("old", SimpleNamespace(report=lambda *_: "old body")),))
    for module in (reportall.filtered_forward, reportall.regime_forward5, reportall.cross_asset_adaptive5):
        monkeypatch.setattr(module, "report", lambda *_: "legacy")
    monkeypatch.setattr(sys, "argv", ["app.report_worker", "snapshot.sqlite3", str((START-1000)//1000)])
    report_worker.main()
    previous = json.loads(capsys.readouterr().out)
    assert not opens
    sys.argv[-1] = str((end+36_000)//1000)
    report_worker.main()
    current = json.loads(capsys.readouterr().out)
    assert current[:-1] == previous
    name, text = current[-1]
    assert name == "paper_adaptive_forward5"
    assert "покрытие BTC 0/2, ETH 1/2" in text
    assert "входов 1" in text and "побед 1/1" in text and "без лучшей" in text
    assert "P/L $" in text
    assert opens[0][0].endswith("?mode=ro")
    assert opens[0][1]["isolation_level"] is None
