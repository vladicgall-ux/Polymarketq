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
