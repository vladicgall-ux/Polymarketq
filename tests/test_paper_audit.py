import json
import subprocess
import sys

from app.db import DB
from app.edge import replay_outcome
from test_edge import reading


def test_audit_replay_reports_the_first_reason_without_waiting_for_better_quote():
    signal = reading(1, elapsed=100)
    stale = reading(1, elapsed=106)
    stale["features"]["book_seen_ms"]["up"] -= 5000
    assert replay_outcome([signal, stale, reading(1, elapsed=107)], 0, "up", .8, 5, .02,
                          strict=True) == (None, "нет свежего стакана после задержки")
    no_fee = reading(1, elapsed=106)
    no_fee["features"]["fee_schedule"] = None
    assert replay_outcome([signal, no_fee], 0, "up", .8, 5, .02,
                          strict=True) == (None, "нет известной комиссии")
    expensive = reading(1, elapsed=106, ask=.78)
    assert replay_outcome([signal, expensive], 0, "up", .8, 5, .02,
                          strict=True) == (None, "эдж после расходов ниже порога")


def test_audit_cli_reports_misses_and_matches_slugs_without_writing(tmp_path):
    path = tmp_path / "journal copy.sqlite3"
    db = DB(path, 300)
    db.pause(True)
    for i in range(100):
        elapsed = (100, 106, 111) if i % 4 == 0 else (100, 106) if i % 4 == 1 else (
            (100, 111) if i % 4 == 2 else (100,))
        for sec in elapsed:
            row = reading(i, elapsed=sec, ask=.5 if sec != 106 else .55)
            # For "10 s only", the first snapshot after 5 s has no fresh ask.
            if i % 4 == 2 and sec == 100:
                stale = reading(i, elapsed=106)
                stale["features"]["book_seen_ms"]["up"] = None
                db.log_market(stale["slug"], "ETH", stale["end_ts"], 106, stale["observed_ms"],
                              stale["p_up"], json.dumps(stale["features"]))
            db.log_market(row["slug"], "ETH", row["end_ts"], sec, row["observed_ms"], row["p_up"],
                          json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], "Up")
    before = path.read_bytes()
    proc = subprocess.run([sys.executable, "-m", "app.paper_audit", "--db", str(path),
                           "--now", str(row["end_ts"] + 500)], check=True,
                          capture_output=True, text=True)
    assert "строгих сигналов: 40" in proc.stdout
    assert "нет снимка в срок: 10" in proc.stdout
    assert "нет свежего стакана после задержки: 10" in proc.stdout
    assert "Оба сценария исполнились: 10 общих рынков (только 5 с: 10; только 10 с: 10)" in proc.stdout
    assert proc.stdout.count("на общих рынках: 10 входов") == 2
    assert path.read_bytes() == before and db.state()["balance"] == 300 and db.state()["paused"]
