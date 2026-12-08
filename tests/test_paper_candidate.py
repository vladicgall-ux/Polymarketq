import json


from app import paper_candidate as lab
from app.db import DB
from test_oracle_learning import observation


def make_window(opens, winner="Up"):
    rows = []
    for elapsed, ask in ((75, .48), (120, .49), (126, .49)):
        row = observation(0, elapsed)
        stamp = (opens + elapsed) * 1000
        row.update(slug=f"btc-{opens}", end_ts=opens+300, known_ts=opens+320,
                   observed_ms=stamp, winner=winner)
        f = row["features"]
        f.update(up_asks=[[ask, 1000]], down_asks=[[1-ask, 1000]],
                 book_seen_ms={"up": stamp-100, "down": stamp-100})
        rows.append(row)
    return rows


def test_snapshot_uses_past_market_move_only():
    w = make_window(lab.FORWARD)
    i, off, x, p = lab.snapshot(w)
    assert i == 1 and p == .49 and x[2] > 0
    changed = w[2]["features"]
    changed["up_asks"] = [[.9, 1000]]
    assert lab.snapshot(w)[1:] == (off, x, p)
    assert lab.snapshot(w[1:]) is None


def test_training_excludes_unknown_and_post_cutoff_and_uses_both_outcomes():
    cut = lab.FORWARD
    late = make_window(cut - 600)
    for row in late:
        row["known_ts"] = cut
    data = list(lab.samples([make_window(cut-1200), make_window(cut-900, "Down"),
                             late, make_window(cut), make_window(cut)]))
    assert len(data) == 4
    train = lab.training(data, cut-3600, cut)
    assert [s[-1] for s in train] == [1, 0]


def test_execution_rechecks_delayed_fresh_book_and_cost():
    w = make_window(lab.FORWARD)
    ok, profit = lab.execution(w, 1, .70, 1)
    assert ok and profit > 0
    assert lab.execution(w, 1, .70, 0) == (True, -lab.STAKE)
    assert lab.execution(w, 1, .55, 1) == (True, None)
    w[2]["features"]["book_seen_ms"]["up"] -= 3000
    assert lab.execution(w, 1, .70, 1) == (True, None)


def test_gate_rejects_one_outlier_and_requires_improvement():
    pairs = [(hour, .8, .6, 1) for hour in range(10) for _ in range(3)]
    assert lab.passes({"pairs": pairs, "fills": [1.] * 30})
    assert not lab.passes({"pairs": pairs, "fills": [50.] + [-1.] * 29})
    assert not lab.passes({"pairs": pairs, "fills": [1.] * 29})


def test_real_report_reads_history_and_future_without_writing(tmp_path):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    # Training before 07.12 local, followed by one historical and one fresh check.
    end = (lab.FORWARD + lab.config.DAY_UTC_OFFSET * 3600) // 86400 * 86400 - lab.config.DAY_UTC_OFFSET * 3600
    split = end - 86400
    opens = [split - 300 * i for i in range(2, 53)] + [split+300, lab.FORWARD]
    for j, t in enumerate(opens):
        w = make_window(t, "Up" if j % 2 else "Down")
        for i, row in enumerate(w):
            db.log_market(row["slug"], "BTC", row["end_ts"], i, row["observed_ms"],
                          row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
    before = path.read_bytes()
    result = lab.report(path, lab.FORWARD+3600)
    assert "Обучение 51 · проверка 1 общих окон" in result
    assert "Обучение 52 · проверка 1 общих окон" in result
    assert result.count("подтверждения нет") == 2
    assert before == path.read_bytes() and db.state()["paused"]
