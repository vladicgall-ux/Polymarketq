from copy import deepcopy
from unittest.mock import patch

from app.db import DB
from app.edge import evaluate, replay, report


def reading(index, *, elapsed=80, p=.8, ask=.5, known=None, winner="Up"):
    end = 1_800_000_000 + (index + 1) * 300
    observed = (end - 300 + elapsed) * 1000
    return {
        "slug": f"btc-{index:03}", "end_ts": end, "observed_ms": observed,
        "known_ts": known if known is not None else end + 20,
        "winner": winner, "p_up": p,
        "features": {"elapsed": elapsed, "spot_guard": False, "fee_schedule": [0.05, 1],
                     "up_asks": [[ask, 1000]], "down_asks": [[.95, 1000]], "event_ms": 55,
                     "book_seen_ms": {"up": observed - 200, "down": observed - 200}},
    }


def test_replay_does_not_skip_the_first_eligible_but_adverse_snapshot():
    window = [reading(1, elapsed=80), reading(1, elapsed=86, ask=.85), reading(1, elapsed=88)]
    assert replay(window, 0, "up", .8, 0, 0) > 0
    assert replay(window, 0, "up", .8, 5, .01) is None


def test_replay_rejects_stale_books_and_unknown_market_fees():
    window = [reading(1), reading(1, elapsed=86)]
    window[1]["features"]["book_seen_ms"]["up"] -= 5000
    assert replay(window, 0, "up", .8, 5, .01) is None
    window[1] = reading(1, elapsed=86)
    window[1]["features"]["fee_schedule"] = None
    assert replay(window, 0, "up", .8, 5, .01) is None


def test_evaluate_keeps_test_outcomes_out_of_fit_and_trains_only_on_known_outcomes():
    windows = [[reading(i), reading(i, elapsed=86), reading(i, elapsed=92)] for i in range(100)]
    cutoff = windows[60][0]["end_ts"] - 300
    for row in windows[10]:
        row["known_ts"] = cutoff
    modified = deepcopy(windows)
    for window in modified[60:]:
        for row in window:
            row["winner"] = "Down"
    with patch("app.edge.fit", wraps=__import__("app.edge", fromlist=["fit"]).fit) as fit_mock:
        good, bad = evaluate(windows), evaluate(modified)
        seen = [c.args[0] for c in fit_mock.call_args_list]
    assert len(seen[0]) == 58  # final training market also settles after the next one opens
    assert seen[0] == seen[1]
    assert good["signals"] == bad["signals"] == 40
    assert all(r[-1] > 0 for r in good["scores"][(10, .02)])
    assert all(r[-1] == -10 for r in bad["scores"][(10, .02)])


def test_edge_report_uses_read_only_journal_and_separates_assets(tmp_path):
    import json
    path = tmp_path / "edge.db"
    db = DB(path, 622)
    for i in range(100):
        for elapsed in (80, 86, 92):
            row = reading(i, elapsed=elapsed)
            db.log_market(row["slug"], "BTC", row["end_ts"], elapsed, row["observed_ms"],
                          row["p_up"], json.dumps(row["features"]))
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], "Up")
    result = report(path, row["end_ts"] + 500, ("BTC", "ETH"))
    assert "BTC" in result and "ETH" in result
    assert "10 с / +2¢: 40/40" in result and "проверка 0/30" in result
    assert result.index("Основной: 5 с / +2¢") < result.index("Оптимистичный: 0 с / +0¢")
    assert "95% ДИ ROI" in result
    assert result.splitlines()[-1].startswith("ВЕРДИКТ: BTC: данных мало (40 из 1000)")

    assert db.state()["balance"] == 622


def test_strict_tactic_skips_weak_signal_then_takes_a_later_qualifying_one():
    windows = [[reading(i, elapsed=100)] for i in range(60)]
    for i in range(60, 100):
        windows.append([reading(i, elapsed=95, p=.57, ask=.38),
                        reading(i, elapsed=100, p=.80), reading(i, elapsed=106, p=.80)])
    result = evaluate(windows)
    assert result["signals"] == result["strict_signals"] == 40
    baseline = result["scores"][(0, 0)]
    strict = result["strict_scores"][(0, 0)]
    assert len(baseline) == len(strict) == 40
    assert baseline[0][-1] > strict[0][-1] > 0  # Different entry, not a claim of superiority.
    assert len(result["strict_scores"][(5, .01)]) == 40


def test_strict_tactic_needs_both_probabilities_and_does_not_fill_after_window():
    from app.edge import select_signal

    assert select_signal(reading(0, elapsed=100, p=.57, ask=.38), lambda _: .80, strict=True) is None
    assert select_signal(reading(0, elapsed=100, p=.80), lambda _: .57, strict=True) is None
    assert select_signal(reading(0, elapsed=89), lambda p: p, strict=True) is None
    costly = reading(0, elapsed=100, p=.70, ask=.61)
    assert select_signal(costly, lambda p: p) is not None
    assert select_signal(costly, lambda p: p, strict=True) is None
    window = [reading(1, elapsed=208), reading(1, elapsed=214)]
    assert select_signal(window[0], lambda p: p, strict=True)
    assert replay(window, 0, "up", .8, 5, .01, strict=True) is None


def test_primary_edge_scenario_includes_two_cents_and_uses_unique_markets():
    from app.edge import PRIMARY_SCENARIO, market_records, roi_interval, edge_verdict

    assert PRIMARY_SCENARIO == (5, .02)
    windows = [[reading(i), reading(i, elapsed=86)] for i in range(100)]
    result = evaluate(windows)
    conservative = result["scores"][PRIMARY_SCENARIO]
    lighter = result["scores"][(5, .01)]
    assert len(conservative) == 40 and len(market_records(conservative * 2)) == 40
    assert conservative[0][-1] < lighter[0][-1]
    assert roi_interval(conservative) == roi_interval(conservative * 2)
    assert edge_verdict(conservative * 2, roi_interval(conservative)) == "данных мало (40 из 1000), вывода нет"


def test_bootstrap_seed_and_verdict_cases():
    from app.edge import MAX_WINDOWS, edge_verdict, roi_interval
    import pytest

    good = [(i, f"x{i}", 1.0) for i in range(1000)]
    assert MAX_WINDOWS - MAX_WINDOWS * 3 // 5 >= 1000
    assert roi_interval([]) is None
    assert roi_interval(good) == pytest.approx((.1, .1))
    assert edge_verdict(good, roi_interval(good)) == "эдж подтверждён на задержке 5 с"
    mixed = [(i, f"x{i}", 1.0 if i % 2 else -1.0) for i in range(1000)]
    interval = roi_interval(mixed)
    assert interval == roi_interval(mixed)
    assert interval[0] < 0 < interval[1]
    assert edge_verdict(mixed, interval) == "эдж не подтверждён"
    assert edge_verdict(mixed, (0.0, .1)) == "эдж не подтверждён"
