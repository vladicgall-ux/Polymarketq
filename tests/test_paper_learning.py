import asyncio
import json

import pytest

from app.db import DB
from app import paper_learning as learn


def reading(index, *, elapsed=100, known=None, winner="Up"):
    end = 1_800_000_000 + (index + 1) * 300
    observed = (end - 300 + elapsed) * 1000
    return {
        "slug": f"btc-{index:03}", "end_ts": end, "observed_ms": observed,
        "known_ts": known if known is not None else end + 20,
        "winner": winner, "p_up": .82,
        "features": {"elapsed": elapsed, "spot_guard": False, "fee_schedule": [0.05, 1],
                     "up_asks": [[.51, 1000]], "down_asks": [[.51, 1000]],
                     "book_seen_ms": {"up": observed - 100, "down": observed - 100}},
    }


def test_training_can_fall_back_to_market_or_learn_model_weight():
    assert learn.fit([(.6, .9, False)] * 49) is None
    assert learn.fit([(.6, .9, False)] * 50) == 0
    assert learn.fit([(.6, .9, True)] * 50) == 1
    assert learn.fit([(.7, .7, True)] * 50) == 0


def test_less_than_two_fresh_sides_excludes_snapshot():
    bad = reading(0)
    bad["features"]["book_seen_ms"]["down"] -= 3000
    good = reading(0, elapsed=105)
    assert learn.matched([bad]) is None
    i, row, market = learn.matched([bad, good])
    assert i == 1 and row is good and market == pytest.approx(.50)


def test_late_labels_and_current_outcome_are_never_seen_by_their_prediction(monkeypatch):
    cases = [[reading(i)] for i in range(90)]
    # The first label is recorded in the same whole second as market 51's snapshot.
    cases[0][0]["known_ts"] = cases[50][0]["observed_ms"] // 1000
    calls = []

    def spy(training):
        calls.append(tuple(training))
        return 0.0 if len(training) >= 50 else None

    monkeypatch.setattr(learn, "fit", spy)
    report = learn.evaluate(cases, cases[-1][0]["end_ts"] + 100)
    assert len(calls[50]) == 49 and len(calls[51]) == 51
    assert report["checks"] == 39
    previous = calls[51]
    cases[51][0]["winner"] = "Down"
    calls.clear()
    learn.evaluate(cases, cases[-1][0]["end_ts"] + 100)
    assert calls[51] == previous
    assert calls[52][-1][-1] is False   # available for the next window, not for itself


def test_read_only_report_and_delayed_comparison(tmp_path):
    path = tmp_path / "paper.sqlite3"
    db = DB(path, 300)
    db.pause(True)
    for i in range(85):
        for elapsed in (100, 106, 112):
            r = reading(i, elapsed=elapsed)
            db.log_market(r["slug"], "BTC", r["end_ts"], elapsed, r["observed_ms"],
                          r["p_up"], json.dumps(r["features"]))
        db.finalize_market_log(r["slug"], r["end_ts"], r["known_ts"], r["winner"])
    before = path.read_bytes()
    text = learn.summarize(path, r["end_ts"] + 100, ["BTC", "ETH"])
    assert "BTC · годных рынков 85 · обучение 85 · проверка 35" in text
    assert "ETH · годных рынков 0" in text
    assert "5 с/+1¢: 35 входов" in text
    assert "Рынок + обучение" in text
    assert path.read_bytes() == before and db.state()["balance"] == 300 and db.state()["paused"] == 1


def test_background_refresh_runs_without_telegram_command(monkeypatch):
    async def go():
        learner = learn.PaperLearner("unused", None)
        assert "первый расчёт" in learner.report()
        updated = asyncio.Event()
        sequence = iter([(1000, "первая проверка"), (2000, "вторая проверка")])
        loop = asyncio.get_running_loop()

        def refresh():
            result = next(sequence)
            if result[0] == 2000:
                loop.call_soon_threadsafe(updated.set)
            return result

        learner.refresh = refresh
        task = asyncio.create_task(learner.run())
        try:
            async with asyncio.timeout(1):
                await updated.wait()
                while not learner.latest or learner.latest[0] != 2000:
                    await asyncio.sleep(.001)
            assert "вторая проверка" in learner.report()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(learn, "INTERVAL", .02)
    asyncio.run(go())
