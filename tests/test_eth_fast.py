import asyncio
import json
from types import SimpleNamespace

import pytest

from app import eth_fast
from app.db import DB


def test_capture_rejects_old_book_and_does_not_wait_for_better_price(monkeypatch):
    async def go():
        clock = [10.0]

        async def sleep(value):
            clock[0] += value

        monkeypatch.setattr(eth_fast, "time", SimpleNamespace(monotonic=lambda: clock[0]))
        monkeypatch.setattr(eth_fast, "asyncio", SimpleNamespace(sleep=sleep))

        def frame(asset):
            assert asset == "ETH"
            t = clock[0]
            if t < 10.7:
                return {"u": (10.49 if t < 10.54 else 10.53, [(.50, 1000)])}
            if 11 <= t <= 11.25:
                return {"u": (t, [(.85 if t < 11.1 else .50, 1000)])}
            return {"other": (t, [(.50, 1000)])}

        results = await eth_fast.capture(frame, "u", 10, .8, (.05, 1))
        assert results[500]["entry"] == pytest.approx(.51)
        assert results[500]["observed_ms"] == 530
        assert results[1000] == {"status": "price", "observed_ms": 1000}
        assert results[2000] == {"status": "no_quote"}

    asyncio.run(go())


def test_eth_observer_persists_one_signal_and_official_outcome_on_pause(tmp_path, monkeypatch):
    async def go():
        db = DB(tmp_path / "paper.db", 300)
        db.pause(True)

        async def simulation(*args):
            return {500: {"status": "no_quote"}, 1000: {"status": "fill", "shares": 20},
                    2000: {"status": "price"}}

        monkeypatch.setattr(eth_fast, "capture", simulation)
        learner = SimpleNamespace(eth_weights=lambda: (.35, .9, .3, 0))
        runner = eth_fast.EthFast(db, learner, lambda _asset: {})
        end = 2_000_000_000
        for elapsed in (54, 60, 65):
            snap = SimpleNamespace(asset="ETH", slug="eth-a", elapsed=elapsed,
                                   up_token="u", dn_token="d", p_up=.7)
            now = end - 300 + elapsed
            details = {"source": "Chainlink", "open_price": 100, "spot": 100.5,
                       "book_seen_ms": {"up": int(now * 1000) - 25, "down": int(now * 1000) - 25},
                       "up_asks": [(.51, 1000)], "down_asks": [(.51, 1000)]}
            runner.observe(snap, {"fee_schedule": (.05, 1)}, end, now, False, details)
        await asyncio.gather(*runner.tasks)
        assert runner.windows == 1
        db.log_market("eth-a", "ETH", end, 12, 0, .7, "{}")
        db.finalize_market_log("eth-a", end, end + 20, "Up")
        rows = db.eth_fast_rows(0)
        assert len(rows) == 1 and rows[0]["winner"] == "Up"
        assert json.loads(rows[0]["fills"])["500"]["status"] == "no_quote"
        report = eth_fast.report(rows, runner.windows, True)
        assert "Прогресс: 1/50" in report and "нет свежей цены 1" in report
        assert db.state()["paused"] == 1 and db.state()["balance"] == 300 and not db.open_trades()

    asyncio.run(go())
