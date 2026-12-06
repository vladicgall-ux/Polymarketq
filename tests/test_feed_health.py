import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app.db import DB
from app import feed_health
from test_flow_learning import trade
from app.binance_flow import BinanceFlow


def write(db, now, both=True):
    features = {"up_asks": [[.51, 10]], "down_asks": [[.51, 10]],
                "book_seen_ms": {"up": now * 1000, "down": now * 1000 if both else None}}
    db.log_market("eth-1", "ETH", now + 30, 0, now * 1000, .5, json.dumps(features))


def test_alerts_are_sustained_deduplicated_and_recover_while_paper_paused(tmp_path):
    async def run():
        db = DB(tmp_path / "paper.db", 300)
        db.pause(True)
        flow = BinanceFlow()
        notify = AsyncMock(return_value=True)
        health = feed_health.FeedHealth(db, flow, SimpleNamespace(get=lambda _: "ETH"), notify)
        now = 1_800_000_000
        await health.check(now)
        await health.check(now + 119)
        assert not notify.called
        await health.check(now + 120)
        assert "Binance" in notify.call_args.args[0] and "журнале" in notify.call_args.args[0]
        await health.check(now + 150)
        assert notify.call_count == 1
        write(db, now + 180)
        flow.ingest(trade(1, now + 180), now + 180)
        await health.check(now + 180)
        assert "Восстановлено: поток Binance" in notify.call_args.args[0]
        assert "Восстановлено: запись журнала" in notify.call_args.args[0]
        assert db.state()["paused"] and not db.open_trades()
    asyncio.run(run())


def test_journal_distinguishes_stale_books_and_missing_outcomes(tmp_path):
    db = DB(tmp_path / "paper.db", 300)
    now = 1_800_000_000
    write(db, now, both=False)
    for i in range(3):
        db.log_market(f"old-{i}", "ETH", now - 1000 - i, 0, (now - 1100 - i) * 1000, .5, "{}")
    assert set(feed_health.journal_issues(db, now)) == {"book", "outcomes"}
    db.finalize_market_log("old-0", now - 1000, now, "Up")
    assert set(feed_health.journal_issues(db, now)) == {"book"}
