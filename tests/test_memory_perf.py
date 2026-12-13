"""Bounded replay must preserve the original prices, outcomes and timing."""
import asyncio
from contextlib import closing
import json
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, edge, health, oracle_learning, unified15
from app.bot import TelegramUI
from app.db import DB
from app.eth15_wallet import Eth15Wallet
from app.eth_wallet import EthWallet
from app.research15 import Research15
from app.runtime import Runtime
from app.settings import Settings
from test_oracle_learning import observation


def test_replay_does_not_skip_unusable_first_quote():
    rows = [observation(0, t) for t in (58, 60, 62, 65, 66, 70, 71)]
    rows[3]["features"]["book_seen_ms"]["up"] -= 3000
    compact = edge.replay_window(rows, 1)
    assert compact == [rows[1], rows[3], rows[5]]
    for scenario in edge.EDGE_SCENARIOS:
        assert edge.replay_outcome(compact, 0, "up", .8, *scenario) == edge.replay_outcome(
            rows, 1, "up", .8, *scenario)


def test_streamed_edge_matches_whole_windows(tmp_path):
    db = DB(tmp_path/"data", 300)
    with db._tx() as conn:
        for i in range(90):
            for t in (55, 60, 65, 72, 90, 101):
                v = observation(i, t, sign=1 if i%2 else -1)
                conn.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                             (v["slug"], "BTC", v["end_ts"], t, v["observed_ms"], v["p_up"],
                              json.dumps(v["features"])))
            conn.execute("INSERT INTO market_log_outcomes(slug,end_ts,known_ts,winner) VALUES(?,?,?,?)",
                         (v["slug"], v["end_ts"], v["known_ts"], v["winner"]))
    with db._ro() as conn:
        journal = edge.load_windows(conn, v["known_ts"]+1, "BTC")
        assert len(journal) == 90
        assert all("snapshot" not in row for row in next(iter(journal)))
        assert edge.evaluate(journal) == edge.evaluate(list(journal))


def test_training_sets_match_reference_on_delayed_outcomes_and_ties():
    samples = []
    for i in range(160):
        start = i*900
        known = start + (9000 if i%11 == 0 else 1800 if i%3 == 0 else 900)
        samples.append((start, known, "up" if i%2 else "down", (start+300)*1000, .45, (1.,i), {}))
    for row, training in unified15.training_sets(reversed(samples)):
        earlier = sorted((s for s in samples if s[0]<row[0] and (s[1]+1)*1000<=row[3]),
                         key=lambda r:(r[1],r[0]))[-oracle_learning.TRAIN_LIMIT:]
        assert training == [(oracle_learning.market_logit(s[4]), s[5], s[2]=="up") for s in earlier]


def test_forecast_stops_at_last_120_valid_rows(tmp_path, monkeypatch):
    c = Research15(tmp_path/"unused")
    c.setup()
    start = 900*200
    def frame(t, valid=True):
        return {"received_ms":t*1000,"books":{s:{"stamp_ms":t*1000, "asks":[[.4,100]] if valid else []}
                                               for s in ("up","down")}}
    with closing(c.connect()) as db, db:
        for i in range(1,151):
            old = start-i*900
            db.execute("INSERT INTO markets VALUES(?,?,?,?,?,?)",
                       ("ETH",old,"test","up" if i%2 else "down",old+901,0))
            payload = {"first":frame(old+300, i!=3),"fee":[.05,1]}
            raw = json.dumps(payload) if i<=121 else "must not decode this old record"
            db.execute("INSERT INTO snapshots VALUES(?,?,?,?,?,?)",
                       ("ETH",old,5,(old+300)*1000,0,raw))
        seen = []
        monkeypatch.setattr(oracle_learning, "fit", lambda rows:seen.extend(rows))
        Eth15Wallet.forecast(db,start,(start+300)*1000,True,
                             current={"first":frame(start+300),"fee":[.05,1]})
        assert [x[-1] for x in seen] == [bool(i%2) for i in range(121,0,-1) if i!=3]


def test_idle_wallet_does_not_acquire_write_lock(tmp_path, monkeypatch):
    db = DB(tmp_path/"data",300)
    w = EthWallet(db)
    with db._tx() as c:
        c.execute("INSERT INTO eth_wallet VALUES(1,0,1,'[]',300)")
    monkeypatch.setattr(db, "_tx", lambda:pytest.fail("idle writer lock"))
    w.tick(1801)


def test_memory_status_is_optional_and_distinguishes_cgroup(tmp_path):
    assert "unavailable" in health.memory_summary(tmp_path,tmp_path)
    (tmp_path/"status").write_text("VmRSS: 2048 kB\nVmHWM: 4096 kB\n")
    (tmp_path/"memory.current").write_text("8388608")
    (tmp_path/"memory.max").write_text("67108864")
    (tmp_path/"memory.events").write_text("oom 4\noom_kill 2\n")
    assert health.memory_summary(tmp_path,tmp_path) == (
        "RSS=2.0MiB peak=4.0MiB cgroup=8.0MiB/64.0MiB oom=4 oom_kill=2")


def test_report_lock_survives_cancellation_and_status_works(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path/"data",300)
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.health = SimpleNamespace(latest="RSS=32MiB")
        ui.research15 = Research15(db.path)
        callbacks = {h.callback.__name__: h.callback for h in ui.dp.message.handlers}
        started, release = asyncio.Event(), Event()
        loop = asyncio.get_running_loop()
        def slow(*args):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return "finished"
        monkeypatch.setattr(edge,"report",slow)
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            task = asyncio.create_task(callbacks["edge_report"](msg))
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await callbacks["paper15model_report"](msg)
            assert "уже рассчитывается" in msg.answer.call_args.args[0]
            await callbacks["status"](msg)
            assert "RSS=32MiB" in msg.answer.call_args.args[0]
            active = ui._active_report
            release.set()
            await active
            assert not ui._thresholds_running
            assert await ui._history_report(lambda:"ok") == "ok"
        finally:
            release.set()
            await ui.bot.session.close()
    asyncio.run(run())
