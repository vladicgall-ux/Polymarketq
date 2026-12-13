from app.eth15_wallet import Eth15Wallet
from app.research15 import Research15
from app import unified15 as u
from contextlib import closing


def frame(t):
    return {"received_ms":t*1000,"books":{s:{"stamp_ms":t*1000,"asks":[[.4,100]]} for s in ("up","down")},
            "reference_spot":{"ts":t,"price":100+(t%900)/10000}}


def test_wallet_start_no_backfill_settle_once(tmp_path, monkeypatch):
    research=Research15(tmp_path/"main.sqlite3")
    research.setup()
    w=Eth15Wallet(research)
    assert "остановлен" in w.report()
    w.toggle(True,now=1801)
    meta={"fee":[0,1],"source":"test"}
    monkeypatch.setattr(u.lr,"fit",lambda rows:(0.,0.))
    monkeypatch.setattr(u.lr,"predict",lambda *a:.8)
    for start in (1800,2700,3600):
        for t in range(start,start+360,60):
            first,after=frame(t),frame(t+5)
            research.save("ETH",start,t//60,meta,first,after)
            w.observe(w.prepare("ETH",start,first,meta["fee"]),first["received_ms"],first,after,meta["fee"])
    with closing(w.connect()) as db:
        rows=db.execute("SELECT start,side,stake FROM decisions ORDER BY start").fetchall()
        assert rows==[(2700,"up",9.),(3600,None,None)]
    research.update_result("ETH",2700,"up",3601)
    w.settle()
    report=w.report()
    assert "закрыто 1" in report and "побед 1" in report
    w.settle()
    assert w.report()==report
    w.toggle(False)
    assert "остановлен" in w.report()
    assert not (tmp_path/"main.sqlite3").exists()


def test_audit_replays_closed_fill_without_mutating_wallet(tmp_path, monkeypatch):
    research = Research15(tmp_path/"main.sqlite3")
    research.setup()
    w = Eth15Wallet(research)
    assert "ещё не записаны" in w.audit()
    assert not w.path.exists()
    w.toggle(True, now=1)
    assert "закрытых сделок пока нет" in w.audit()
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0., 0.))
    monkeypatch.setattr(u.lr, "predict", lambda *a: .2)
    start = 1800
    for t in range(start, start+360, 60):
        first, after = frame(t), frame(t+5)
        research.save("ETH", start, t//60, {"fee":[0,1],"source":"test"}, first, after)
        w.observe(w.prepare("ETH", start, first, [0,1]), first["received_ms"], first, after, [0,1])
    research.update_result("ETH", start, "up", start+901)
    w.settle()
    before = w.report()
    audit = w.audit()
    assert "DOWN · цена 42.0% · исход UP · $-9.00" in audit
    assert "модель 80.0% / стакан 50.0% · запас +38.0 п.п." in audit
    assert "Brier на совпавших исполнениях (1/1): модель 0.6400, стакан 0.2500" in audit
    assert w.report() == before
    with closing(research.connect()) as db, db:
        db.execute("DELETE FROM snapshots WHERE asset='ETH' AND start=?", (start,))
    audit = w.audit()
    assert "DOWN · цена 42.0% · исход UP · $-9.00 · прогноз +0 мс, вход +5000 мс" in audit
    assert "модель 80.0%" in audit
    # Legacy trades still have to fall back to replay when no prediction was saved.
    with closing(w.connect()) as db, db:
        db.execute("DELETE FROM forecasts")
    audit = w.audit()
    assert "прогноз не восстановлен" in audit
    assert "Brier" not in audit
    assert "закрыто 1" in w.report()


def test_wallet_does_not_execute_earlier_snapshot_on_a_new_observation(tmp_path, monkeypatch):
    research = Research15(tmp_path/"main.sqlite3")
    research.setup()
    w = Eth15Wallet(research)
    w.toggle(True, now=1)
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0., 0.))
    monkeypatch.setattr(u.lr, "predict", lambda *a: .8)
    start = 1800
    meta = {"fee": [0, 1], "source": "test"}
    # A previous collection recorded both quotes but never called wallet.observe.
    for t in range(start, start+360, 60):
        research.save("ETH", start, t//60, meta, frame(t), frame(t+5))
    # A later observation in the decision minute must not fill at the earlier prices.
    later = frame(2130)
    research.save("ETH", start, 999, meta, later, None)
    w.observe(w.prepare("ETH", start, later, meta["fee"]), later["received_ms"], later, None, meta["fee"])
    with closing(w.connect()) as db:
        assert db.execute("SELECT side,reason FROM decisions").fetchall() == [(None, "нет пригодного снимка")]
        assert db.execute("SELECT cash FROM state").fetchone() == (300.,)


def test_forecast_does_not_decode_previous_frames_after_decision_minute(tmp_path, monkeypatch):
    import json
    from app import eth15_wallet

    research = Research15(tmp_path/"main.sqlite3")
    research.setup()
    meta = {"fee": [0, 1], "source": "test"}
    for start in (1800, 3600):
        for t in range(start, start+900, 60):
            research.save("ETH", start, t//60, meta, frame(t), frame(t+5))
    research.update_result("ETH", 1800, "up", 2701)
    decode = json.loads
    seen = []
    def record(raw):
        payload = decode(raw)
        seen.append(payload["first"]["received_ms"])
        return payload
    monkeypatch.setattr(eth15_wallet.json, "loads", record)
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0.,0.) if len(rows) == 1 else None)
    monkeypatch.setattr(u.lr, "predict", lambda *a: .8)
    with closing(research.connect()) as src:
        result = Eth15Wallet.forecast(src, 3600, 3900000, exact=True)
    assert result is not None and result[1] == .8
    assert [t for t in seen if t < 2700000] == [t*1000 for t in range(1800,2160,60)]


def test_paper_start_collect_delay_and_settle_via_wallet_report(tmp_path, monkeypatch):
    import asyncio
    import time
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    import pytest
    from app import config, research15 as r15
    from app.bot import TelegramUI
    from app.db import DB
    from app.runtime import Runtime
    from app.settings import Settings

    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        main_path = tmp_path / "main.sqlite3"
        main = DB(main_path, 300)
        main.pause(True)
        baseline = main_path.read_bytes()
        ui = TelegramUI(main, Settings(main), Runtime())
        research = Research15(main.path, enabled=True)
        research.setup()
        research.wallet = w = Eth15Wallet(research)
        ui.research15 = research
        handler = next(h.callback for h in ui.dp.message.handlers
                       if h.callback.__name__ == "eth15_wallet_report")
        msg = SimpleNamespace(answer=AsyncMock())
        meta = {"fee": [.05, 1], "source": "test", "closed": False}

        async def sample_at(start, delayed_up_offset):
            for early in range(start, start + 300, 60):
                research.save("ETH", start, early // 60, meta, frame(early), frame(early + 6))
            t = start + 300
            first, after = frame(t), frame(t + 6)
            after["books"]["up"]["stamp_ms"] = t * 1000 + delayed_up_offset
            research.frame = AsyncMock(side_effect=[first, after])
            monkeypatch.setattr(r15, "time", SimpleNamespace(time=lambda: t))
            await research.sample(None, "ETH", t)

        try:
            # Freeze only the synthetic start time and model; keep fee/depth,
            # collector, wallet SQLite and report routing on their real paths.
            import app.eth15_wallet as wallet_module
            monkeypatch.setattr(wallet_module, "time", SimpleNamespace(time=lambda: 1))
            monkeypatch.setattr(r15.asyncio, "sleep", AsyncMock())
            monkeypatch.setattr(u.lr, "fit", lambda rows: (0., 0.))
            monkeypatch.setattr(u.lr, "predict", lambda *a: .8)
            research.get_meta = AsyncMock(return_value=meta)
            await handler(msg, SimpleNamespace(command="eth15_start"))
            assert "включён" in msg.answer.call_args.args[0]
            monkeypatch.setattr(wallet_module, "time", time)

            # The second UP quote is fresh by age, but before the five-second mark.
            await sample_at(1800, 4999)
            # Same elapsed time; both exchange timestamps now satisfy the delay.
            await sample_at(2700, 5000)
            with closing(w.connect()) as db:
                rows = db.execute("SELECT start,side,reason,stake,qty FROM decisions ORDER BY start").fetchall()
                assert rows[0] == (1800, None, "нет свежих стаканов через 5–12 с", None, None)
                assert rows[1][:4] == (2700, "up", "открыто", 9.)
                qty = rows[1][4]
                assert qty < 9 / .42  # per-market commission in addition to the +2¢
                assert db.execute("SELECT cash FROM state").fetchone()[0] == 291.
            research.update_result("ETH", 2700, "up", 3601)
            w.settle()
            w.settle()
            with closing(w.connect()) as db:
                assert db.execute("SELECT cash FROM state").fetchone()[0] == pytest.approx(291. + qty)
            await handler(msg, SimpleNamespace(command="eth15"))
            assert "закрыто 1 · побед 1" in msg.answer.call_args.args[0]
            assert main_path.read_bytes() == baseline
            assert main.state()["paused"]
        finally:
            await ui.bot.session.close()

    asyncio.run(run())


def test_forecast_uses_only_labels_known_one_second_before_exact_frame(tmp_path, monkeypatch):
    research = Research15(tmp_path / "main.sqlite3")
    research.setup()
    meta = {"fee": [0, 1], "source": "test"}
    current = 5400
    decision = current + 300.5
    for start in (1800, 2700, 3600, 4500, current):
        # The last millisecond before +360 s must not lose
        # a historical window whose first usable decision just fits.
        final = decision if start == current else start + 359.999
        for t in (start, start + 60, start + 120, final):
            first = frame(t)
            first["received_ms"] = round(t * 1000)
            for book in first["books"].values():
                book["stamp_ms"] = first["received_ms"]
            research.save("ETH", start, int(t) // 60, meta, first, None)
    research.update_result("ETH", 1800, "down", decision - 1.001)
    research.update_result("ETH", 2700, "up", decision - 1.)
    research.update_result("ETH", 3600, "down", decision - .999)
    research.update_result("ETH", 4500, "up", decision + .001)
    labels = []
    def fit(rows):
        labels.extend(r[-1] for r in rows)
        return (0., 0.)

    monkeypatch.setattr(u.lr, "fit", fit)
    monkeypatch.setattr(u.lr, "predict", lambda *a: .8)
    with closing(research.connect()) as src:
        forecast = Eth15Wallet.forecast(src, current, round(decision * 1000), exact=True)
    assert forecast is not None and forecast[1] == .8
    assert labels == [False, True]
