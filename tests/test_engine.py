"""Сквозной тест движка на подставных источниках данных (без сети и Telegram)."""
import asyncio

import pytest

from app import config
from app.db import DB
from app.engine import Engine
from app.runtime import Runtime
from app.settings import Settings
from app.strategy import AdaptiveStrategy

EPOCH = 1_800_000_000 // 300 * 300


class FakeMD:
    def __init__(self):
        self.winner = None

    async def event(self, slug):
        return {"slug": slug, "title": "t", "tokens": ["U", "D"], "outcomes": ["Up", "Down"],
                "closed": False, "prices": [], "fee_schedule": (.05, 1), "url": "https://polymarket.com/event/" + slug}

    async def book_asks(self, token):
        return [(0.60, 1000)] if token == "U" else [(0.42, 1000)]

    async def resolve(self, slug):
        return self.winner


class FakeFeed:
    async def klines(self, asset):
        kl = []
        for i, t in enumerate(range(EPOCH - 3540, EPOCH + 121, 60)):
            base = 100.0 + (0.01 if i % 2 else -0.01)
            kl.append({"t": t, "o": base, "c": base})
        for k in kl:
            if k["t"] == EPOCH:
                k["o"] = 100.0
        kl[-1]["c"] = 100.4  # +0.4% от открытия окна
        return kl


class Notes:
    def __init__(self):
        self.msgs = []
        self.photos = []

    async def notify(self, text, url=None, *, photo=None):
        self.msgs.append(text)
        if photo:
            self.photos.append(photo)
        return True


def test_full_cycle(tmp_path):
    db = DB(tmp_path / "e.db", 1000)
    md, notes, rt = FakeMD(), Notes(), Runtime()
    eng = Engine(db, Settings(db), md, FakeFeed(), AdaptiveStrategy(), notes, rt)
    Settings(db).set("assets", "BTC")

    async def go():
        await eng.step(EPOCH + 150)                      # кандидат на вход
        assert not db.open_trades()
        await eng.step(EPOCH + 155)                      # подтверждение и вход
        assert len(db.open_trades()) == 1
        await eng.step(EPOCH + 160)                      # повторного входа нет
        assert len(db.open_trades()) == 1
        md.winner = "Up"
        await eng.step(EPOCH + 400)                      # расчёт

    asyncio.run(go())
    assert not db.open_trades()
    s = db.stats()
    assert s["n"] == 1 and s["wins"] == 1 and db.state()["balance"] > 1000
    assert any("Сделка #1" in m and "PAPER" in m for m in notes.msgs)
    assert any("ПРИБЫЛЬ" in m and "итог Polymarket: вверх" in m for m in notes.msgs)
    assert len(notes.photos) == 1 and notes.photos[0].startswith(b"\x89PNG\r\n\x1a\n")
    probes = db.settled_probes()
    assert probes and probes[0]["outcome_up"] == 1



def test_trade_report_survives_telegram_failure_and_restart(tmp_path):
    class Offline(Notes):
        async def notify(self, text, url=None, *, photo=None):
            return False

    db, md = DB(tmp_path / "report.db", 1000), FakeMD()
    settings = Settings(db)
    settings.set("assets", "BTC")
    engine = Engine(db, settings, md, FakeFeed(), AdaptiveStrategy(), Offline(), Runtime())

    async def go():
        await engine.step(EPOCH + 150)
        await engine.step(EPOCH + 155)
        md.winner = "Up"
        await engine.step(EPOCH + 320)
        assert not db.open_trades()
        assert len(db.pending_trade_reports()) == 1
        comparison = db.comparison_rows(EPOCH, EPOCH + 400)
        assert {row["variant"] for row in comparison if row["pnl"] > 0} == {"baseline", "filtered"}

        reopened = DB(tmp_path / "report.db", 1000)
        notes = Notes()
        restarted = Engine(reopened, Settings(reopened), md, FakeFeed(), AdaptiveStrategy(), notes, Runtime())
        await restarted.flush_trade_reports(EPOCH + 321)
        await restarted.flush_trade_reports(EPOCH + 322)
        assert len(notes.photos) == 1
        assert not reopened.pending_trade_reports()

    asyncio.run(go())

def test_pause_blocks_trading_but_collects_probes(tmp_path):
    db = DB(tmp_path / "e.db", 1000)
    Settings(db).set("assets", "BTC")
    db.pause(True)
    eng = Engine(db, Settings(db), FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
    asyncio.run(eng.step(EPOCH + 150))
    assert not db.open_trades() and not db.has_trade(f"btc-updown-5m-{EPOCH}")
    assert db.pending_probe_slugs(EPOCH + 1000, 3600)


def test_loss_streak_autopause(tmp_path):
    db = DB(tmp_path / "e.db", 1000)
    st = Settings(db)
    st.set("assets", "BTC")
    st.set("max_loss_streak", 1)
    md, notes = FakeMD(), Notes()
    eng = Engine(db, st, md, FakeFeed(), AdaptiveStrategy(), notes, Runtime())

    async def go():
        await eng.step(EPOCH + 150)
        await eng.step(EPOCH + 155)
        md.winner = "Down"                               # модель ошиблась
        await eng.step(EPOCH + 400)

    asyncio.run(go())
    assert db.state()["paused"] == 1
    assert any("Авто-пауза" in m for m in notes.msgs)
    assert len(notes.photos) == 1


def test_config_fail_closed(monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "x")
    monkeypatch.setattr(config, "ADMIN_ID", 0)
    monkeypatch.setattr(config, "ADMIN_SETUP_CODE", "")
    with pytest.raises(RuntimeError):
        config.validate()
    monkeypatch.setattr(config, "ADMIN_SETUP_CODE", "short")
    with pytest.raises(RuntimeError):
        config.validate()
    monkeypatch.setattr(config, "ADMIN_ID", 123)
    config.validate()


def test_slow_btc_fetch_does_not_block_eth_entry(tmp_path):
    class DelayedMarket(FakeMD):
        def __init__(self):
            super().__init__()
            self.delay_btc = False
            self.release_btc = asyncio.Event()

        async def event(self, slug):
            if self.delay_btc and slug.startswith("btc-"):
                await self.release_btc.wait()
            return await super().event(slug)

    class EntryNotes(Notes):
        def __init__(self):
            super().__init__()
            self.entry = asyncio.Event()

        async def notify(self, text, url=None, *, photo=None):
            if "🟢" in text:
                self.entry.set()
            return await super().notify(text, url, photo=photo)

    async def go():
        db = DB(tmp_path / "parallel.db", 1000)
        settings = Settings(db)
        settings.set("assets", "BTC,ETH")
        md, notes = DelayedMarket(), EntryNotes()
        engine = Engine(db, settings, md, FakeFeed(), AdaptiveStrategy(), notes, Runtime())
        await engine.step(EPOCH + 150)
        md.delay_btc = True
        cycle = asyncio.create_task(engine.step(EPOCH + 155))
        try:
            await asyncio.wait_for(notes.entry.wait(), 1)
            assert [row["asset"] for row in db.open_trades()] == ["ETH"]
        finally:
            md.release_btc.set()
            await cycle
        assert [row["asset"] for row in db.open_trades()] == ["ETH"]

    asyncio.run(go())


def test_repeated_analysis_writes_each_probe_once_per_market_bucket(tmp_path, monkeypatch):
    async def go():
        db = DB(tmp_path / "probes.db", 1000)
        settings = Settings(db)
        settings.set("assets", "BTC")
        db.pause(True)
        calls = []
        record = db.record_probe

        def track(probe):
            calls.append((probe["slug"], probe["bucket"]))
            return record(probe)

        monkeypatch.setattr(db, "record_probe", track)
        engine = Engine(db, settings, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
        for offset in range(150, 160):
            await engine.step(EPOCH + offset)
        await engine.step(EPOCH + 210)
        assert [bucket for _, bucket in calls] == [150, 210]

    asyncio.run(go())


def test_overdue_data_does_not_stall_paper_cycle(tmp_path, monkeypatch):
    async def go():
        db = DB(tmp_path / "timeout.db", 1000)
        settings = Settings(db)
        settings.set("assets", "BTC")
        engine = Engine(db, settings, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
        cancelled = asyncio.Event()
        real_timeout = asyncio.timeout

        async def stalled(*args):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        monkeypatch.setattr(engine, "process_asset", stalled)
        monkeypatch.setattr(asyncio, "timeout", lambda _: real_timeout(0.01))
        await asyncio.wait_for(engine.step(EPOCH + 150), timeout=1)
        assert cancelled.is_set()
        assert "поздно" in engine.rt.skip["BTC"]
        assert not db.open_trades()

    asyncio.run(go())


def test_research_compares_thresholds_without_changing_paper_account(tmp_path):
    import io
    import json
    from app.export_research import export
    from app.research import timing_report

    class MovingFeed(FakeFeed):
        price = 100.4

        async def klines(self, asset):
            rows = await super().klines(asset)
            if self.price < 101:
                rows = [r for r in rows if r["t"] <= EPOCH]
            rows[-1]["c"] = self.price
            return rows

    path = tmp_path / "research.db"
    db, md, feed = DB(path, 1000), FakeMD(), MovingFeed()
    settings = Settings(db)
    settings.set("assets", "BTC")
    db.pause(True)
    eng = Engine(db, settings, md, feed, AdaptiveStrategy(), Notes(), Runtime())

    async def go():
        await eng.step(EPOCH + 16)
        await eng.step(EPOCH + 17)  # Identical book and spot do not confirm.
        assert not db.timing_report_data(0, EPOCH + 400)[0]
        feed.price = 100.41
        await eng.step(EPOCH + 18)
        rows, _, _, samples = db.timing_report_data(0, EPOCH + 400)
        assert [r["variant"] for r in rows] == ["early"]
        assert rows[0]["pnl"] is None
        assert samples == 1
        await eng.step(EPOCH + 60)
        feed.price = 100.42
        await eng.step(EPOCH + 61)
        assert not db.open_trades()
        md.winner = "Up"
        await eng.settle(EPOCH + 322, settings.all())

    asyncio.run(go())
    db = DB(path, 1000)
    data = db.timing_report_data(0, EPOCH + 400)
    rows, markets, resolved, samples = data
    assert (markets, resolved, samples) == (1, 1, 2)
    assert [(r["variant"], r["threshold_sec"], int(r["entry_sec"])) for r in rows] == [
        ("early", 15, 18), ("standard", 60, 61)]
    assert all(r["pnl"] > 0 and r["won"] for r in rows)
    assert db.state()["balance"] == 1000
    report = timing_report(*data, 15, 60)
    assert "Ранний: 1" in report and "Обычный: 1" in report
    out = io.StringIO()
    export(path, out)
    observations = list(map(json.loads, out.getvalue().splitlines()))
    assert observations[0]["winner"] == "Up" and observations[0]["known_ts"] == EPOCH + 322
    assert observations[0]["features"]["up_asks"][0] == [0.60, 1000]
    assert len(observations) == 2


def test_research_migration_and_retention_leave_existing_balance_untouched(tmp_path):
    path = tmp_path / "existing.db"
    db = DB(path, 99)
    db.log_market("old", "BTC", 300, 1, 123, 0.6, "{}")
    db.log_market("new", "BTC", 600, 1, 456, 0.6, "{}")
    db.finalize_market_log("new", 600, 650, "Up")
    db.finalize_market_log("new", 600, 651, "Down")
    db.prune_market_log(301)
    db = DB(path, 999)
    assert db.state()["balance"] == 99
    assert db.timing_report_data(0, 1000)[1:] == (1, 1, 1)


def test_close_card_wakes_outbox_even_when_history_is_blocked(tmp_path):
    async def go():
        import time

        class BlockedHistory(FakeMD):
            def __init__(self):
                super().__init__()
                self.history_entered = asyncio.Event()

            async def resolve(self, slug):
                if slug == "old-log":
                    self.history_entered.set()
                    await asyncio.Event().wait()
                return "Up"

        class Signal(Notes):
            def __init__(self):
                super().__init__()
                self.got_card = asyncio.Event()

            async def notify(self, text, url=None, *, photo=None):
                if photo:
                    self.got_card.set()
                return await super().notify(text, url, photo=photo)

        db, md, notes = DB(tmp_path / "outbox.db", 100), BlockedHistory(), Signal()
        now = int(time.time())
        db.log_market("old-log", "BTC", now - 60, 1, (now - 100)*1000, .8, "{}")
        trade = {"slug": "active", "asset": "BTC", "side": "Up", "token": "yes", "entry": .50,
                 "shares": 20, "stake": 10, "fee": 0, "opened_ts": now-300, "end_ts": now}
        ident = db.open_trade(trade)
        eng = Engine(db, Settings(db), md, FakeFeed(), AdaptiveStrategy(), notes, Runtime())
        eng._fast_mode = True
        tasks = [asyncio.create_task(eng.run_reports()), asyncio.create_task(eng.run_trade_outbox())]
        try:
            await asyncio.wait_for(md.history_entered.wait(), .7)
            assert not notes.got_card.is_set()
            await eng.check_open_trades(time.time())
            await asyncio.wait_for(notes.got_card.wait(), .7)
            assert len(notes.photos) == 1
            assert db.trades()[0]["id"] == ident and db.trades()[0]["status"] == "CLOSED"
            assert not db.pending_trade_reports()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(go())


def test_new_paper_defaults_open_a_nine_dollar_trade(tmp_path, monkeypatch):
    from app.settings import SPECS

    for key in SPECS:
        monkeypatch.delenv(key.upper(), raising=False)

    async def go():
        db = DB(tmp_path / "default-paper.db", 300)
        settings = Settings(db)
        settings.set("assets", "BTC")
        engine = Engine(db, settings, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
        assert settings.get("stake_percent") == 3
        await engine.step(EPOCH + 150)
        await engine.step(EPOCH + 152)
        assert db.open_trades()[0]["stake"] == 9
        assert db.state()["balance"] == 291

    asyncio.run(go())


def test_paper_opens_trade_31_despite_legacy_daily_limit(tmp_path, monkeypatch):
    from app.risk import day_start_ts

    monkeypatch.setenv("MAX_TRADES_PER_DAY", "30")
    path = tmp_path / "existing-paper.db"
    db = DB(path, 300)
    db.put_setting("max_trades_per_day", "30")
    now = EPOCH + 155
    start = day_start_ts(now)
    for i in range(30):
        opened = start + i
        ident = db.open_trade(dict(slug=f"old-{i}", asset="BTC", side="Up", token="U",
                                  entry=0.5, shares=10, stake=5, fee=0,
                                  opened_ts=opened, end_ts=opened + 1))
        assert ident
        assert db.close_trade(ident, "Up", True, now=opened + 1)
        db.mark_trade_report_sent(ident)

    db = DB(path, 300)
    cfg = Settings(db)
    cfg.set("assets", "BTC")
    assert "max_trades_per_day" not in cfg.all()
    pre_entry_balance = db.state()["balance"]
    eng = Engine(db, cfg, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())

    async def go():
        await eng.step(now - 5)
        await eng.step(now)

    asyncio.run(go())
    assert db.stats()["n"] == 30
    trades = db.open_trades()
    assert len(trades) == 1 and trades[0]["id"] == 31
    assert trades[0]["stake"] == pytest.approx(pre_entry_balance * 0.03)


def test_groq_reviews_while_paper_paused_without_blocking_settlement(tmp_path):
    import json
    import time

    import httpx

    from app.groq_review import GroqReviewer, MODEL, SCHEMA, VERSION

    class MarketWithFreshBook(FakeMD):
        async def event(self, slug):
            return {**await super().event(slug), "fee_schedule": (0.05, 1)}

        def book_seen_ms(self, _):
            return int(time.time() * 1000) - 25

    async def go():
        db, md = DB(tmp_path / "groq-paper.db", 300), MarketWithFreshBook()
        cfg = Settings(db)
        cfg.set("assets", "BTC")
        db.pause(True)
        entered, release = asyncio.Event(), asyncio.Event()
        requests = []

        async def handler(req):
            requests.append(req)
            entered.set()
            await release.wait()
            content = json.dumps({"decision": "SKIP", "regime": "CALM",
                                  "reason_code": "UNRELIABLE_SIGNAL", "reason_ru": "Риск сигнала."})
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        def fresh_book(_):
            return {"U": (time.monotonic(), [(.62, 1000)])}

        worker = GroqReviewer(db, "test-secret", transport=httpx.MockTransport(handler), frame=fresh_book)
        eng = Engine(db, cfg, md, FakeFeed(), AdaptiveStrategy(), Notes(), Runtime(), groq=worker)
        task = asyncio.create_task(worker.run())
        try:
            await eng.step(EPOCH + 150)
            await eng.step(EPOCH + 155)
            await eng.step(EPOCH + 156)
            await asyncio.wait_for(entered.wait(), 1)
            md.winner = "Up"
            await asyncio.wait_for(eng.settle(EPOCH + 400, cfg.all()), 1)
            assert not db.open_trades() and db.state()["balance"] == 300
            assert db.state()["paused"] == 1
            release.set()
            async with asyncio.timeout(1):
                while not (rows := db.groq_review_rows(0, VERSION, MODEL)):
                    await asyncio.sleep(.01)
            assert len(requests) == 1 and rows[0]["decision"] == "SKIP" and rows[0]["pnl"] > 0
            assert rows[0]["reprice_status"] == "FILLED"
            assert rows[0]["replay_entry"] == pytest.approx(.63)
            assert rows[0]["replay_entry"] > rows[0]["input_entry"]
            req = requests[0]
            sent = json.loads(req.content)
            assert req.url.host == "api.groq.com" and req.headers["authorization"] == "Bearer test-secret"
            assert sent["model"] == MODEL and sent["response_format"] == SCHEMA
            snapshot = json.loads(sent["messages"][1]["content"])
            assert snapshot["market_fee_known"] and snapshot["asset"] == "BTC"
            assert snapshot["expected_roi_model"] == pytest.approx(snapshot["p_model"] / snapshot["break_even"] - 1)
            assert snapshot["edge_after_costs"] == pytest.approx(snapshot["p_model"] - snapshot["break_even"])
            assert snapshot["simulated_stake_usd"] == 10 and snapshot["simulated_fee_usd"] > 0
            assert not {"balance", "token", "history", "telegram_id"} & snapshot.keys()
            assert "test-secret" not in req.content.decode()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(go())


def test_price_source_startup_warning_and_telegram_status(tmp_path, monkeypatch, caplog):
    import logging
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from app.bot import BINANCE_WARNING, TelegramUI
    from app.main import announce_price_source

    monkeypatch.setattr(config, "TOKEN", "123456:fake-token")

    async def go():
        db = DB(tmp_path / "source.db", 300)
        ui = TelegramUI(db, Settings(db), Runtime())
        status = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "status")
        source = SimpleNamespace(chainlink=None)
        message = SimpleNamespace(answer=AsyncMock())
        try:
            with caplog.at_level(logging.WARNING):
                announce_price_source(ui, source.chainlink)
            await status(message)
            assert BINANCE_WARNING in message.answer.await_args.args[0]
            assert [r.message for r in caplog.records if r.message == BINANCE_WARNING] == [BINANCE_WARNING]
            announce_price_source(ui, object())
            await status(message)
            assert "Источник цены: Chainlink" in message.answer.await_args.args[0]
            assert BINANCE_WARNING not in message.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()

    asyncio.run(go())


def test_loss_streak_advice_shown_in_both_handlers_without_changing_pause(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from app.bot import LOSS_STREAK_WARNING, TelegramUI

    monkeypatch.setattr(config, "TOKEN", "123456:fake-token")

    async def go():
        db = DB(tmp_path / "streak.db", 300)
        db.pause(True)
        st = Settings(db)
        ui = TelegramUI(db, st, Runtime())
        handlers = {h.callback.__name__: h.callback for h in ui.dp.message.handlers}
        message = SimpleNamespace(answer=AsyncMock())
        try:
            for n in (5, 0):
                st.set("max_loss_streak", n)
                for name in ("status", "settings"):
                    await handlers[name](message)
                    assert (LOSS_STREAK_WARNING in message.answer.await_args.args[0]) == (n > 0)
                assert db.state()["paused"] == 1 and db.state()["balance"] == 300
        finally:
            await ui.bot.session.close()

    asyncio.run(go())


def test_fast_paper_saves_confirmed_entry_before_research(tmp_path, monkeypatch):
    import time

    class MovingFeed(FakeFeed):
        price = 100.4

        async def klines(self, asset):
            rows = await super().klines(asset)
            rows[-1]["c"] = self.price
            return rows

    db, feed, notes = DB(tmp_path / "fast-entry.db", 300), MovingFeed(), Notes()
    settings = Settings(db)
    settings.set("assets", "BTC")
    eng = Engine(db, settings, FakeMD(), feed, AdaptiveStrategy(), notes, Runtime())
    eng._fast_mode = True
    events = []
    real_observe = eng._timing.observe
    real_probe = db.record_probe
    real_open = db.open_trade
    real_latency = eng.latency.observe

    def track(name, call):
        def do(*args, **kwargs):
            events.append(name)
            return call(*args, **kwargs)
        return do

    monkeypatch.setattr(eng._timing, "observe", track("research snapshot", real_observe))
    monkeypatch.setattr(db, "record_probe", track("calibration probe", real_probe))
    monkeypatch.setattr(db, "open_trade", track("open trade", real_open))
    monkeypatch.setattr(eng.latency, "observe", lambda asset, name, ms: real_latency(asset, name, ms)
                        if name != "event_entry" else events.append(name))
    monkeypatch.setattr(eng.latency, "capture", lambda *args: None)

    async def go():
        await eng.step(EPOCH + 149, updates={"BTC": time.monotonic()})
        assert not db.open_trades()
        events.clear()
        feed.price = 100.41
        await eng.step(EPOCH + 150, updates={"BTC": time.monotonic()})
        assert len(db.open_trades()) == 1
        assert eng._entry_messages.qsize() == 1 and not notes.msgs

    asyncio.run(go())
    assert events == ["open trade", "event_entry", "calibration probe", "research snapshot"]


def test_market_source_timers_are_separate_and_work_on_pause(tmp_path):
    from app.latency import report

    class ChainlinkMarket(FakeMD):
        async def event(self, slug):
            return {**await super().event(slug), "chainlink": True}

    class Oracle:
        def prices(self, asset, epoch, at):
            return 100, 100.4

    db = DB(tmp_path / "source-timing.db", 300)
    db.pause(True)
    settings = Settings(db)
    settings.set("assets", "ETH")
    engine = Engine(db, settings, ChainlinkMarket(), FakeFeed(), AdaptiveStrategy(),
                    Notes(), Runtime(), chainlink=Oracle())
    asyncio.run(engine.step(EPOCH + 150))
    metrics = engine.latency.metrics_snapshot()
    expected = {"data", "market_meta", "spot_candles", "spot_candles_kline", "book_up", "book_down", "oracle_cache"}
    assert metrics.keys() == {"ETH"} and metrics["ETH"].keys() == expected
    assert all(len(values) == 1 and values[0] >= 0 for values in metrics["ETH"].values())
    text = report([], metrics, ["ETH"])
    for label in ("Gamma или кэш", "свечи/спот", "стакан Up", "стакан Down", "Chainlink (чтение из памяти)"):
        assert label in text
    assert "параллельно" in text
    assert not db.open_trades() and db.state()["paused"] and db.state()["balance"] == 300


@pytest.mark.parametrize("confirm", [None, 0, 1])
def test_entry_confirm_changes_only_second_confirmation(tmp_path, monkeypatch, confirm):
    monkeypatch.delenv("ENTRY_CONFIRM", raising=False)
    db = DB(tmp_path / "entry.db", 300)
    cfg = Settings(db)
    cfg.set("assets", "BTC")
    assert cfg.get("entry_confirm") == 1
    if confirm is not None:
        cfg.set("entry_confirm", confirm)
    with pytest.raises(ValueError):
        cfg.set("entry_confirm", 2)
    eng = Engine(db, cfg, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())

    async def go():
        db.pause(True)
        await eng.step(EPOCH + 149)
        assert not db.open_trades()
        db.pause(False)
        await eng.step(EPOCH + 150)
        assert bool(db.open_trades()) == (confirm == 0)
        await eng.step(EPOCH + 155)
        assert len(db.open_trades()) == 1

    asyncio.run(go())


def test_status_clears_previous_skip_when_market_is_now_paused(tmp_path):
    db = DB(tmp_path / "status.db", 300)
    settings = Settings(db)
    settings.set("assets", "BTC")
    db.pause(True)
    runtime = Runtime()
    runtime.skip["BTC"] = "спот слишком близок к открытию окна"
    engine = Engine(db, settings, FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), runtime)

    asyncio.run(engine.step(EPOCH + 150))

    assert "BTC" in runtime.snap
    assert "BTC" not in runtime.skip
    assert not db.open_trades()


def test_aggtrade_wakeup_does_not_wait_for_full_poll(tmp_path, monkeypatch):
    """Quiet CLOB: actual aggTrade callback wakes the normal coalesced engine."""
    import time
    from app.feeds import BinanceCandles

    monkeypatch.setattr(config, "POLL_SECONDS", 2)
    db = DB(tmp_path / "wake.db", 1000)
    eng = Engine(db, Settings(db), FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
    completed_first = asyncio.Event()
    updated = asyncio.Event()
    calls = []

    async def record_cycle(now, *, updates, full_cycle, cycle_started=None):
        calls.append((now, updates, full_cycle))
        if full_cycle:
            completed_first.set()
        if "BTC" in updates:
            updated.set()

    async def go():
        eng.step = record_cycle
        eng.md.fast_path_ready=lambda asset:True
        stream = BinanceCandles()
        task = asyncio.create_task(eng.run())
        try:
            await asyncio.wait_for(completed_first.wait(), 1)
            await asyncio.sleep(.15)  # Beyond the normal 100ms cycle floor.
            now = time.time()
            minute=int(now)//60*60
            stream.ingest({"data":{"s":"BTCUSDT","E":int(now*1000),"k":{
                "i":"1m","t":minute*1000,"o":"100","c":"100","x":False}}})
            history=[{"t":t,"o":100,"c":100} for t in range(minute-660,minute,60)]
            assert len(stream.merge("BTC",history,now))>=12
            stream.on_trade_update=eng.fast_spot_updated
            stream.ingest_trade({"data":{"e":"aggTrade","s":"BTCUSDT",
                                        "T":int(now*1000),"p":"123","a":1,"q":"1","m":False}})
            await asyncio.wait_for(updated.wait(), .5)
            assert calls[-1][2] is False   # Not the two-second full poll.
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(go())


def test_updates_ignore_inactive_assets_and_refresh_on_settings_change(tmp_path):
    db=DB(tmp_path/"active.db",1000)
    db.pause(True)
    settings=Settings(db)
    settings.set("assets","BTC")
    eng=Engine(db,settings,FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    async def go():
        await eng.step(EPOCH+150)
        eng.market_updated("SOL")
        assert "SOL" not in eng._pending_updates
        eng.market_updated("BTC")
        assert "BTC" in eng._pending_updates
        eng._pending_updates.clear()
        settings.set("assets","SOL")
        await eng.step(EPOCH+155)
        eng.market_updated("BTC")
        eng.market_updated("SOL")
        assert set(eng._pending_updates)=={"SOL"}
    asyncio.run(go())


def test_aggtrade_burst_coalesces_at_existing_scheduler_floor_and_full_poll(tmp_path,monkeypatch):
    import time
    from app.feeds import BinanceCandles
    from app.engine import EVENT_INTERVAL

    monkeypatch.setattr(config,"POLL_SECONDS",2)
    db=DB(tmp_path/"burst.db",1000)
    eng=Engine(db,Settings(db),FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._active_assets=frozenset({"BTC"})
    initialized=asyncio.Event()
    calls=[]
    async def record(now, *, updates, full_cycle, cycle_started=None):
        calls.append((time.monotonic(),frozenset(updates),full_cycle))
        initialized.set()

    async def go():
        eng.step=record
        eng.md.fast_path_ready=lambda asset:True
        stream=BinanceCandles()
        task=asyncio.create_task(eng.run())
        try:
            await asyncio.wait_for(initialized.wait(),1)
            start=time.monotonic()
            count=0
            ready_minute=None
            while time.monotonic()-start<2.2:
                now=time.time();minute=int(now)//60*60
                if ready_minute!=minute:
                    stream.on_update=None
                    for symbol,asset in (("BTCUSDT","BTC"),("SOLUSDT","SOL")):
                        stream.ingest({"data":{"s":symbol,"E":int(now*1000),"k":{
                            "i":"1m","t":minute*1000,"o":"100","c":"100","x":False}}})
                        history=[{"t":t,"o":100,"c":100} for t in range(minute-660,minute,60)]
                        assert len(stream.merge(asset,history,now))>=12
                    stream.on_trade_update=eng.fast_spot_updated
                    ready_minute=minute
                for _ in range(100):
                    count+=1
                    for symbol in ("BTCUSDT","SOLUSDT"):
                        stream.ingest_trade({"data":{"e":"aggTrade","s":symbol,
                            "T":int(now*1000),"p":str(100+count%2),"q":"1","a":count,"m":False}})
                await asyncio.sleep(.005)
            assert count>=1000
            assert len(calls)>=15 and len(calls)<=25
            assert all(b[0]-a[0]>=EVENT_INTERVAL-.01 for a,b in zip(calls,calls[1:]))
            assert all(not (assets-{"BTC"}) for _,assets,_ in calls)
            assert sum(full for _,_,full in calls)>=2  # Full poll cannot be starved by burst.
            assert len(eng._pending_updates)<=1
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
    asyncio.run(go())


def test_hot_wakeup_does_not_weaken_existing_fingerprint_confirmation():
    fingerprint=(100.,101.,((.4,10.),),((.6,10.),))
    previous=("slug","UP",100.,fingerprint)
    assert not Engine.confirmed(previous,"slug","UP",100.1,fingerprint)
    assert not Engine.confirmed(previous,"other","UP",100.1,fingerprint)
    changed=(100.,101.01,*fingerprint[2:])
    # Existing policy already permits a changed spot alone, provided side,
    # window, time and other checks still pass; the wakeup only changes cadence.
    assert Engine.confirmed(previous,"slug","UP",100.1,changed)
    assert not Engine.confirmed(previous,"slug","UP",100.,changed)


def test_fast_spot_wake_skips_cold_and_already_coalesced_market(tmp_path):
    db=DB(tmp_path/"hot.db",1000)
    eng=Engine(db,Settings(db),FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._active_assets=frozenset({"BTC"})
    checks=[]
    def ready(asset):
        checks.append(asset)
        return len(checks)>1
    eng.md.fast_path_ready=ready
    eng.fast_spot_updated("SOL")
    eng.fast_spot_updated("BTC")
    assert checks==["BTC"] and not eng._pending_updates
    eng.fast_spot_updated("BTC")
    assert checks==["BTC","BTC"] and set(eng._pending_updates)=={"BTC"}
    eng.fast_spot_updated("BTC")
    assert checks==["BTC","BTC"]


def test_cycle_anchor_accounts_for_dispatch_delay_and_skips_crossed_window(tmp_path):
    import time
    db=DB(tmp_path/"anchor.db",300); db.pause(True)
    settings=Settings(db); settings.set("assets","BTC")
    eng=Engine(db,settings,FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._fast_mode=True
    calls=[]
    async def record(asset,epoch,actual_now,cfg,previous,comparison_previous,received):
        calls.append((asset,epoch,actual_now))
    async def go():
        eng.process_asset=record
        await eng.step(EPOCH+74.1,cycle_started=time.monotonic()-1.6)
        assert len(calls)==1 and calls[0][1]==EPOCH and calls[0][2]>=EPOCH+75.7
        assert eng.latency.metrics_snapshot()["BTC"]["cycle_dispatch"][-1]>=1600
        await eng.step(EPOCH+299.8,cycle_started=time.monotonic()-.4)
        assert len(calls)==1
        assert "окно сменилось" in eng.rt.skip["BTC"]
    asyncio.run(go())


def test_scheduler_delay_does_not_backdate_sample_or_paper_entry(tmp_path):
    import sqlite3
    import time
    class MovingFeed(FakeFeed):
        price=100.4
        async def klines(self,asset):
            rows=await super().klines(asset)
            rows[-1]["c"]=self.price
            return rows
    db=DB(tmp_path/"sampleclock.db",300)
    cfg=Settings(db);cfg.set("assets","BTC")
    feed=MovingFeed()
    eng=Engine(db,cfg,FakeMD(),feed,AdaptiveStrategy(),Notes(),Runtime())
    eng._fast_mode=True
    async def go():
        await eng.step(EPOCH+149.7,cycle_started=time.monotonic()-1.4)
        assert not db.open_trades()
        with sqlite3.connect(db.path) as conn:
            bucket,stamp=conn.execute("SELECT bucket,observed_ms FROM market_log").fetchone()
        assert bucket==30 and stamp>=(EPOCH+151.1)*1000
        feed.price=100.41
        await eng.step(EPOCH+155.1,cycle_started=time.monotonic()-1.4)
        entry=db.open_trades()[0]
        assert entry["opened_ts"]>=EPOCH+156
    asyncio.run(go())


def test_observation_crossing_boundary_never_writes_old_window(tmp_path,monkeypatch):
    from app import engine as module
    import time
    class LateFeed(FakeFeed):
        async def klines(self,asset):
            rows=await super().klines(asset)
            rows.extend([{"t":EPOCH+180,"o":100,"c":100.1},{"t":EPOCH+240,"o":100.1,"c":100.4}])
            return rows
    db=DB(tmp_path/"crossclock.db",300);db.pause(True)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,FakeMD(),LateFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._fast_mode=True
    old_classify=module.classify
    def slow(*args,**kwargs):
        # The cycle begins before close; CPU delay crosses the boundary.
        time.sleep(1.25)
        return old_classify(*args,**kwargs)
    monkeypatch.setattr(module,"classify",slow)
    asyncio.run(eng.step(EPOCH+298.9))
    assert "окно сменилось" in eng.rt.skip["BTC"]
    import sqlite3
    with sqlite3.connect(db.path) as conn:
        assert conn.execute("SELECT count(*) FROM market_log").fetchone()[0]==0
    assert not db.open_trades()


def test_source_separated_coalescing_preserves_existing_scheduler_timestamp(tmp_path,monkeypatch):
    import time
    from app.engine import PendingUpdate
    db=DB(tmp_path/"trigger.db",300);db.pause(True)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._active_assets=frozenset({"BTC"})
    eng.md.fast_path_ready=lambda _asset: True
    origin=time.monotonic()
    eng.fast_spot_updated("BTC")
    event=eng._pending_updates["BTC"]
    assert isinstance(event,PendingUpdate)
    stamp=event.stamp
    assert event.first_source=="agg"
    eng.fast_spot_updated("BTC")
    assert event.stamp==stamp and event.latest_at>=stamp
    eng.market_updated("BTC","book")
    assert event.first_at==stamp and event.first_source=="agg" and event.latest_source=="book"
    assert event.stamp==event.latest_at and event.stamp>=origin
    updates,eng._pending_updates=eng._pending_updates,{}
    asyncio.run(eng.step(EPOCH+150,updates=updates))
    metrics=eng.latency.metrics_snapshot()["BTC"]
    assert "queue_first_agg" in metrics and metrics["queue_first"][0]>=metrics["queue_latest"][0]
    assert "queue_first_book" not in metrics


def _completed_only_spot(monkeypatch, observation=EPOCH+150.):
    """Real PriceFeed: a successful WS merge caches only completed history;
    a disconnect within the REST TTL then returns that history without live tail."""
    from app import feeds
    monkeypatch.setattr(feeds.time,"time",lambda:observation)
    stream=feeds.BinanceCandles()
    minute=int(observation)//60*60
    history=[{"t":t,"o":100., "c":100.+(.02 if i%2 else -.02)}
             for i,t in enumerate(range(minute-840,minute,60))]
    stream.ingest({"data":{"s":"BTCUSDT","E":int(observation*1000),"k":{
        "i":"1m","t":minute*1000,"o":"100","c":"100.4","x":False}}})
    feed=feeds.PriceFeed(None,stream=stream)
    feed._cache["BTC"]=(observation,history+[{"t":minute,"o":100.,"c":100.4}],True)
    assert asyncio.run(feed.klines("BTC"))[-1]["t"]==minute
    stream._clear_candles()
    assert asyncio.run(feed.klines("BTC"))[-1]["t"]==minute-60
    return feed


def test_completed_only_ws_fallback_cannot_be_used_as_current_spot(tmp_path,monkeypatch):
    from sqlite3 import connect
    feed=_completed_only_spot(monkeypatch)
    db=DB(tmp_path/"stale-spot.db",300);db.pause(True)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,FakeMD(),feed,AdaptiveStrategy(),Notes(),Runtime())
    asyncio.run(eng.step(EPOCH+150.))
    with connect(db.path) as conn:
        assert conn.execute("select count(*) from market_log").fetchone()[0]==0
    assert "нет текущей минутной свечи" in eng.rt.skip["BTC"]


def test_completed_only_history_can_still_support_confirmed_official_oracle(tmp_path,monkeypatch):
    from sqlite3 import connect
    feed=_completed_only_spot(monkeypatch)
    class Oracle:
        def prices(self,asset,epoch,now): return 100.,100.4
    class ChainlinkMarket(FakeMD):
        async def event(self,slug):return {**await super().event(slug),"chainlink":True}
    db=DB(tmp_path/"oracle-spot.db",300);db.pause(True)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,ChainlinkMarket(),feed,AdaptiveStrategy(),Notes(),Runtime(),chainlink=Oracle())
    asyncio.run(eng.step(EPOCH+150.))
    with connect(db.path) as conn:
        raw=conn.execute("select snapshot from market_log").fetchone()[0]
    import json
    assert json.loads(raw)["source"]=="Chainlink"


def test_current_minute_rollover_after_data_acquisition_rejects_old_spot(tmp_path,monkeypatch):
    from app import engine as module, feeds
    from sqlite3 import connect
    import time
    observation=EPOCH+179.8
    monkeypatch.setattr(feeds.time,"time",lambda:observation)
    stream=feeds.BinanceCandles()
    minute=EPOCH+120
    history=[{"t":t,"o":100., "c":100.+(.02 if i%2 else -.02)}
             for i,t in enumerate(range(minute-840,minute,60))]
    stream.ingest({"data":{"s":"BTCUSDT","E":int(observation*1000),"k":{
        "i":"1m","t":minute*1000,"o":"100","c":"100.4","x":False}}})
    feed=feeds.PriceFeed(None,stream=stream)
    feed._cache["BTC"]=(observation,history+[{"t":minute,"o":100.,"c":100.4}],True)
    old=module.classify
    def slow(*args,**kwargs):
        time.sleep(.25)
        return old(*args,**kwargs)
    monkeypatch.setattr(module,"classify",slow)
    db=DB(tmp_path/"minute-roll.db",300);db.pause(True)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,FakeMD(),feed,AdaptiveStrategy(),Notes(),Runtime())
    asyncio.run(eng.step(observation))
    with connect(db.path) as conn:
        assert conn.execute("select count(*) from market_log").fetchone()[0]==0
    assert "нет текущей минутной свечи" in eng.rt.skip["BTC"]


def test_stale_first_book_after_slow_second_is_not_paper_entry(tmp_path):
    import time
    import json
    from sqlite3 import connect
    from unittest.mock import AsyncMock, Mock
    from app.market_data import MarketData
    class MixedBook(FakeMD):
        seen={}
        async def book_asks(self,token):
            if token=="D":
                await asyncio.sleep(2.1)
                # Independent refresh while gather waited: this stamp belongs
                # to a different Up book, not the levels returned earlier.
                self.seen["U"]=int((EPOCH+152.1)*1000)
            self.seen[token]=int((EPOCH+150+(2.1 if token=="D" else 0))*1000)
            return await super().book_asks(token)
        def book_seen_ms(self,token):return self.seen[token]
        # Actual production freshness reader: FakeMD still permits offline
        # transport simulation, not simulated source timestamp bypass.
        def book_pair_fresh(self,stamps,observed):return MarketData.book_pair_fresh(stamps,observed)
    db=DB(tmp_path/"pair-age.db",300)
    cfg=Settings(db);cfg.set("assets","BTC")
    eng=Engine(db,cfg,MixedBook(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng.try_paper_entry=AsyncMock()
    eng.compare_entry=Mock()
    asyncio.run(eng.step(EPOCH+150.))
    eng.try_paper_entry.assert_not_awaited()
    eng.compare_entry.assert_not_called()
    with connect(db.path) as conn:
        raw,observed=conn.execute("select snapshot, observed_ms from market_log").fetchone()
        assert observed-json.loads(raw)["book_seen_ms"]["up"]>=2000
        assert observed-MixedBook.seen["U"]<1000
        assert conn.execute("select count(*) from timing_entries").fetchone()[0]==0
    assert "стаканы" in eng.rt.skip["BTC"]


def test_entry_cadence_window_requires_both_warm_sources_and_active_assets(tmp_path, monkeypatch):
    from app.engine import EVENT_INTERVAL, ENTRY_EVENT_INTERVAL
    db = DB(tmp_path/'cadence.db', 300)
    eng = Engine(db, Settings(db), FakeMD(), FakeFeed(), AdaptiveStrategy(), Notes(), Runtime())
    monkeypatch.setattr(config, 'PAPER_FAST_ENTRY_CADENCE', True)
    eng._active_assets = frozenset({'BTC','ETH'})
    ready = {'BTC':True,'ETH':True}
    eng.md.fast_path_ready = lambda a: ready[a]
    eng.feed.fast_path_ready = lambda a, now: ready[a]
    assert eng.event_interval(EPOCH + 69.99) == EVENT_INTERVAL
    assert eng.event_interval(EPOCH + 70) == ENTRY_EVENT_INTERVAL
    assert eng.event_interval(EPOCH + 94.99) == ENTRY_EVENT_INTERVAL
    assert eng.event_interval(EPOCH + 95) == EVENT_INTERVAL
    ready['ETH'] = False
    assert eng.event_interval(EPOCH + 75) == EVENT_INTERVAL
    ready['ETH'] = True
    eng.feed.fast_path_ready = lambda a, now: a == 'BTC'
    assert eng.event_interval(EPOCH + 75) == EVENT_INTERVAL
    eng._active_assets = frozenset({'BTC'})
    assert eng.event_interval(EPOCH + 75) == ENTRY_EVENT_INTERVAL
    eng._active_assets = frozenset({'SOL'})
    assert eng.event_interval(EPOCH + 75) == EVENT_INTERVAL
    eng._active_assets = frozenset({'BTC'})
    monkeypatch.setattr(config, 'PAPER_FAST_ENTRY_CADENCE', False)
    assert eng.event_interval(EPOCH + 75) == EVENT_INTERVAL


def test_pricefeed_entry_cadence_readiness_requires_current_proven_binance_minute():
    from app.feeds import PriceFeed, BinanceCandles
    stream = BinanceCandles(); feed = PriceFeed(None, stream=stream)
    now = EPOCH + 75; minute = EPOCH + 60
    history = [{'t':minute-i*60,'o':100.,'c':100.} for i in range(11,0,-1)]
    feed._cache['BTC'] = (now, history, True)
    stream.candles['BTC']={minute:(now-1, {'t':minute,'o':100.,'c':100.},False)}
    assert not feed.fast_path_ready('BTC',now)
    assert len(stream.merge('BTC', history, now)) == 12
    assert feed.fast_path_ready('BTC',now)
    assert not feed.fast_path_ready('BTC',now+4)
    assert not feed.fast_path_ready('ETH',now)
    feed._cache['BTC'] = (now, history, False)
    assert not feed.fast_path_ready('BTC',now)


def test_warm_entry_burst_stays_bounded_and_full_poll_runs(tmp_path, monkeypatch):
    import time
    from app.engine import ENTRY_EVENT_INTERVAL
    monkeypatch.setattr(config, 'PAPER_FAST_ENTRY_CADENCE', True)
    monkeypatch.setattr(config, 'POLL_SECONDS', 2)
    db=DB(tmp_path/'entryburst.db',300)
    eng=Engine(db,Settings(db),FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
    eng._active_assets=frozenset({'BTC'})
    eng.md.fast_path_ready=lambda a: True
    eng.feed.fast_path_ready=lambda a, now: True
    cadence=eng.event_interval
    eng.event_interval=lambda now: cadence(EPOCH+75)
    calls=[]
    async def record(now, *, updates, full_cycle, cycle_started=None):
        calls.append((time.monotonic(),frozenset(updates),full_cycle))
    eng.step=record
    async def run():
        task=asyncio.create_task(eng.run())
        try:
            started=time.monotonic()
            while time.monotonic()-started<2.2:
                for _ in range(100): eng.fast_spot_updated('BTC')
                eng.fast_spot_updated('SOL')
                await asyncio.sleep(.005)
            assert 25 <= len(calls) <= 46
            assert all(b[0]-a[0]>=ENTRY_EVENT_INTERVAL-.008 for a,b in zip(calls,calls[1:]))
            assert sum(full for _,_,full in calls)>=2
            assert all(not (assets-{'BTC'}) for _,assets,_ in calls)
            assert len(eng._pending_updates)<=1
        finally:
            task.cancel(); await asyncio.gather(task,return_exceptions=True)
    asyncio.run(run())


def test_isolated_lanes_do_not_wait_for_other_market(tmp_path, monkeypatch):
    from app.engine import EVENT_INTERVAL, ENTRY_EVENT_INTERVAL
    import time
    async def go():
        db=DB(tmp_path/"lanes.db",300)
        settings=Settings(db)
        settings.set("assets","BTC,ETH")
        eng=Engine(db,settings,FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
        ready={"BTC":True,"ETH":False}
        eng.md.fast_path_ready=lambda a: ready[a]
        eng.feed.fast_path_ready=lambda a,n: ready[a]
        monkeypatch.setattr(config,"PAPER_FAST_ENTRY_CADENCE",True)
        assert eng.event_interval(EPOCH+75,"BTC")==ENTRY_EVENT_INTERVAL
        assert eng.event_interval(EPOCH+75,"ETH")==EVENT_INTERVAL
        # Freeze only cadence phase, keep real elapsed scheduling.
        old_interval=eng.event_interval
        eng.event_interval=lambda now,a=None: old_interval(EPOCH+75,a)
        eth_started=asyncio.Event()
        eth_cancelled=asyncio.Event()
        calls=[]
        eth_count=0
        async def sample(asset,*args):
            nonlocal eth_count
            if asset=="ETH":
                eth_count+=1
                eth_started.set()
                try:
                    await asyncio.sleep(10)
                finally:
                    eth_cancelled.set()
            else:
                calls.append(time.monotonic())
        eng.process_asset=sample
        worker=asyncio.create_task(eng.run_isolated())
        try:
            await asyncio.wait_for(eth_started.wait(),1)
            for _ in range(40):
                for i in range(80):
                    eng.market_updated("BTC","book")
                    eng.market_updated("ETH","book")
                await asyncio.sleep(.01)
            assert eth_count==1 and not eth_cancelled.is_set()
            assert 5<=len(calls)<=12
            assert all(b-a>=ENTRY_EVENT_INTERVAL-.008 for a,b in zip(calls,calls[1:]))
            assert len(eng._pending_updates)<=2
            settings.set("assets","BTC")
            await asyncio.wait_for(eth_cancelled.wait(),1.5)
            await asyncio.sleep(.02)
            assert "ETH" not in eng._lane_wakes
            assert eng._active_assets==frozenset({"BTC"})
            eng.market_updated("ETH")
            assert "ETH" not in eng._pending_updates
        finally:
            worker.cancel()
            await asyncio.gather(worker,return_exceptions=True)
        assert not eng._lane_wakes
    asyncio.run(go())


def test_isolated_step_preserves_shared_one_position_guard(tmp_path):
    async def go():
        db=DB(tmp_path/"risklanes.db",1000)
        settings=Settings(db)
        settings.set("assets","BTC,ETH")
        settings.set("max_open_trades",1)
        settings.set("entry_confirm",0)
        eng=Engine(db,settings,FakeMD(),FakeFeed(),AdaptiveStrategy(),Notes(),Runtime())
        eng._fast_mode=True
        eng._active_assets=frozenset({"BTC","ETH"})
        await asyncio.gather(*(eng.step(EPOCH+150,only_asset=a) for a in ("BTC","ETH")))
        trades=db.open_trades()
        assert len(trades)==1
        await asyncio.gather(*(eng.step(EPOCH+155,only_asset=a) for a in ("BTC","ETH")))
        assert len(db.open_trades())==1
    asyncio.run(go())
