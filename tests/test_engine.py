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
                "closed": False, "prices": [], "url": "https://polymarket.com/event/" + slug}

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
    assert any("WIN" in m for m in notes.msgs)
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
