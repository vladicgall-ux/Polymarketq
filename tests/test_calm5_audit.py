import asyncio
import hashlib
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import calm5, calm5_audit, config
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_reverse5_sessions import row


def test_audit_telegram_uses_fixed_stake_and_read_only_journal(tmp_path, monkeypatch):
    t = calm5.START
    p = tmp_path / "audit.db"
    db = DB(p, 300)
    db.pause(True)
    with sqlite3.connect(p) as c:
        for i, (state, move, outcome) in enumerate((
            ("calm", .005, "down"), ("normal", 0, "up"), ("high", 0, "down"))):
            start = t + i * 300
            _, _, snaps, winner, known = row(start, outcome, state=state, move=move)
            slug = f"btc-updown-5m-{start}"
            for offset, snap in snaps.items():
                c.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                          (slug, "BTC", start+300, offset//5000, start*1000+offset, .5, snap))
            c.execute("INSERT INTO market_log_outcomes VALUES(?,?,?,?)", (slug, start+300, known, winner))
    before = hashlib.sha256(p.read_bytes()).digest()
    now = t + 950
    data = calm5_audit.journal(p, now)
    assert len(data["trades"]) == 3 and all(x["stake"] == 9 for x in data["trades"])
    assert data["groups"]["control_only:control"]["net"] == -9
    assert "открыто 1" in calm5_audit.report(p, t+100)
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr("time.time", lambda: now)

    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "calm5audit_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()

    output = asyncio.run(simulate())
    assert "Только контроль: закрыто 1, открыто 0 · P/L $-9.00" in output
    assert "комиссия" in output and "+9.00" in output
    assert hashlib.sha256(p.read_bytes()).digest() == before
    assert db.state()["paused"] and db.state()["balance"] == 300 and not db.open_trades()
