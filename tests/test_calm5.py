import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import calm5, config, reverse5_sessions as sessions
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_reverse5_sessions import row


def test_new_filter_only_changes_pretrade_regime():
    t = calm5.START
    rows = [row(t-300, state="calm"), row(t, state="calm"),
            row(t+300, state="normal"), row(t+600, state="high"),
            row(t+900, state="calm", move=.01), row(calm5.END, state="calm")]
    args = dict(dynamic=True, protected=True, start_at=t, end_at=calm5.END)
    control, *_ = sessions.replay(rows, calm5.END+400, **args)
    cand, _, _, _, skips = sessions.replay(rows, calm5.END+400, calm_only=True, **args)
    assert [e.start for e in control if e.kind == "open"] == [t*1000, (t+300)*1000]
    assert [e.start for e in cand if e.kind == "open"] == [t*1000]
    assert cand[0] == control[0] and cand[1] == control[1]
    assert skips["не низкая волатильность"] == 2
    assert skips["цена ухудшилась на ≥1¢"] == 1


def test_telegram_report_real_sqlite_preserves_paused_account(tmp_path, monkeypatch):
    t = calm5.START
    path = tmp_path / "test.db"
    db = DB(path, 300)
    db.pause(True)
    with sqlite3.connect(path) as c:
        _, _, samples, winner, known = row(t, state="normal")
        slug = f"btc-updown-5m-{t}"
        for offset, snap in samples.items():
            c.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                      (slug, "BTC", t+300, offset//5000, t*1000+offset, .5, snap))
        c.execute("INSERT INTO market_log_outcomes VALUES(?,?,?,?)", (slug,t+300,known,winner))
    assert "ещё не начались" in calm5.report(path,t-1)
    assert "0/0 побед" in calm5.report(path, t + 80)
    after = calm5.report(path,t+320)
    assert "Защита: контроль: 1/1" in after
    assert "Защита + только calm: 0/0" in after
    assert "с парой снимков: 1" in after
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr("time.time", lambda: t+320)

    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "calm5_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            assert "Защита: контроль: 1/1" in msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(simulate())
    assert db.state()["paused"] and db.state()["balance"] == 300 and not db.open_trades()
