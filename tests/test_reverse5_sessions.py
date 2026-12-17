import asyncio
from datetime import datetime
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, reverse5_alerts as alerts, reverse5_sessions as s
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def row(start, winner="down", *, state="normal", move=.0, size=50, known=None):
    known = start + 310 if known is None else known
    base = start * 1000
    def snap(t, ask):
        return json.dumps({"vol5": [state, "up"], "up_asks": [[1.02 - ask, 50]],
                           "down_asks": [[ask, size]], "fee_schedule": [.05, 1],
                           "book_seen_ms": {"up": base+t, "down": base+t}})
    return "BTC", base, {75000: snap(75000, .42), 81000: snap(81000, .42 + move)}, winner, known


def test_dynamic_sizes_only_after_known_and_uses_actual_stakes():
    start = s.START
    a = row(start, known=start + 401)
    b = row(start + 300)   # closed result of a still unavailable at b's entry
    c = row(start + 600, "up")
    events, balance, opened, dd, skips = s.replay([a, b, c], start + 950, dynamic=True)
    expected_next = 9.32   # 3% of about $310.90, rounded down to cents
    assert [e.kind for e in events] == ["open", "close", "open", "close"]
    assert events[0].stake == 9.
    assert events[2].stake == pytest.approx(expected_next)
    assert events[3].pnl == -events[2].stake
    assert balance == pytest.approx(300 + events[1].pnl + events[3].pnl)
    assert dd == pytest.approx(events[2].stake) and opened is None
    assert skips["предыдущая позиция не рассчитана"] == 1


def test_protection_uses_pre_entry_observations_and_leaves_baseline_intact():
    start = s.START
    rows = [row(start, state="high"), row(start+300, move=.01),
            row(start+600, "up", move=.005)]
    ctrl, *_ = s.replay(rows, start+1000, dynamic=True)
    safe, _, _, _, skips = s.replay(rows, start+1000, dynamic=True, protected=True)
    assert [e.start for e in ctrl if e.kind == "open"] == [r[1] for r in rows]
    assert [e.start for e in safe if e.kind == "open"] == [rows[-1][1]]
    assert skips["высокая волатильность"] == 1
    assert skips["цена ухудшилась на ≥1¢"] == 1
    assert safe[1].pnl == -9


def test_session_uses_new_york_clock_and_excludes_weekend():
    def at(day, h, m):
        return int(datetime(2026, 12, day, h, m, tzinfo=s.NY).timestamp() * 1000)
    assert s.session(at(17, 9, 29)) == s.SESSIONS[0]
    assert s.session(at(17, 9, 30)) == s.SESSIONS[1]
    assert s.session(at(17, 10, 30)) == s.SESSIONS[2]
    assert s.session(at(17, 16, 0)) == s.SESSIONS[3]
    assert s.session(at(19, 9, 30)) == s.SESSIONS[4]


def test_alert_replay_closes_prior_open_but_does_not_backfill(tmp_path, monkeypatch):
    begin = s.START
    monkeypatch.setattr(s, "rows_for", lambda *_: [row(begin)])
    found = alerts.recent_events("unused", begin+315, (begin+200)*1000)
    assert len(found) == 1 and found[0].kind == "close"
    assert "DOWN" in s.fmt_event(found[0]) and "Свободно" in s.fmt_event(found[0])
    path = tmp_path / "alerts.sqlite3"
    assert alerts.claim(path, found[0].key)
    assert not alerts.claim(path, found[0].key)


def test_new_report_route_preserves_account(tmp_path, monkeypatch):
    now = s.START + 320
    db = DB(tmp_path / "test.db", 300)
    db.pause(True)
    monkeypatch.setattr(s, "rows_for", lambda *_: [row(s.START)])
    monkeypatch.setattr(config, "TOKEN", "123:test-only")
    monkeypatch.setattr("time.time", lambda: now)
    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "btc5sessions_report")
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    output = asyncio.run(simulate())
    assert "Контроль $9" in output and "3% с защитой" in output and "DOWN" in output
    assert db.state()["balance"] == 300 and db.state()["paused"] and not db.open_trades()


def test_private_notifier_formats_open_and_close_without_duplicates(tmp_path, monkeypatch):
    begin = s.START
    monkeypatch.setattr(s, "rows_for", lambda *_: [row(begin)])
    path = tmp_path / "events.sqlite3"
    ui = SimpleNamespace(admin_id=lambda: 123, notify=AsyncMock(return_value=True))
    async def simulate():
        await alerts.notify_recent("unused", path, ui, begin+100, begin*1000)
        await alerts.notify_recent("unused", path, ui, begin+315, begin*1000)
        await alerts.notify_recent("unused", path, ui, begin+316, begin*1000)
    asyncio.run(simulate())
    assert ui.notify.await_count == 2
    opened, closed = (call.args for call in ui.notify.await_args_list)
    assert "Вход" in opened[0] and "DOWN" in opened[0] and "291.00" in opened[0]
    assert "Победа" in closed[0] and "сделка $+" in closed[0]
    assert opened[1].endswith(f"btc-updown-5m-{begin}")


def test_venues_overlap_lunch_and_holiday_hours():
    from datetime import timezone
    def at(day, h, m):
        return int(datetime(2026, 12, day, h, m, tzinfo=timezone.utc).timestamp() * 1000)
    assert s.venues(at(18, 2, 0)) == (True, True, False, False)
    assert s.venues(at(18, 4, 30)) == (False, False, False, False)
    assert s.venues(at(18, 7, 30)) == (False, True, False, False)
    assert s.venues(at(18, 8, 1)) == (False, False, True, False)
    assert s.venues(at(18, 14, 30)) == (False, False, True, True)
    assert s.venues(at(18, 17, 0)) == (False, False, False, True)
    assert s.venues(at(19, 14, 30)) == (False, False, False, False)
    assert s.venues(at(24, 5, 1)) == (True, False, False, False)
    assert s.venues(at(24, 12, 31)) == (False, False, False, False)
