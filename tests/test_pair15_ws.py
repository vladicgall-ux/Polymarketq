import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, pair15_ws
from app.bot import TelegramUI
from app.db import DB
from app.research15 import Research15
from app.runtime import Runtime
from app.settings import Settings

START = 1800
T = START * 1000 + 500


def book(token, t, price, size=10):
    return {"event_type": "book", "asset_id": token, "timestamp": str(t),
            "asks": [{"price": str(price), "size": str(size)}]}


def delta(t, *levels):
    return {"event_type": "price_change", "timestamp": str(t), "price_changes": [
        {"asset_id": token, "side": side, "price": str(price), "size": str(size), "best_ask": str(best)}
        for token, side, price, size, best in levels
    ]}


def watcher(fee=(.05, 1)):
    return pair15_ws.Watch(START, ("u", "d"), fee)


def test_raw_gap_lost_to_fees_and_book_batch_never_mixes_intermediate_state():
    w = watcher()
    w.ingest(book("u", T, .54), T)
    assert w.tallies["updates"] == 0
    w.ingest(book("d", T+10, .44), T+10)
    assert [w.tallies[p+"_count"] for p in pair15_ws.PHASES] == [1, 0, 0]
    # First delete the old ask, then set a new one; only final state is observed.
    w.ingest(delta(T+20, ("d", "SELL", .44, 0, .41), ("d", "SELL", .41, 10, .41)), T+20)
    assert [w.tallies[p+"_count"] for p in pair15_ws.PHASES] == [1, 1, 1]
    assert w.tallies["updates"] == 2


def test_depth_reserve_and_updates_stop_episode():
    w = watcher((0, 1))
    w.ingest([book("u", T, .49, 4), book("d", T, .507)], T)
    assert w.tallies["updates"] == 1 and not w.tallies["has_depth"]
    w.ingest(delta(T+100, ("u", "SELL", .49, 10, .49)), T+100)
    assert w.tallies["fee_count"] == 1 and not w.tallies["net_count"]
    w.ingest(delta(T+600, ("d", "SELL", .507, 0, 1.)), T+600)
    assert w.tallies["fee_max"] == 500 and w.tallies["fee_cut"] == 0
    assert w.tallies["fee_250"] == 1 and w.tallies["fee_1000"] == 0


def test_duration_capped_by_older_side_and_disconnect_resets_both_books():
    w = watcher()
    w.ingest([book("u", T, .40), book("d", T, .40)], T)
    w.ingest(delta(T+1500, ("u", "BUY", .30, 10, .40)), T+1500)
    w.advance(T+5000)
    assert w.tallies["covered_ms"] == w.tallies["net_max"] == 2000
    assert w.tallies["net_cut"] == 1 and w.tallies["net_5000"] == 0
    w.disconnect(T+5000)
    w.ingest(book("d", T+5100, .40), T+5100)
    assert w.tallies["net_count"] == 1


def test_duration_reaches_five_seconds_when_both_books_remain_fresh():
    w = watcher()
    w.ingest([book("u", T, .40), book("d", T, .40)], T)
    for age in (1000, 2000, 3000, 4000, 5000):
        w.ingest(delta(T+age, ("u", "SELL", .40, 10, .40), ("d", "SELL", .40, 10, .40)), T+age)
    w.ingest(book("d", T+5200, .70), T+5200)
    assert w.tallies["net_5000"] == 1 and w.tallies["net_max"] == 5200


def test_rejects_stale_or_divergent_feed():
    w = watcher()
    with pytest.raises(ValueError, match="stale"):
        w.ingest(book("u", T, .40), T+2000)
    w.ingest([book("u", T+2100, .40), book("d", T+2100, .40)], T+2100)
    with pytest.raises(ValueError, match="mismatch"):
        w.ingest(delta(T+2101, ("d", "BUY", .30, 10, .20)), T+2101)


def test_separate_aggregate_upserts_without_creating_main_db(tmp_path, monkeypatch):
    monkeypatch.setattr(pair15_ws.time, "time", lambda: START + 60)
    research = Research15(tmp_path/"main.sqlite3")
    feed = pair15_ws.Pair15WS(research)
    w = watcher()
    w.ingest([book("u", T, .40), book("d", T, .40)], T)
    feed.save("BTC", START, w.tallies)
    w.disconnect(T+1000)
    feed.save("BTC", START, w.tallies)
    output = feed.report()
    assert "BTC · рынков 1" in output
    assert "без расходов 1, с комиссиями 1, с комиссиями и резервом 1" in output
    assert "1 / 1 / 0" in output
    assert not research.path.exists() and not (tmp_path/"main.sqlite3").exists()


def test_socket_sends_public_subscription_and_reads_real_event_shape(tmp_path, monkeypatch):
    async def run():
        monitor = pair15_ws.Pair15WS(Research15(tmp_path/"main.sqlite3"))
        w = watcher()
        clock = iter([T, T, T, T, T+1, w.end_ms, w.end_ms])
        monkeypatch.setattr(pair15_ws, "now_ms", lambda: next(clock))
        ws = SimpleNamespace(send=AsyncMock(), recv=AsyncMock(return_value=json.dumps([
            book("u", T, .4), book("d", T, .4),
        ])))

        class Connection:
            async def __aenter__(self):
                return ws

            async def __aexit__(self, *_):
                pass

        def connect(url, **kwargs):
            assert url == pair15_ws.URL and "additional_headers" not in kwargs
            return Connection()

        monkeypatch.setattr(pair15_ws, "connect", connect)
        await monitor._session("BTC", START, w)
        sent = ws.send.call_args.args[0]
        assert json.loads(sent) == {"type": "market", "assets_ids": ["d", "u"]}
        assert w.tallies["net_count"] == 1 and monitor.last["BTC"] == T+1
    asyncio.run(run())


def test_telegram_ws_report(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path/"main.sqlite3", 300)
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.pair15_ws = pair15_ws.Pair15WS(Research15(db.path), enabled=False)
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "paper15ws_report")
        try:
            m = SimpleNamespace(answer=AsyncMock())
            await handler(m)
            assert "WebSocket · сбор выключен · PAPER" in m.answer.call_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())


@pytest.mark.parametrize("source,receive,reason", [
    (T+1, T, "future"), (START*1000-1, T, "pre_window"),
    (T, T+2000, "stale"),
])
def test_diagnostic_timestamp_reasons(source, receive, reason):
    w = watcher()
    with pytest.raises(pair15_ws.BookReject) as exc:
        w.ingest(book("u", source, .4), receive)
    assert pair15_ws.reconnect_reason(exc.value) == reason
    assert not w.books and not w.tallies["updates"]


def test_connected_time_includes_missing_pair_but_not_disconnect():
    w = watcher()
    w.begin(T)
    w.ingest(book("u", T, .4), T)
    w.ingest(book("d", T+500, .4), T+500)
    w.disconnect(T+5000)
    w.advance(T+6000)
    assert w.tallies["connected_ms"] == 5000
    assert w.tallies["connected_covered_ms"] == 1500
    assert w.tallies["covered_ms"] == 1500
    w.begin(T+7000)
    w.disconnect(T+8000)
    assert w.tallies["connected_ms"] == 6000


def test_old_rollup_not_subtracted_from_new_coverage(tmp_path, monkeypatch):
    monkeypatch.setattr(pair15_ws.time, "time", lambda: START+60)
    feed = pair15_ws.Pair15WS(Research15(tmp_path/"main.sqlite3"))
    feed.save("BTC", START, {"covered_ms": 60000, "reconnects": 10, "updates": 1})
    feed.run_id = "new"
    feed.save("BTC", START, {"diagnostic_version": 1, "covered_ms": 30000,
                            "connected_ms": 60000, "connected_covered_ms": 30000,
                            "reconnects": 2, "reconnect_ask": 2})
    report = feed.report()
    assert "покрытие 1.5 мин, переподключений 12" in report
    assert "соединение 1.0 мин, обе стороны свежие 0.5 мин; без свежей пары 0.5 мин" in report
    assert "расхождение лучшей цены: 2" in report


def test_buy_only_messages_cannot_extend_ask_lifetime():
    w = watcher()
    w.ingest([book("u", T, .40), book("d", T, .40)], T)
    for age in range(1000, 6001, 1000):
        w.ingest(delta(T+age, ("u", "BUY", .30, 10, .40), ("d", "BUY", .30, 10, .40)), T+age)
    assert w.tallies["covered_ms"] == w.tallies["net_max"] == 2000
    assert w.tallies["net_5000"] == 0
