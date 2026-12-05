import asyncio
from types import SimpleNamespace
from io import BytesIO

from PIL import Image

from app.db import DB
from app import latency
from app.trade_card import render_trade_card


def test_replay_does_not_skip_the_first_eligible_but_adverse_frame():
    data = {"frames": [[230, [[.5, 100]]], [300, [[.85, 100]]], [450, [[.5, 100]]],
                       [1073, [[.51, 100]]]], "fee_schedule": [0.05, 1],
            "slippage": 0.01, "stake": 10, "max_price": 0.9, "probability": .8, "needed": .06}
    assert latency.replay_fill(data, 250) is None
    assert latency.replay_fill(data, 1000) is not None
    assert latency.replay_fill(data, 5000) is None


def test_signal_frames_are_recorded_once_and_use_token_update_times(tmp_path, monkeypatch):
    async def go():
        monkeypatch.setattr(latency, "CAPTURE_AFTER", .01)
        db = DB(tmp_path / "signals.db", 100)
        t = {"slug": "btc", "asset": "BTC", "side": "Up", "token": "U", "entry": .50, "shares": 20,
             "stake": 10, "fee": 0, "opened_ts": 3, "end_ts": 300}
        t["id"] = db.open_trade(t)
        track = latency.LatencyTracker(db)
        track.add_frame("BTC", 9.99, {"U": (9.99, [(0.5, 100)])})
        cfg = {"fee_schedule": [0.05, 1], "slippage": .01, "max_price": .90}
        track.capture(t, 10, "U", SimpleNamespace(p=.8, need=.06), cfg, 10)
        track.add_frame("BTC", 10.003, {"U": (10.002, [(0.5, 100)])})
        track.add_frame("BTC", 10.006, {"U": (10.002, [(0.5, 100)])})
        await asyncio.gather(*list(track.tasks))
        db.close_trade(t["id"], "Up", True, 350)
        rows = db.signal_frame_rows(0)
        import json
        assert [x[0] for x in json.loads(rows[0]["frames"])["frames"]] == [-10, 2]
        assert "Записей 1" in latency.report(rows, track.metrics_snapshot(), ["BTC"])
        await track.stop()
    asyncio.run(go())


def test_win_and_loss_cards_are_distinct_pngs():
    trade = dict(id=42, asset="BTC", side="Up", entry=.5, stake=15)
    win = render_trade_card(trade, "Up", 12.46, 634.46)
    loss = render_trade_card(dict(trade, asset="ETH"), "Down", -15, 607)
    assert win != loss
    for data in (win, loss):
        with Image.open(BytesIO(data)) as card:
            assert card.format == "PNG" and card.size == (1080, 648)
            assert len(data) < 400_000


def test_result_card_russian_labels_and_brand():
    from unittest.mock import patch
    from PIL import ImageDraw
    from app.trade_card import BRAND, font

    assert BRAND == "Gallyam AI PolyMarket"
    drawn = []
    original = ImageDraw.ImageDraw.text

    def track(draw, xy, text, *args, **kwargs):
        drawn.append(text)
        return original(draw, xy, text, *args, **kwargs)

    trade = dict(id=42, asset="BTC", side="Up", entry=.5, stake=15)
    with patch.object(ImageDraw.ImageDraw, "text", track):
        render_trade_card(trade, "Down", -15, 607)
    assert {BRAND, "BTC  /  ВВЕРХ", "ВНИЗ", "РЕЗУЛЬТАТ СДЕЛКИ", "УБЫТОК"} <= set(drawn)
    # A missing glyph in a font maps both Cyrillic characters to the same mask.
    assert bytes(font(22).getmask("Ж")) != bytes(font(22).getmask("Ф"))


def test_report_compares_delays_only_on_common_signals():
    import json
    from app.execution import simulate_buy

    def row(stake, prices, *, won=True, status="CLOSED"):
        data = {"frames": [[ms, [[p, 1000]]] for ms, p in prices],
                "fee_schedule": [0.05, 1], "slippage": .01, "stake": stake,
                "max_price": .90, "probability": .80, "needed": .06}
        return dict(frames=json.dumps(data), side="Up", outcome="Up" if won else "Down", status=status)

    both = [(250, .4), (1000, .45), (5000, .5)]
    rows = [row(20, both), row(10, both, won=False), row(15, [(250, .6)], won=False),
            row(30, both, status="OPEN")]
    lines = latency.report(rows, {}, []).splitlines()
    assert any(line.startswith("250 мс: 3/3 исполнений") for line in lines)
    assert any(line.startswith("5000 мс: 2/3 исполнений") for line in lines)
    assert "Одни и те же сигналы · исполнены на всех трёх задержках: 2/3" in lines
    for delay, price in both:
        payout = simulate_buy([(price, 1000)], 20, 0, .01, [.05, 1])["shares"]
        pnl = payout - 30
        assert f"{delay} мс: P/L ${pnl:+.2f} · ROI {pnl/30:+.1%}" in lines
    assert "Нет общей выборки" in latency.report([rows[2]], {}, [])


def test_spot_duration_is_grouped_by_the_candle_price_source():
    from app.feeds import AGG_TRADE_SOURCE

    async def go():
        tracker = latency.LatencyTracker(None)

        async def agg(_asset):
            return [{"source": AGG_TRADE_SOURCE}]

        async def candle(_asset):
            return [{"source": "Binance WS"}]

        await tracker.measure_spot("ETH", agg)
        await tracker.measure_spot("ETH", candle)
        timings = tracker.metrics_snapshot()
        assert len(timings["ETH"]["spot_candles"]) == 2
        lines = latency.report([], timings, ["ETH"])
        assert "свечи/спот · aggTrade:" in lines
        assert "свечи/спот · kline (включая REST):" in lines

    asyncio.run(go())
