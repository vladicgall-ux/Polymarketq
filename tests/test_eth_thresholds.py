import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import config, edge, eth_thresholds as thresholds
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_eth_wallet import record


def test_thresholds_same_windows_and_costs_without_changing_db(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path, 300)
    db.pause(True)
    cases = [record(db, i, outcome=True) for i in range(90)]
    now = cases[-1][0]["known_ts"] + 100
    before = path.read_bytes()
    monkeypatch.setattr(thresholds.oracle_learning, "predict", lambda *args, **kwargs: .60)
    result = thresholds.report(path, now)
    assert "проверено 40 общих окон" in result
    assert "+2 п.п.: 40/40" in result and "+4 п.п.: 40/40" in result
    assert "+6 п.п.: 0/40" in result
    assert "эдж после расходов ниже порога (40)" in result
    assert "без лучшей" in result and "Ранняя / поздняя половина:" in result
    assert db.state()["paused"] and path.read_bytes() == before


def test_comparison_excludes_outcomes_known_in_prediction_second_and_duplicates(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    cases = [record(db, i, outcome=True) for i in range(52)]
    for window in cases:
        for i in (1, 2):
            window[i]["features"].update(binance_flow={"imbalance": .8, "trades": 20}, btc_impulse_bps=1)
    cases[0][1]["known_ts"] = cases[50][1]["observed_ms"] // 1000
    monkeypatch.setattr(thresholds.oracle_learning, "predict", lambda *args, **kwargs: .60)
    n, results = thresholds.compare([*reversed(cases), cases[-1]])
    assert (n, len(results)) == (52, 1)
    assert results[0][.02][0] and results[0][.02][1] > 0
    assert results[0][edge.MIN_EDGE][0] and results[0][edge.MIN_EDGE][1] is None


def test_telegram_command_returns_read_only_report(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path / "paper.db", 300)
        ui = TelegramUI(db, Settings(db), Runtime())
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "eth_threshold_report")
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            await handler(msg, SimpleNamespace(command="eththresholds"))
            assert "проверено 0 общих окон" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="ethmodels"))
            assert "/ethpaper4_start" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="ethprices"))
            assert "разбивка по цене входа" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="ethpace"))
            assert "частота входов PAPER" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="btcpapercheck"))
            assert "BTC +2 · историческая проверка PAPER" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="ethdepth"))
            assert "глубина стакана PAPER" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="papercombo"))
            assert "общий PAPER-портфель" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="papercombocost"))
            assert "влияние исполнения" in msg.answer.call_args.args[0]
            assert "Одни и те же исполнения: 0/0" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="papersignal"))
            assert "точность на сигналах" in msg.answer.call_args.args[0]
            await handler(msg, SimpleNamespace(command="papercandidate"))
            assert "два новых кандидата" in msg.answer.call_args.args[0]
            assert not ui._thresholds_running
        finally:
            await ui.bot.session.close()
    asyncio.run(run())
