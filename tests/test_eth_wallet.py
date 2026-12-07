import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import config, edge, eth_wallet
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_oracle_learning import series


def record(db, index, *, outcome=False, rows=(1, 2)):
    window = series(index)
    for i in rows:
        row = window[i]
        features = row["features"]
        features["btc_impulse_bps"] = -4000 if index % 2 else 4000
        features["binance_flow"] = {"imbalance": 1 if index % 2 else -1, "trades": 80}
        db.log_market(row["slug"], "ETH", row["end_ts"], features["elapsed"],
                      row["observed_ms"], row["p_up"], json.dumps(features))
    if outcome:
        row = window[0]
        db.finalize_market_log(row["slug"], row["end_ts"], row["known_ts"], row["winner"])
    return window


def test_wallet_runs_on_pause_with_delayed_fill_and_persists(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 350)
    db.pause(True)
    wallet = eth_wallet.EthWallet(db)
    assert "0/50" in wallet.start(1_800_000_000)
    for i in range(60):
        record(db, i, outcome=True)
    in_progress = record(db, 60)
    now = in_progress[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    assert "Отдельные $300" in wallet.start(now)
    wallet.tick(in_progress[2]["observed_ms"] // 1000)
    assert "Исполнено 0/0" in wallet.report()

    first = record(db, 61)
    signal_at = first[1]["observed_ms"] // 1000
    fill_at = first[2]["observed_ms"] // 1000
    wallet.tick(signal_at + 4)
    assert "свободно $300.00" in wallet.report()
    wallet.tick(fill_at)
    wallet.tick(fill_at + 1)
    assert "свободно $291.00" in wallet.report()
    with db._ro() as c:
        trade = c.execute("SELECT * FROM eth_wallet_windows").fetchone()
        assert trade["stake"] == 9
        assert trade["side"] == "up"
        assert trade["fill_ms"] == first[2]["observed_ms"]
        expected = edge.fill(first[2], "up", .03, stake=9)
        assert trade["shares"] == pytest.approx(expected["shares"])

    reopened = eth_wallet.EthWallet(DB(db.path, 350))
    assert "Баланс не сброшен" in reopened.start(fill_at)
    assert "Открыта UP" in reopened.report()
    second = record(db, 62)
    reopened.tick(second[2]["observed_ms"] // 1000)
    assert "Исполнено 1/1" in reopened.report()
    db.finalize_market_log(first[0]["slug"], first[0]["end_ts"], second[2]["observed_ms"] // 1000 + 1, "Up")
    reopened.tick(second[2]["observed_ms"] // 1000 + 4)
    assert "Исполнено 1/2" in reopened.report()  # No backdate before the previous trade settled.
    assert "Без лучшей сделки: $+0.00" in reopened.report()
    assert db.state()["balance"] == 350 and db.state()["paused"] and not db.open_trades()


def test_wallet_misses_stale_quote_and_cannot_reopen_after_stop(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    wallet = eth_wallet.EthWallet(db)
    wallet.start(now)
    first = record(db, 61, rows=(1,))
    wallet.tick(first[1]["observed_ms"] // 1000 + 13)
    assert "Исполнено 0/1" in wallet.report()
    assert "нет снимка в срок: 1" in wallet.report()
    assert "свободно $300.00" in wallet.report()
    wallet.stop()
    second = record(db, 62)
    wallet.tick(second[2]["observed_ms"] // 1000)
    assert "остановлен" in wallet.report() and "Исполнено 0/1" in wallet.report()


def test_telegram_routes_eth_wallet_commands(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(config, "TOKEN", "123456:example")
        db = DB(tmp_path / "paper.db", 300)
        settings = Settings(db)
        settings.set("assets", "ETH")
        ui = TelegramUI(db, settings, Runtime())
        ui.eth_wallet = eth_wallet.EthWallet(db)
        ui.eth_wallet4 = eth_wallet.EthWallet(db, parallel=True)
        ui.eth_wallet2 = eth_wallet.EthWallet(db, band=True)
        handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "eth_wallet_command")
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            for name, response in (("ethpaper", "не запущен"), ("ethpaper_start", "0/50"),
                                   ("ethpaper_stop", "Активного теста"),
                                   ("ethpaper4", "/ethpaper4_start"), ("ethpaper4_start", "/ethpaper_start"),
                                   ("ethpaper4_stop", "Активного теста"),
                                   ("ethpaper2", "/ethpaper2_start"), ("ethpaper2_start", "0/50"),
                                   ("ethpaper2_stop", "Активного теста"),
                                   ("ethpaper2_trades", "Виртуальных сделок пока нет")):
                await handler(msg, SimpleNamespace(command=name))
                assert response in msg.answer.call_args.args[0]
        finally:
            await ui.bot.session.close()
    asyncio.run(run())


def test_unresolved_position_refunded_separately_after_polling_horizon(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    wallet = eth_wallet.EthWallet(db)
    wallet.start(now)
    first = record(db, 61)
    wallet.tick(first[2]["observed_ms"] // 1000)
    wallet.stop()
    wallet.tick(first[0]["end_ts"] + 86399)
    assert "Открыта UP" in wallet.report()
    wallet.tick(first[0]["end_ts"] + 86400)
    assert "свободно $300.00" in wallet.report()
    assert "ставка возвращена: 1" in wallet.report() and "закрыто 0" in wallet.report()


def test_previous_database_upgrade_exposes_no_signal_and_preserves_account(tmp_path):
    db = DB(tmp_path / "paper.db", 350)
    db.pause(True)
    with db._tx() as c:
        c.execute("CREATE TABLE eth_wallet(id INTEGER PRIMARY KEY, starts INTEGER, active INTEGER, weights TEXT, cash REAL)")
        c.execute("INSERT INTO eth_wallet VALUES (1, 1800000000, 1, '[0,0,0,0]', 291)")
        c.execute("CREATE TABLE eth_wallet_windows(window_end INTEGER PRIMARY KEY, slug TEXT, status TEXT, "
                  "side TEXT, stake REAL, shares REAL, fill_ms INTEGER, pnl REAL, release_ms INTEGER)")
        c.execute("INSERT INTO eth_wallet_windows(window_end,slug,status) VALUES "
                  "(1800000300,'a','NO_SIGNAL'), (1800000600,'b','MISSED')")
    wallet = eth_wallet.EthWallet(db)
    text = wallet.report()
    assert "Окон с записью: 2 · оценено: 2 · без сигнала: 1" in text
    assert "Исполнено 0/1" in text
    assert "причина раньше не сохранялась: 1" in text
    assert "свободно $291.00" in text
    assert db.state()["balance"] == 350 and db.state()["paused"]


def test_reports_missing_coverage_once_after_entry_deadline(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    wallet = eth_wallet.EthWallet(db)
    wallet.start(now)
    first = record(db, 61)
    with db._tx() as c:
        for row in c.execute("SELECT slug,bucket,snapshot FROM market_log WHERE slug=?", (first[0]["slug"],)).fetchall():
            f = json.loads(row["snapshot"])
            del f["btc_impulse_bps"]
            c.execute("UPDATE market_log SET snapshot=? WHERE slug=? AND bucket=?",
                      (json.dumps(f), row["slug"], row["bucket"]))
    deadline = first[0]["end_ts"] - 300 + eth_wallet.LAST_TICK_FOR_ENTRY
    wallet.tick(deadline)
    assert "Окон с записью: 0" in wallet.report()
    wallet.tick(deadline + 1)
    wallet.tick(deadline + 2)
    result = wallet.report()
    assert "Окон с записью: 1 · оценено: 0 · без сигнала: 0" in result
    assert "нет замера BTC для сопоставимости: 1" in result
    assert "Исполнено 0/0" in result


def test_reports_late_worker_without_backdating_fill(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    wallet = eth_wallet.EthWallet(db)
    wallet.start(now)
    first = record(db, 61)
    wallet.tick(first[0]["end_ts"] - 30)
    assert "данные были, но решение в срок не записано: 1" in wallet.report()
    assert "свободно $300.00" in wallet.report()


def test_wallet_reports_gap_to_threshold_for_new_no_signal(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    wallet = eth_wallet.EthWallet(db)
    wallet.start(now)
    first = record(db, 61)
    monkeypatch.setattr(eth_wallet.oracle_learning, "predict", lambda *args: .55)
    wallet.tick(first[1]["observed_ms"] // 1000)
    report = wallet.report()
    assert "недостаточное преимущество после расходов: 1" in report
    assert "при пороге 6.00 п.п.; не хватило" in report
    assert "Исполнено 0/0" in report and "свободно $300.00" in report


@pytest.mark.parametrize(("asks", "reason"), [
    ([[.50, .1]], "недостаточная глубина для ставки"),
    ([[.92, 1000]], "расчётная цена вне 10–90¢"),
    ([[.51, 1000]], "недостаточное преимущество после расходов"),
])
def test_signal_reason_keeps_furthest_gate(asks, reason):
    row = series(61)[1]
    row["features"].update(up_asks=asks, down_asks=[[.50, .1]])
    candidate, why, best = edge.signal_diagnostics(row, lambda _: .54, stake=9)
    assert candidate is None and why == reason
    assert (best is not None) == reason.startswith("недостаточное преимущество")
    assert edge.select_signal(row, lambda _: .54, stake=9) is None


def test_parallel_four_has_independent_balance_and_same_model(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 350)
    db.pause(True)
    six = eth_wallet.EthWallet(db)
    four = eth_wallet.EthWallet(db, parallel=True)
    for i in range(60):
        record(db, i, outcome=True)
    partial = record(db, 60)
    now = partial[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    assert "/ethpaper_start" in four.start(now)
    six.start(now - 300)
    # A model prediction that passes both initial filters but only +4 after costs.
    monkeypatch.setattr(eth_wallet.oracle_learning, "predict", lambda *args: .60)
    assert "+4 п.п." in four.start(now)
    four.tick(partial[2]["observed_ms"] // 1000)
    assert "Окон с записью: 0" in four.report()
    first = record(db, 61)
    fill_at = first[2]["observed_ms"] // 1000
    six.tick(fill_at)
    four.tick(fill_at)
    assert "Исполнено 0/1" in six.report() and "свободно $300.00" in six.report()
    assert "Исполнено 1/1" in four.report() and "свободно $291.00" in four.report()
    with db._ro() as c:
        six_weights = c.execute("SELECT weights FROM eth_wallet").fetchone()[0]
        four_weights = c.execute("SELECT weights FROM eth_wallet4").fetchone()[0]
        assert six_weights == four_weights
    reopened = eth_wallet.EthWallet(DB(db.path, 350), parallel=True)
    assert "свободно $291.00" in reopened.report()
    assert "Баланс не сброшен" in reopened.start(fill_at)
    reopened.stop()
    db.finalize_market_log(first[0]["slug"], first[0]["end_ts"], first[0]["known_ts"], "Up")
    reopened.tick(first[0]["known_ts"] + 1)
    assert "остановлен" in reopened.report() and "закрыто 1" in reopened.report()
    assert "остановлен" not in six.report() and "свободно $300.00" in six.report()
    assert db.state()["paused"] and db.state()["balance"] == 350


def test_parallel_fails_if_only_initial_price_passes(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    six = eth_wallet.EthWallet(db)
    six.start(now)
    four = eth_wallet.EthWallet(db, parallel=True)
    four.start(now)
    monkeypatch.setattr(eth_wallet.oracle_learning, "predict", lambda *args: .58)
    window = record(db, 61)
    four.tick(window[2]["observed_ms"] // 1000)
    assert "Исполнено 0/1" in four.report()
    assert "эдж после расходов ниже порога" in four.report()


def test_band_wallet_uses_only_new_known_outcomes_and_preserves_other_balances(tmp_path, monkeypatch):
    db = DB(tmp_path / "paper.db", 350)
    db.pause(True)
    for i in range(60):
        record(db, i, outcome=True)
    partial = record(db, 60)
    now = partial[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    six, four, band = eth_wallet.EthWallet(db), eth_wallet.EthWallet(db, parallel=True), eth_wallet.EthWallet(db, band=True)
    six.start(now)
    four.start(now)
    assert "+2 п.п." in band.start(now)
    band.tick(partial[2]["observed_ms"] // 1000)
    assert "Окон с записью: 0" in band.report()
    current = record(db, 61)
    signal_at = current[1]["observed_ms"] // 1000
    # Label known only in the signal's whole second: this must not train this prediction.
    db.finalize_market_log(partial[0]["slug"], partial[0]["end_ts"], signal_at, "Up")
    trained = []
    def fit(samples):
        trained.append(len(samples))
        return 0, 0, 0, 0
    monkeypatch.setattr(eth_wallet.oracle_learning, "fit", fit)
    monkeypatch.setattr(eth_wallet.oracle_learning, "predict", lambda *args, **kwargs: .62)
    band.tick(signal_at)
    band.tick(current[2]["observed_ms"] // 1000)
    assert trained == [60]
    assert "Исполнено 1/1" in band.report() and "свободно $291.00" in band.report()
    assert "свободно $300.00" in six.report() and "свободно $300.00" in four.report()
    assert db.state()["paused"] and db.state()["balance"] == 350


@pytest.mark.parametrize(("price", "fills"), [(.399999, False), (.40, True), (.599999, True), (.60, False)])
def test_band_filters_all_in_price_after_delay(tmp_path, monkeypatch, price, fills):
    db = DB(tmp_path / "paper.db", 300)
    for i in range(60):
        record(db, i, outcome=True)
    now = series(60)[1]["observed_ms"] // 1000
    monkeypatch.setattr(eth_wallet.time, "time", lambda: now)
    band = eth_wallet.EthWallet(db, band=True)
    band.start(now)
    window = record(db, 61)
    stamp = window[2]["observed_ms"]
    monkeypatch.setattr(eth_wallet.oracle_learning, "predict", lambda *args, **kwargs: .62)
    monkeypatch.setattr(edge, "replay_fill",
                        lambda *a, **k: ({"break_even": price, "observed_ms": stamp, "shares": 9 / price}, None))
    band.tick(stamp // 1000)
    assert ("Исполнено 1/1" in band.report()) is fills
    assert ("вне 40–<60¢: 1" in band.report()) is not fills


def test_band_trade_history_is_read_only_and_excludes_other_ledgers(tmp_path):
    db = DB(tmp_path / "paper.db", 350)
    db.pause(True)
    wallet = eth_wallet.EthWallet(db, band=True)
    other = eth_wallet.EthWallet(db)
    with db._tx() as c:
        sql = "INSERT INTO {} (window_end, slug, status, side, stake, shares, fill_ms, pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        for i, status, result in ((1, "VOID", None), (2, "CLOSED", -9), (3, "CLOSED", 9),
                                  (4, "OPEN", None), (5, "MISSED", None)):
            c.execute(sql.format(wallet._windows), (i, f"eth-updown-5m-{i}", status, "up", 9, 18, i * 1000, result))
        c.execute(sql.format(other._windows), (1, "another-wallet", "CLOSED", "down", 9, 18, 1000, 9))
    before = (tmp_path / "paper.db").read_bytes()
    output = wallet.trades_report()
    assert "открыта, ждём исход" in output and "выигрыш: $+9.00" in output and "проигрыш: $-9.00" in output
    assert "ставка возвращена" in output and output.count("50.00¢ с комиссией") == 4
    assert output.index("eth-updown-5m-4") < output.index("eth-updown-5m-1")
    assert "https://polymarket.com/event/eth-updown-5m-1" in output
    assert "eth-updown-5m-5" not in output and "another-wallet" not in output
    assert (tmp_path / "paper.db").read_bytes() == before and db.state()["paused"]
