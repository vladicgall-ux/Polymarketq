"""Isolated forward-only ETH PAPER account; no exchange or order API."""
import asyncio
import json
import logging
import time
from datetime import datetime, timezone

from . import edge, flow_learning, oracle_learning, paper_learning

START = 300
STAKE_PCT = 0.03
log = logging.getLogger(__name__)


class EthWallet:
    def __init__(self, db):
        self.db = db
        with db._tx() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS eth_wallet (
                id INTEGER PRIMARY KEY CHECK(id=1), starts INTEGER NOT NULL,
                active INTEGER NOT NULL, weights TEXT NOT NULL, cash REAL NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS eth_wallet_windows (
                window_end INTEGER PRIMARY KEY, slug TEXT NOT NULL, status TEXT NOT NULL,
                side TEXT, stake REAL, shares REAL, fill_ms INTEGER, pnl REAL, release_ms INTEGER)""")

    def start(self, now):
        with self.db._ro() as c:
            if c.execute("SELECT 1 FROM eth_wallet").fetchone():
                return "Тест уже создан. Проверь /ethpaper. Баланс не сброшен."
            samples = []
            for window in paper_learning.windows_for(c, "ETH", now - 1):
                found = flow_learning.btc_snapshot(window)
                if found is None:
                    continue
                _, row, market, features = found
                if row["observed_ms"] < now * 1000:
                    samples.append((row["known_ts"], row["slug"], oracle_learning.market_logit(market),
                                    features[:4], row["winner"].lower() == "up"))
        weights = oracle_learning.fit([row[2:] for row in sorted(samples)[-oracle_learning.TRAIN_LIMIT:]])
        if weights is None:
            return f"Нужно ещё истории ETH: {len(samples)}/{oracle_learning.MIN_TRAIN} пригодных окон."
        # Start no earlier than the next boundary even if the historical query ran slowly.
        start = (max(now, int(time.time())) // edge.WINDOW_SECONDS + 1) * edge.WINDOW_SECONDS
        with self.db._tx() as c:
            inserted = c.execute("INSERT OR IGNORE INTO eth_wallet VALUES (1, ?, 1, ?, ?)",
                                 (start, json.dumps(weights), START)).rowcount
        if not inserted:
            return "Тест уже создан. Проверь /ethpaper. Баланс не сброшен."
        return f"ETH PAPER: старт с окна {_utc(start)}. Отдельные $300, ставка 3%, основной бот не меняется."

    def stop(self):
        with self.db._tx() as c:
            changed = c.execute("UPDATE eth_wallet SET active=0 WHERE id=1 AND active=1").rowcount
        return ("Новые входы ETH PAPER остановлены. Открытая позиция дождётся исхода."
                if changed else "Активного теста ETH PAPER нет.")

    def tick(self, now):
        with self.db._ro() as c:
            if not c.execute("SELECT 1 FROM eth_wallet WHERE active=1 OR EXISTS "
                             "(SELECT 1 FROM eth_wallet_windows WHERE status='OPEN')").fetchone():
                return
        with self.db._tx() as c:
            session = c.execute("SELECT * FROM eth_wallet WHERE id=1").fetchone()
            position = c.execute("SELECT * FROM eth_wallet_windows WHERE status='OPEN'").fetchone()
            cash = session["cash"]
            free_since_ms = 0
            if position:
                outcome = c.execute(
                    "SELECT winner,known_ts FROM market_log_outcomes WHERE slug=? AND known_ts>=? AND known_ts<?",
                    (position["slug"], position["window_end"], int(now))).fetchone()
                if outcome:
                    payout = position["shares"] if outcome["winner"].lower() == position["side"] else 0.0
                    status, pnl = "CLOSED", payout - position["stake"]
                    free_since_ms = (outcome["known_ts"] + 1) * 1000
                elif now >= position["window_end"] + 86400:
                    # Same horizon as outcome polling; refund rather than fabricate an outcome.
                    payout, status, pnl = position["stake"], "VOID", None
                    free_since_ms = int(now * 1000)
                else:
                    return
                cash += payout
                c.execute("UPDATE eth_wallet_windows SET status=?, pnl=?, release_ms=? WHERE window_end=?",
                          (status, pnl, free_since_ms, position["window_end"]))
                c.execute("UPDATE eth_wallet SET cash=? WHERE id=1", (cash,))
            window_start = int(now) // edge.WINDOW_SECONDS * edge.WINDOW_SECONDS
            elapsed = now - window_start
            if (not session["active"] or window_start < session["starts"] or cash <= 0
                    or not 60 <= elapsed <= 248):
                return
            end = window_start + edge.WINDOW_SECONDS
            if c.execute("SELECT 1 FROM eth_wallet_windows WHERE window_end=?", (end,)).fetchone():
                return
            rows = [{**dict(row), "features": json.loads(row["snapshot"])} for row in c.execute(
                "SELECT * FROM market_log WHERE asset='ETH' AND end_ts=? AND observed_ms<=? "
                "ORDER BY observed_ms, slug", (end, int(now * 1000)))]
            found = flow_learning.btc_snapshot(rows)
            if found is None:
                return
            _, signal, market, features = found
            free_since_ms = c.execute(
                "SELECT MAX(release_ms) FROM eth_wallet_windows WHERE release_ms>=?",
                (window_start * 1000,)).fetchone()[0] or 0
            # The BTC field is a coverage check only, as in the paired /learn cohort.
            # Its value never enters the baseline forecast.
            window = [row for row in rows if row["slug"] == signal["slug"]]
            signal_index = window.index(signal)
            slug = signal["slug"]
            stake = round(cash * STAKE_PCT, 2)
            prob = oracle_learning.predict(oracle_learning.market_logit(market), features[:4],
                                          json.loads(session["weights"]))
            candidate = edge.select_signal(signal, lambda _: prob, stake=stake) if stake > 0 else None
            if candidate is None:
                c.execute("INSERT INTO eth_wallet_windows(window_end,slug,status) VALUES (?,?,'NO_SIGNAL')",
                          (end, slug))
                return
            _, side, chance = candidate
            target_ms = signal["observed_ms"] + edge.PRIMARY_SCENARIO[0] * 1000
            if now * 1000 < target_ms + 7000 and not any(
                row["observed_ms"] >= target_ms for row in window[signal_index + 1:]
            ):
                return
            fill, _ = edge.replay_fill(window, signal_index, side, chance, *edge.PRIMARY_SCENARIO, stake=stake)
            # If a late poll/restart missed the execution, do not claim a stale fill.
            if (fill is None or fill["observed_ms"] < free_since_ms
                    or now * 1000 - fill["observed_ms"] > 12000):
                c.execute("INSERT INTO eth_wallet_windows(window_end,slug,status) VALUES (?,?,'MISSED')",
                          (end, slug))
                return
            c.execute("INSERT INTO eth_wallet_windows VALUES (?,?,'OPEN',?,?,?,?,NULL,NULL)",
                      (end, slug, side, stake, fill["shares"], fill["observed_ms"]))
            c.execute("UPDATE eth_wallet SET cash=? WHERE id=1", (cash - stake,))

    async def run(self):
        while True:
            try:
                await asyncio.to_thread(self.tick, time.time())
            except Exception:
                log.exception("Не удалось обновить отдельный счёт ETH PAPER")
            await asyncio.sleep(2)

    def report(self):
        with self.db._ro() as c:
            session = c.execute("SELECT * FROM eth_wallet").fetchone()
            if session is None:
                return "Отдельный счёт ETH PAPER не запущен. Для запуска: /ethpaper_start."
            rows = list(c.execute("SELECT * FROM eth_wallet_windows ORDER BY window_end"))
        pnls = [row["pnl"] for row in rows if row["status"] == "CLOSED"]
        staked = sum(row["stake"] for row in rows if row["status"] == "CLOSED")
        position = next((row for row in rows if row["status"] == "OPEN"), None)
        pnl = sum(pnls)
        wins = [value for value in pnls if value > 0]
        equity = peak = START
        drawdown = 0.0
        for value in pnls:
            equity += value
            peak = max(peak, equity)
            drawdown = max(drawdown, peak - equity)
        voids = sum(row["status"] == "VOID" for row in rows)
        trades = len(pnls) + int(position is not None) + voids
        misses = sum(row["status"] == "MISSED" for row in rows)
        status = "остановлен" if not session["active"] else (
            "ожидает начала" if time.time() < session["starts"] else "включён")
        lines = [
            f"ETH без импульса BTC · PAPER · {status} · с {_utc(session['starts'])}",
            f"Старт $300 · ставка 3% · свободно ${session['cash']:.2f}",
            f"Исполнено {trades}/{trades + misses} сигналов · закрыто {len(pnls)}",
            f"Результат ${pnl:+.2f} · просадка ${drawdown:.2f}"
            + (f" · ROI {pnl / staked:+.1%}" if staked else ""),
        ]
        if position:
            lines.append(f"Открыта {position['side'].upper()} · ставка ${position['stake']:.2f} · ждём исход.")
        if voids:
            lines.append(f"Без исхода за 24 часа, ставка возвращена: {voids}.")
        if wins:
            lines.append(f"Без лучшей сделки: ${pnl - max(wins):+.2f}.")
        lines.append("Комиссия + 5 с/+2¢ сверх базового проскальзывания. Основной счёт не меняется.")
        return "\n".join(lines)


def _utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%d.%m %H:%M UTC")
