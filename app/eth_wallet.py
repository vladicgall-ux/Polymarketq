"""Isolated forward-only ETH PAPER account; no exchange or order API."""
import asyncio
import json
import logging
import re
import time
from collections import Counter
from datetime import datetime, timezone

from . import edge, flow_learning, oracle_learning, paper_learning, loss_guard5

START = 300
STAKE_PCT = 0.03
PARALLEL_MIN_EDGE = 0.04
BAND_MIN_EDGE = 0.02
BAND = (0.40, 0.60)
LAST_TICK_FOR_ENTRY = 248
NO_SIGNAL = "не пройдены условия входа (цена, глубина или преимущество)"
OCCUPIED = "предыдущая позиция не рассчитана к концу периода входа"
log = logging.getLogger(__name__)


class EthWallet:
    def __init__(self, db, *, parallel=False, band=False):
        if parallel and band:
            raise ValueError("Choose only one experiment.")
        self.db = db
        self.parallel = parallel
        self.band = band
        self.min_edge = BAND_MIN_EDGE if band else (PARALLEL_MIN_EDGE if parallel else edge.MIN_EDGE)
        self.command = "ethpaper2" if band else ("ethpaper4" if parallel else "ethpaper")
        self._wallet, self._windows = {
            "ethpaper": ("eth_wallet", "eth_wallet_windows"),
            "ethpaper4": ("eth_wallet4", "eth_wallet4_windows"),
            "ethpaper2": ("eth_wallet2", "eth_wallet2_windows"),
        }[self.command]
        self._cached_weights = None
        self.last_tick = None
        self.tick_failed = False
        with db._tx() as c:
            c.execute(f"""CREATE TABLE IF NOT EXISTS {self._wallet} (
                id INTEGER PRIMARY KEY CHECK(id=1), starts INTEGER NOT NULL,
                active INTEGER NOT NULL, weights TEXT NOT NULL, cash REAL NOT NULL)""")
            c.execute(f"""CREATE TABLE IF NOT EXISTS {self._windows} (
                window_end INTEGER PRIMARY KEY, slug TEXT NOT NULL, status TEXT NOT NULL,
                side TEXT, stake REAL, shares REAL, fill_ms INTEGER, pnl REAL, release_ms INTEGER,
                reason TEXT, signal_edge REAL)""")
            columns = {row["name"] for row in c.execute(f"PRAGMA table_info({self._windows})")}
            if "reason" not in columns:
                c.execute(f"ALTER TABLE {self._windows} ADD COLUMN reason TEXT")
            if "signal_edge" not in columns:
                c.execute(f"ALTER TABLE {self._windows} ADD COLUMN signal_edge REAL")

    def start(self, now):
        with self.db._ro() as c:
            if c.execute(f"SELECT 1 FROM {self._wallet}").fetchone():
                return f"Тест уже создан. Проверь /{self.command}. Баланс не сброшен."
            if self.parallel:
                baseline = c.execute("SELECT active,weights FROM eth_wallet WHERE id=1").fetchone()
                if not baseline or not baseline["active"]:
                    return "Для сравнения сначала запусти основной тест +6 п.п.: /ethpaper_start."
                weights = json.loads(baseline["weights"])
            else:
                samples = _training_rows(c, now * 1000)
                if len(samples) < oracle_learning.MIN_TRAIN:
                    return f"Нужно ещё истории ETH: {len(samples)}/{oracle_learning.MIN_TRAIN} пригодных окон."
                weights = () if self.band else oracle_learning.fit(samples)
        # Start no earlier than the next boundary even if the historical query ran slowly.
        start = (max(now, int(time.time())) // edge.WINDOW_SECONDS + 1) * edge.WINDOW_SECONDS
        with self.db._tx() as c:
            inserted = c.execute(f"INSERT OR IGNORE INTO {self._wallet} VALUES (1, ?, 1, ?, ?)",
                                 (start, json.dumps(weights), START)).rowcount
        if not inserted:
            return f"Тест уже создан. Проверь /{self.command}. Баланс не сброшен."
        return (f"ETH PAPER +{self.min_edge * 100:.0f} п.п.: старт с окна {_utc(start)}. "
                "Отдельные $300, ставка 3%, основной бот не меняется.")

    def stop(self):
        with self.db._tx() as c:
            changed = c.execute(f"UPDATE {self._wallet} SET active=0 WHERE id=1 AND active=1").rowcount
        return ("Новые входы ETH PAPER остановлены. Открытая позиция дождётся исхода."
                if changed else "Активного теста ETH PAPER нет.")

    def tick(self, now):
        window_start = int(now) // edge.WINDOW_SECONDS * edge.WINDOW_SECONDS
        elapsed = now - window_start
        end = window_start + edge.WINDOW_SECONDS
        with self.db._ro() as c:
            session = c.execute(f"SELECT active,starts FROM {self._wallet} WHERE active=1 OR EXISTS "
                                f"(SELECT 1 FROM {self._windows} WHERE status='OPEN')").fetchone()
            if session is None:
                return
            # Avoid BEGIN IMMEDIATE for idle/already decided ticks. An earlier open
            # position still needs settlement even while the wallet is stopped.
            decided = c.execute(f"SELECT 1 FROM {self._windows} WHERE window_end=?", (end,)).fetchone()
            idle = decided or not session["active"] or window_start < session["starts"] or elapsed < 60
            if idle and not c.execute(f"SELECT 1 FROM {self._windows} WHERE status='OPEN' AND window_end<=?",
                                      (int(now),)).fetchone():
                return
            if self.band and not idle and elapsed <= LAST_TICK_FOR_ENTRY:
                snap = flow_learning.btc_snapshot(_journal_rows(c, end, now))
                if snap is not None:
                    _, row, _, _ = snap
                    key = (row["slug"], row["observed_ms"])
                    if self._cached_weights is None or self._cached_weights[0] != key:
                        # Fit before acquiring the writer lock and only with outcomes known before this signal.
                        self._cached_weights = (key, oracle_learning.fit(_training_rows(c, key[1], key[0])))
        with self.db._tx() as c:
            session = c.execute(f"SELECT * FROM {self._wallet} WHERE id=1").fetchone()
            position = c.execute(f"SELECT * FROM {self._windows} WHERE status='OPEN'").fetchone()
            cash = session["cash"]
            in_test = session["active"] and window_start >= session["starts"] and cash >= 0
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
                    if in_test and elapsed > LAST_TICK_FOR_ENTRY:
                        self._skip(c, end, "", "BLOCKED", OCCUPIED)
                    return
                cash += payout
                c.execute(f"UPDATE {self._windows} SET status=?, pnl=?, release_ms=? WHERE window_end=?",
                          (status, pnl, free_since_ms, position["window_end"]))
                c.execute(f"UPDATE {self._wallet} SET cash=? WHERE id=1", (cash,))
            if not in_test or elapsed < 60:
                return
            if c.execute(f"SELECT 1 FROM {self._windows} WHERE window_end=?", (end,)).fetchone():
                return
            if now >= loss_guard5.START:
                closed = c.execute(f"SELECT release_ms,pnl FROM {self._windows} WHERE status='CLOSED' AND release_ms>=? AND release_ms<=? ORDER BY release_ms,window_end", (loss_guard5.START*1000,int(now*1000)))
                if not loss_guard5.from_closed(closed,int(now*1000)).permits(int(now*1000)):
                    self._skip(c,end,"","BLOCKED",loss_guard5.REASON)
                    return
            rows = _journal_rows(c, end, now)
            if elapsed > LAST_TICK_FOR_ENTRY:
                # The worker may have restarted. Do not invent a decision or a backdated fill.
                if free_since_ms > (window_start + LAST_TICK_FOR_ENTRY) * 1000:
                    self._skip(c, end, "", "BLOCKED", OCCUPIED)
                else:
                    found, reason = flow_learning.snapshot_diagnostics(rows, with_btc=True)
                    if found is None:
                        self._skip(c, end, rows[0]["slug"] if rows else "", "NO_DATA", reason)
                    else:
                        self._skip(c, end, found[1]["slug"], "UNOBSERVED",
                                   "данные были, но решение в срок не записано")
                return
            found = flow_learning.btc_snapshot(rows)
            if found is None:
                return
            _, signal, market, features = found
            free_since_ms = c.execute(
                f"SELECT MAX(release_ms) FROM {self._windows} WHERE release_ms>=?",
                (window_start * 1000,)).fetchone()[0] or 0
            # The BTC field is a coverage check only, as in the paired /learn cohort.
            # Its value never enters the baseline forecast.
            window = [row for row in rows if row["slug"] == signal["slug"]]
            signal_index = window.index(signal)
            slug = signal["slug"]
            stake = round(cash * STAKE_PCT, 2)
            if self.band:
                if self._cached_weights is None or self._cached_weights[0] != (slug, signal["observed_ms"]):
                    return
                weights = self._cached_weights[1]
                if weights is None:
                    self._skip(c, end, slug, "NO_DATA", "мало известных исходов для обучения")
                    return
            else:
                weights = json.loads(session["weights"])
            prob = oracle_learning.predict(oracle_learning.market_logit(market), features[:4], weights)
            if stake > 0:
                candidate, why, best_edge = edge.signal_diagnostics(
                    signal, lambda _: prob, stake=stake, min_edge=self.min_edge, band=edge.PAPER_BAND)
            else:
                candidate, why, best_edge = None, "недостаточно свободного баланса", None
            if candidate is None:
                self._skip(c, end, slug, "NO_SIGNAL", why, signal_edge=best_edge)
                return
            _, side, chance = candidate
            target_ms = signal["observed_ms"] + edge.PRIMARY_SCENARIO[0] * 1000
            if now * 1000 < target_ms + 7000 and not any(
                row["observed_ms"] >= target_ms for row in window[signal_index + 1:]
            ):
                return
            fill, reason = edge.replay_fill(
                window, signal_index, side, chance, *edge.PRIMARY_SCENARIO, stake=stake, min_edge=self.min_edge, band=edge.PAPER_BAND)
            # If a late poll/restart missed the execution, do not claim a stale fill.
            if (fill is None or fill["observed_ms"] < free_since_ms
                    or now * 1000 - fill["observed_ms"] > 12000):
                if fill is not None:
                    reason = ("предыдущая позиция ещё не была рассчитана"
                              if fill["observed_ms"] < free_since_ms else "снимок устарел к моменту обработки")
                self._skip(c, end, slug, "MISSED", reason)
                return
            if self.band and not BAND[0] <= fill["break_even"] < BAND[1]:
                self._skip(c, end, slug, "MISSED", "цена исполнения с комиссией вне 40–<60¢")
                return
            c.execute(f"INSERT INTO {self._windows}(window_end,slug,status,side,stake,shares,fill_ms) "
                      "VALUES (?,?,'OPEN',?,?,?,?)",
                      (end, slug, side, stake, fill["shares"], fill["observed_ms"]))
            c.execute(f"UPDATE {self._wallet} SET cash=? WHERE id=1", (cash - stake,))

    def _skip(self, c, end, slug, status, reason, *, signal_edge=None):
        c.execute(f"INSERT OR IGNORE INTO {self._windows}(window_end,slug,status,reason,signal_edge) "
                  "VALUES (?,?,?,?,?)", (end, slug, status, reason, signal_edge))

    async def run(self):
        while True:
            try:
                await asyncio.to_thread(self.tick, time.time())
                self.last_tick = time.time()
                self.tick_failed = False
            except Exception:
                self.tick_failed = True
                log.exception("Не удалось обновить отдельный счёт ETH PAPER: %s", self.command)
            await asyncio.sleep(2)

    def trades_report(self):
        with self.db._ro() as c:
            rows = c.execute(
                f"SELECT slug, side, stake, shares, fill_ms, status, pnl FROM {self._windows} "
                "WHERE status IN ('OPEN', 'CLOSED', 'VOID') ORDER BY window_end DESC LIMIT 10"
            ).fetchall()
        title = f"ETH +{self.min_edge * 100:.0f} п.п. · PAPER · до 10 последних сделок"
        if not rows:
            return f"{title}\nВиртуальных сделок пока нет."
        lines = [title]
        for row in rows:
            if row["status"] == "OPEN":
                result = "открыта, ждём исход"
            elif row["status"] == "VOID":
                result = "ставка возвращена, исход не получен"
            else:
                result = f"{'выигрыш' if row['pnl'] > 0 else 'проигрыш'}: ${row['pnl']:+.2f}"
            price = 100 * row["stake"] / row["shares"]
            lines.extend((
                f"\n{_utc(row['fill_ms'] / 1000)} · {row['side'].upper()} · {result}",
                f"Вход {price:.2f}¢ с комиссией · ставка ${row['stake']:.2f}",
            ))
            if re.fullmatch(r"[a-z0-9][a-z0-9-]{0,119}", row["slug"]):
                lines.append(f"https://polymarket.com/event/{row['slug']}")
        return "\n".join(lines)

    def report(self):
        with self.db._ro() as c:
            session = c.execute(f"SELECT * FROM {self._wallet}").fetchone()
            if session is None:
                return f"Отдельный счёт ETH PAPER не запущен. Для запуска: /{self.command}_start."
            rows = list(c.execute(f"SELECT * FROM {self._windows} ORDER BY window_end"))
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
        counts = Counter(row["status"] for row in rows)
        misses = counts["MISSED"]
        checked = trades + misses + counts["NO_SIGNAL"]
        reasons = Counter(
            row["reason"] or (NO_SIGNAL if row["status"] == "NO_SIGNAL" else "причина раньше не сохранялась")
            for row in rows if row["status"] in {"NO_SIGNAL", "MISSED", "NO_DATA", "BLOCKED", "UNOBSERVED"}
        )
        status = "остановлен" if not session["active"] else (
            "ожидает начала" if time.time() < session["starts"] else "включён")
        lines = [
            f"ETH без импульса BTC · PAPER +{self.min_edge * 100:.0f} п.п. · {status} · с {_utc(session['starts'])}",
            f"Старт $300 · ставка 3% · свободно ${session['cash']:.2f}",
            f"Окон с записью: {len(rows)} · оценено: {checked} · без сигнала: {counts['NO_SIGNAL']}",
            f"Исполнено {trades}/{trades + misses} сигналов · закрыто {len(pnls)}",
            f"Результат ${pnl:+.2f} · просадка ${drawdown:.2f}"
            + (f" · ROI {pnl / staked:+.1%}" if staked else ""),
        ]
        if self.tick_failed:
            lines.append("Последний цикл завершился ошибкой. См. логи BotHost.")
        elif self.last_tick is not None:
            lines.append(f"Последний цикл: {_utc(self.last_tick)}.")
        if reasons:
            lines.append("Причины пропусков: " + "; ".join(f"{r}: {n}" for r, n in reasons.most_common()) + ".")
        gaps = [row["signal_edge"] for row in rows if row["status"] == "NO_SIGNAL"
                and row["signal_edge"] is not None]
        if gaps:
            best = max(gaps)
            lines.append(f"Ближе всего к сигналу (из {len(gaps)} замеров): преимущество {best * 100:+.2f} п.п. "
                         f"при пороге {self.min_edge * 100:.2f} п.п.; "
                         f"не хватило {(self.min_edge - best) * 100:.2f} п.п.")
        if position:
            lines.append(f"Открыта {position['side'].upper()} · ставка ${position['stake']:.2f} · ждём исход.")
        if voids:
            lines.append(f"Без исхода за 24 часа, ставка возвращена: {voids}.")
        if wins:
            lines.append(f"Без лучшей сделки: ${pnl - max(wins):+.2f}.")
        if self.band:
            lines.append("Только 40–<60¢ с комиссией. Модель переобучается на уже известных исходах.")
            lines.append("Последние сделки: /ethpaper2_trades")
        lines.append("Комиссия + 5 с/+2¢ сверх базового проскальзывания. Основной счёт не меняется.")
        return "\n".join(lines)


def _journal_rows(c, end, now):
    return [{**dict(row), "features": json.loads(row["snapshot"])} for row in c.execute(
        "SELECT * FROM market_log WHERE asset='ETH' AND end_ts=? AND observed_ms<=? "
        "ORDER BY observed_ms, slug", (end, int(now * 1000)))]


def _training_rows(c, stamp, exclude_slug=""):
    samples = []
    now = stamp // 1000 - 1
    journal = edge.Journal(c, "ETH", now - 7*86400, now, paper_learning.MAX_WINDOWS, settled_only=True)
    for key in sorted(journal.keys, key=lambda k: (k["known_ts"], k["slug"]), reverse=True):
        if key["slug"] == exclude_slug:
            continue
        found = flow_learning.btc_snapshot(journal.rows(key))
        if found is None:
            continue
        _, row, market, features = found
        if row["observed_ms"] < stamp and row["slug"] != exclude_slug:
            samples.append((row["known_ts"], row["slug"], oracle_learning.market_logit(market),
                            features[:4], row["winner"].lower() == "up"))
            if len(samples) == oracle_learning.TRAIN_LIMIT:
                break
    return [row[2:] for row in reversed(samples)]


def _utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%d.%m %H:%M UTC")
