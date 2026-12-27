"""Forward-only 15m research. No order client, no main-account writes."""
from contextlib import closing
from dataclasses import dataclass
import math
import time

from . import book15, pair15
from . import loss_guard5
from .execution import PAPER_BAND, fee_per_share, simulate_buy
from .research15 import ASSETS, LAG_MS, WINDOW, pair_ready

MODELS = ("Поток", "Поток + второй актив")
STAKE, INITIAL = 9., 300.
DAY = 86400
EDGE, MIN_P = .05, .85
PROBE, PROBE_MIN = 2, .60
TIMING = ((3, 300, "С 5-й минуты"), (4, 420, "С 7-й минуты"))
PROBE_NAME = "TWAP без фильтра объёма · 60%"


@dataclass(frozen=True)
class Evidence:
    side: str
    raw: float
    cross: bool
    quote: float
    watch: bool
    qty: float
    oracle_ts: float
    spot_ts: float | None


def evidence(asset, start, frame, threshold, fee, sigma, twap, flow, other, *, probe=False):
    stamp = frame["received_ms"]/1000
    if not threshold or not math.isfinite(threshold) or threshold <= 0:
        return None, "нет официального порога"
    tick = (twap or {}).get("decision")
    if not tick or not 0 <= stamp-tick[0] <= 2 or not 0 < tick[1] < math.inf:
        return None, "нет свежего TWAP"
    spot = frame.get("reference_spot")
    if not probe and (not spot or spot.get("source") != "Binance aggTrade" or not 0 <= stamp-spot["ts"] <= 2
            or not 0 < spot["price"] < math.inf):
        return None, "нет свежей цены Binance"
    if not probe and not flow:
        return None, "неполный поток сделок Binance 10 с"
    if not sigma or not 0 < sigma < math.inf:
        return None, "прогрев волатильности"
    if not fee or not pair15.fresh(frame, start):
        return None, "стаканы или комиссия"
    distance = math.log(tick[1]/threshold)
    sign = 1 if distance > 0 else -1
    side = "up" if sign == 1 else "down"
    if distance == 0:
        return None, "TWAP на пороге"
    if not probe and (sign*(spot["price"]-threshold) <= 0 or sign*flow[0] <= 0 or sign*flow[1] < .10):
        return None, "нет согласия цены и объёма"
    cross = bool(other and sign*other[0] > 0 and sign*other[1] >= .10)
    # Heuristic diffusion score, calibrated on resolved forward observations only.
    scale = max(sigma, .0006 if asset == "BTC" else .0008)
    z = abs(distance)/(scale*math.sqrt((start+WINDOW-stamp)/60))
    raw = min(.97, .5 + .5*math.erf(z/math.sqrt(2)))
    for book in (frame["books"][s] for s in pair15.SIDES):
        if not book.get("bids") or not 0 <= min(book["asks"])[0]-max(book["bids"])[0] <= .030000000001:
            return None, "спред или нет bid"
    asks = frame["books"][side]["asks"]
    fill = simulate_buy(asks, STAKE, 0, .02, fee, band=PAPER_BAND)
    watch = fill is None
    if watch:
        # A diagnostic quote can never reserve cash. Check every consumed level.
        remaining = STAKE
        for ask, depth in sorted(asks):
            price = ask + .02
            if not .20 <= ask < .75 or not 0 < depth < math.inf:
                return None, "цена вне диапазона"
            cost = price + fee_per_share(price, fee)
            if cost > .75 + 1e-12:
                return None, "цена выше 75¢"
            remaining -= depth*cost
            if remaining <= 1e-9:
                break
        if remaining > 1e-9:
            return None, "недостаточно глубины"
        fill = simulate_buy(asks, STAKE, 0, .02, fee)
        if not fill:
            return None, "недостаточно глубины"
    return Evidence(side, raw, cross, fill["break_even"], watch, fill["shares"], tick[0], None if probe else spot["ts"]), None


class Late15:
    def __init__(self, research, pressure, sigma, *, enabled=True, probe=False):
        self.research, self.pressure, self.sigma = research, pressure, sigma
        self.enabled = enabled
        self.probe = probe

    def setup(self, db):
        db.executescript("""
            CREATE TABLE IF NOT EXISTS late15 (
                model INT, asset TEXT, start INT, signal_ms INT, fill_ms INT, side TEXT,
                raw REAL, probability REAL, quote REAL, qty REAL, status TEXT,
                won INT, known INT, watch INT, PRIMARY KEY(model,asset,start,watch));
            CREATE INDEX IF NOT EXISTS late15_pending ON late15(known,asset,start);
            CREATE INDEX IF NOT EXISTS late15_fit ON late15(model,asset,known);
            CREATE TABLE IF NOT EXISTS late15_cash(model INT PRIMARY KEY, cash REAL);
            INSERT OR IGNORE INTO late15_cash VALUES(0,300),(1,300);
            CREATE TABLE IF NOT EXISTS late15_control (
                id INTEGER PRIMARY KEY CHECK(id=1), started_ms INTEGER NOT NULL);
            INSERT OR IGNORE INTO late15_control VALUES(1,0);
            CREATE TABLE IF NOT EXISTS late15_checks(
                asset TEXT, stamp INT, reason TEXT, PRIMARY KEY(asset,stamp));
        """)

        if self.probe:
            db.execute("INSERT OR IGNORE INTO late15_cash VALUES(?,?)", (PROBE, INITIAL))
            db.execute("""CREATE TABLE IF NOT EXISTS late15_probe_checks(
                asset TEXT, stamp INT, reason TEXT, PRIMARY KEY(asset,stamp))""")
            db.execute("""CREATE TABLE IF NOT EXISTS late15_probe_control (
                id INTEGER PRIMARY KEY CHECK(id=1), started_ms INTEGER NOT NULL)""")
            db.execute("INSERT OR IGNORE INTO late15_probe_control VALUES(1,0)")

        db.executescript("""
            CREATE TABLE IF NOT EXISTS late15_timing_control (
                id INTEGER PRIMARY KEY CHECK(id=1), first_ms INTEGER NOT NULL,
                since_ms INTEGER NOT NULL);
            INSERT OR IGNORE INTO late15_timing_control VALUES(1,0,0);
            CREATE TABLE IF NOT EXISTS late15_timing_checks(
                asset TEXT, start INT, stamp INT, reason TEXT, PRIMARY KEY(asset,start,stamp));
        """)

        book15.setup(db)

    def toggle_timing(self, enabled):
        if enabled and not (self.enabled and self.research.enabled and self.research.twap_tick):
            return "Для сравнения нужен работающий сбор с TWAP."
        if not self.research.path.exists():
            return "Журнал 15m ещё не готов."
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if enabled:
                db.execute("INSERT OR IGNORE INTO late15_cash VALUES(3,300),(4,300)")
                now = time.time_ns()//1_000_000 + 1
                db.execute("""UPDATE late15_timing_control
                              SET first_ms=CASE WHEN first_ms=0 THEN ? ELSE first_ms END,
                                  since_ms=? WHERE id=1 AND since_ms=0""", (now,now))
            else:
                db.execute("UPDATE late15_timing_control SET since_ms=0 WHERE id=1")
        return ("Сравнение PAPER включено. Только новые рынки." if enabled else
                "Новые входы сравнения остановлены. Открытые будут рассчитаны.")

    def timing_active(self, db, start):
        since = db.execute("SELECT since_ms FROM late15_timing_control WHERE id=1").fetchone()
        return bool(self.enabled and self.research.enabled and self.research.twap_tick
                    and since and 0 < since[0] <= start*1000)

    def timing_collecting(self, start):
        with closing(self.research.connect()) as db:
            return self.timing_active(db, start)

    def prepare_timing(self, asset, start, first, inputs):
        stamp = first["received_ms"]
        signal, reason = inputs
        predictions = {}
        if signal:
            # Both arms use the same incumbent calibration as of the first snapshot,
            # never their own outcomes or anything learned during the confirmation.
            with closing(self.research.connect()) as db:
                p = self.calibrate(db, PROBE, asset, signal.raw, stamp)
            predictions = {model:p for model, minimum, _ in TIMING if stamp/1000-start >= minimum}
        return signal, predictions, reason

    def book_report(self, now=None):
        now = int(time.time()) if now is None else now
        if not self.research.path.exists():
            return "Ждём запуска журнала 15m."
        with closing(self.research.connect()) as db:
            db.execute("BEGIN")
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='late15_book'").fetchone():
                return "Ждём первого цикла 15m."
            model = TIMING[0][0]
            enabled = db.execute("SELECT since_ms FROM late15_timing_control WHERE id=1").fetchone()[0]
            lines = ["PAPER · фильтр TWAP и стакана", "Проверка включена." if enabled and self.enabled
                     and self.research.enabled and self.research.twap_tick else "Новые входы недоступны."]
            lines += book15.forward(db, model, now, STAKE, INITIAL)
            lines += ["", "История за 14 дней · пересчёт, отдельно от новых входов",
                      "Только исполненные PAPER со снимками. Периоды могут пересекаться."]
            for i, name in ((model, "С 5-й минуты"), (PROBE, "Отдельный TWAP с 7-й")):
                lines += [name, *book15.archive(db, i, now, STAKE, PROBE_MIN, EDGE)]
            lines.append("Счета не суммировать. Для управления используйте /late15_timing_start и /late15_timing_stop.")
            return "\n".join(lines)

    def timing_report(self, now=None):
        now = int(time.time()) if now is None else now
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN")
            first, since = db.execute("SELECT first_ms,since_ms FROM late15_timing_control WHERE id=1").fetchone()
            text = ["BTC + ETH 15m · PAPER · старт с 5-й / 7-й минуты",
                    "Раздельно по $300, ставка $9, 20–70¢ с расходами; правила одинаковы.",
                    "Общая калибровка TWAP. Второй снимок через 5–12 с от первого.",
                    "Включено, только новые рынки." if since and self.timing_active(db, now) else "Новые входы выключены."]
            if not first:
                text.append("Архив · /late15_book. Запуск сравнения · /late15_timing_start.")
                return "\n".join(text)
            coverage = db.execute("""SELECT COUNT(*) FROM
                (SELECT DISTINCT asset,start FROM late15_timing_checks
                 WHERE start*1000>=? AND start+?<=? AND stamp BETWEEN ? AND ?)""",
                (first,WINDOW,now,now-7*DAY,now)).fetchone()[0]
            period = " за 7 дней" if now*1000-first > 7*DAY*1000 else ""
            text.append(f"Закрывшихся рынков с проверкой{period}: {coverage}.")
            for model, _, name in TIMING:
                cash = db.execute("SELECT cash FROM late15_cash WHERE model=?", (model,)).fetchone()[0]
                opened = db.execute("SELECT COUNT(*) FROM late15 WHERE model=? AND status='paper' AND known IS NULL", (model,)).fetchone()[0]
                stats = book15.Stats()
                recent = early = 0
                for qty, won, known, stamp, start in db.execute("""SELECT qty,won,known,signal_ms,start
                        FROM late15 WHERE model=? AND status='paper' AND known<=?
                        ORDER BY known,start,asset""", (model,now)):
                    stats.add(qty, won, STAKE)
                    recent += now-DAY < known <= now
                    early += stamp < (start+420)*1000
                text.append(f"{name} · свободно ${cash:.2f}, открыто {opened}. "
                            + (f"Закрыто {stats.n}, побед {stats.wins}, P/L ${stats.net:+.2f}, "
                               f"ROI {stats.net/(STAKE*stats.n):+.2%}, "
                               f"без лучшей ${stats.net-stats.best:+.2f}, просадка ${stats.dd:.2f}."
                               if stats.n else "Нет закрытых, ROI не измерен."))
                text.append(f"  Закрыто за последние 24 ч: {recent}; сигнал до 7-й минуты (среди закрытых): {early}.")
            # Compare actual fills on the same market, not merely aggregate counts.
            # The first-day cohort is anchored to activation, not report time or settlement.
            cutoff = first + DAY * 1000
            observed_end = min(cutoff, (now + 1) * 1000)
            early_model, later_model = TIMING[0][0], TIMING[1][0]
            fills = {early_model: {}, later_model: {}}
            for model, asset, start, fill_ms in db.execute("""SELECT model,asset,start,fill_ms
                FROM late15 WHERE model IN (?,?) AND status='paper' AND fill_ms>=? AND fill_ms<?
                AND start*1000>=?""", (early_model,later_model,first,observed_end,first)):
                fills[model][asset,start] = fill_ms
            early, later = fills[early_model], fills[later_model]
            common = early.keys() & later.keys()
            earlier_on_common = sum(early[key] < later[key] for key in common)
            early_confirmed = sum(stamp < (start+TIMING[1][1])*1000
                                  for (_, start), stamp in early.items())
            text.append("Исполнения первых 24 ч" + (" (пока неполный период):" if now*1000 < cutoff else ":"))
            text.append(f"  Только с 5-й: {len(early.keys()-later.keys())}; "
                        f"только с 7-й: {len(later.keys()-early.keys())}; оба: {len(common)}.")
            text.append(f"  На общих рынках вариант с 5-й исполнился раньше: {earlier_on_common}. "
                        f"Подтверждённых исполнений до 7-й минуты: {early_confirmed}.")
            if now*1000-first < DAY*1000:
                text.append("Первые сутки ещё не закончились.")
            text += ["", *book15.forward(db, early_model, now, STAKE, INITIAL),
                     "Проверка по архиву · /late15_book"]
            return "\n".join(text)

    @staticmethod
    def probe_started_ms(db):
        row = db.execute("SELECT started_ms FROM late15_probe_control WHERE id=1").fetchone()
        return row[0] if row else 0

    def probe_collecting(self, now):
        if not self.probe or not self.research.path.exists():
            return False
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN")
            since = self.probe_started_ms(db)
            return bool(since and since <= now*1000 and self.can_enter(db, now*1000))

    def toggle_probe(self, start):
        if not self.probe or not self.research.path.exists():
            return "TWAP PAPER недоступен."
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='late15_probe_control'").fetchone():
                return "TWAP PAPER: ждём запуска журнала 15m."
            now = time.time_ns() // 1_000_000 + 1
            if start and not self.can_enter(db, now):
                return "TWAP PAPER: сначала нужен работающий Late15 с подключённым TWAP."
            if start != bool(self.probe_started_ms(db)):
                db.execute("UPDATE late15_probe_control SET started_ms=? WHERE id=1",
                           (now if start else 0,))
        return ("TWAP PAPER включён на отдельном виртуальном счёте." if start
                else "TWAP PAPER остановлен. Уже открытые позиции будут рассчитаны.")

    @staticmethod
    def started_ms(db):
        row = db.execute("SELECT started_ms FROM late15_control WHERE id=1").fetchone()
        return row[0] if row else 0

    def toggle(self, start):
        if start:
            if not self.enabled or not self.research.enabled:
                return "Late15 PAPER: сбор или новые входы отключены на сервере."
            if not self.research.twap_tick:
                return "Late15 PAPER: нет подключения TWAP Chainlink, запуск не выполнен."
        if not self.research.path.exists():
            return "Late15 PAPER: ждём запуска журнала 15m."
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='late15_control'").fetchone():
                return "Late15 PAPER: ждём первого цикла."
            if start != bool(self.started_ms(db)):
                db.execute("UPDATE late15_control SET started_ms=? WHERE id=1",
                           (time.time_ns() // 1_000_000 + 1 if start else 0,))
            if not start and self.probe and db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='late15_probe_control'").fetchone():
                db.execute("UPDATE late15_probe_control SET started_ms=0 WHERE id=1")
        if start:
            return "Late15 PAPER включён для двух исходных счетов. Пауза основного бота не менялась."
        return ("Late15 PAPER остановлен. Открытые позиции будут рассчитаны. "
                "Для отдельного сравнения и фильтра стакана действует /late15_timing_stop.")

    def can_enter(self, db, stamp):
        since = self.started_ms(db)
        return bool(self.enabled and self.research.enabled and self.research.twap_tick
                    and since and since <= stamp)

    def inputs(self, asset, start, frame, meta, *, first, probe=False, timing=False):
        """Capture only inputs known by the decision snapshot."""
        stamp = frame["received_ms"]/1000
        if first and not (300 if timing else 420 if probe else 600) <= stamp-start <= 780:
            return None
        twap = self.research.twap_tick
        other = "ETH" if asset == "BTC" else "BTC"
        return evidence(asset, start, frame, meta.get("official_threshold"), pair15.schedule(meta["fee"]),
                        self.sigma(asset, stamp), twap(asset, start, stamp) if twap else None,
                        None if probe else self.pressure(asset, stamp),
                        None if probe else self.pressure(other, stamp), probe=probe)

    @staticmethod
    def calibrate(db, model, asset, raw, stamp):
        # Exclude the whole resolution second. Include rejected forecasts to avoid lockout.
        bucket = int(raw*20)
        wins, n = db.execute("""SELECT COALESCE(SUM(won),0), COUNT(*) FROM
            (SELECT won FROM late15 WHERE model=? AND asset=? AND known<?
             AND raw>=? AND raw<? AND status!='watch' ORDER BY known DESC, start DESC LIMIT 200)""",
            (model, asset, stamp//1000, bucket/20, (bucket+1)/20)).fetchone()
        return (wins+20*raw)/(n+20)

    def prepare(self, asset, start, stamp, inputs, probe=False):
        signal, reason = inputs
        if not signal:
            return None, {}, reason
        with closing(self.research.connect()) as db:
            db.execute("BEGIN")
            if not self.can_enter(db, stamp):
                return None, {}, "Late15 PAPER остановлен"
            if probe and not 0 < self.probe_started_ms(db) <= stamp:
                return None, {}, "TWAP PAPER остановлен"
            models = (PROBE,) if probe else ((0, 1) if signal.cross else (0,))
            predictions = {i:self.calibrate(db, i, asset, signal.raw, stamp) for i in models}
        return signal, predictions, None

    def observe(self, asset, start, first, after, fee, plan, ready, confirmation, probe=False, timing=False):
        signal, predictions, reason = plan
        stamp = first["received_ms"]
        second, why = confirmation or (None, "нет повторного снимка")
        if signal:
            if not stamp <= ready <= stamp+2000 or not pair_ready(first, after, fee):
                reason = "просрочен прогноз или стаканы"
            elif after["received_ms"] > (start+780)*1000:
                reason = "меньше 120 с до конца"
            elif any(after["books"][s]["stamp_ms"] < ready+LAG_MS for s in pair15.SIDES):
                reason = "не выдержана задержка"
            elif not second:
                reason = why
            elif (second.side != signal.side or second.oracle_ts <= signal.oracle_ts
                  or (not probe and second.spot_ts <= signal.spot_ts)
                  or second.quote > signal.quote+.02+1e-12):
                reason = "не подтверждено через 5 с"
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            # Serialize stop/start and the debit; a pre-start snapshot never opens a position.
            if timing:
                if not self.timing_active(db, start):
                    return
            else:
                if reason is None and not self.can_enter(db, stamp):
                    reason = "Late15 PAPER остановлен"
                if reason is None and probe and not 0 < self.probe_started_ms(db) <= stamp:
                    reason = "TWAP PAPER остановлен"
            if reason is None:
                outcomes = []
                for i, p in predictions.items():
                    if i == 1 and not second.cross:
                        continue
                    if signal.watch or second.watch:
                        status = "watch"
                    elif (min(p, second.raw) < (PROBE_MIN if probe else MIN_P) or
                          min(p-signal.quote, p-second.quote, second.raw-second.quote) < EDGE):
                        status = "filter"
                    elif after["received_ms"] >= loss_guard5.START*1000 and not self.loss_guard(db,i,after["received_ms"]).permits(after["received_ms"]):
                        status = "guard5"
                    elif db.execute("SELECT cash FROM late15_cash WHERE model=?", (i,)).fetchone()[0] < STAKE:
                        status = "cash"
                    else:
                        status = "paper"
                    # A later qualified signal can replace only an unresolved rejection.
                    # A zero rowcount means no entry and therefore no second debit.
                    inserted = db.execute("""INSERT INTO late15
                        (model,asset,start,signal_ms,fill_ms,side,raw,probability,quote,qty,status,watch)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(model,asset,start,watch) DO UPDATE SET
                            signal_ms=excluded.signal_ms, fill_ms=excluded.fill_ms,
                            side=excluded.side, raw=excluded.raw, probability=excluded.probability,
                            quote=excluded.quote, qty=excluded.qty, status=excluded.status
                        WHERE late15.status='filter' AND late15.known IS NULL
                          AND excluded.status='paper' AND excluded.signal_ms>late15.signal_ms""",
                        (i,asset,start,stamp,after["received_ms"],signal.side,signal.raw,p,second.quote,
                         second.qty if status == "paper" else None,status,status == "watch")).rowcount
                    if inserted:
                        outcomes.append(status)
                        if status == "paper":
                            db.execute("UPDATE late15_cash SET cash=cash-? WHERE model=?", (STAKE,i))
                            if timing and i == TIMING[0][0]:
                                book15.record(db, asset, start, first, after, signal, second, p,
                                              STAKE, INITIAL, PROBE_MIN, EDGE)
                reason = {"paper":"вход", "watch":"наблюдение 70–75¢", "filter":"низкая оценка",
                          "cash":"нет средств", "guard5":loss_guard5.REASON, None:"уже учтено"}.get("paper" if "paper" in outcomes else next(iter(outcomes),None))
            if timing:
                db.execute("INSERT OR IGNORE INTO late15_timing_checks VALUES(?,?,?,?)",
                           (asset,start,stamp//1000,reason))
                db.execute("DELETE FROM late15_timing_checks WHERE stamp<?", (stamp//1000-7*DAY,))
                return
            table = "late15_probe_checks" if probe else "late15_checks"
            db.execute(f"INSERT OR IGNORE INTO {table} VALUES(?,?,?)", (asset,stamp//1000,reason))
            db.execute(f"DELETE FROM {table} WHERE stamp<?", (stamp//1000-7*DAY,))

    @staticmethod
    def loss_guard(db,model,stamp):
        # Only actual model-specific debits with settled known outcome count;
        # watch/filter/rejected rows are observations, never financial losses.
        rows = db.execute("SELECT known*1000,CASE WHEN won=1 THEN qty-? ELSE -? END FROM late15 WHERE model=? AND status='paper' AND qty>0 AND won IN (0,1) AND known>=? AND known<=? ORDER BY known,asset,start",(STAKE,STAKE,model,loss_guard5.START,stamp//1000))
        return loss_guard5.from_closed(rows,stamp)

    def open_markets(self):
        with closing(self.research.connect()) as db:
            return db.execute("SELECT DISTINCT asset,start FROM late15 WHERE known IS NULL").fetchall()

    def settle(self, now):
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("""SELECT l.rowid,l.model,l.qty,l.side=m.winner,m.known_ts
                FROM late15 l JOIN markets m USING(asset,start)
                WHERE l.known IS NULL AND m.winner IN ('up','down')
                AND m.known_ts>=l.start+900 AND m.known_ts<=?""", (now,)).fetchall()
            for rowid, model, qty, won, known in rows:
                db.execute("UPDATE late15 SET won=?,known=? WHERE rowid=?", (won,known,rowid))
                if qty and won:
                    db.execute("UPDATE late15_cash SET cash=cash+? WHERE model=?", (qty,model))

    def report(self, now=None):
        now = int(time.time()) if now is None else now
        lines = ["BTC и ETH · поздний PAPER 15m · 20–70¢ · $9 за вход",
                 "Прогрев: закрытые 1m свечи Binance, независимо от стакана."]
        if not self.research.path.exists():
            return "\n".join(lines + ["Ждём запуска сбора."])
        with closing(self.research.connect()) as db:
            db.execute("BEGIN")
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='late15_control'").fetchone():
                return "\n".join(lines + ["Ждём первого цикла."])
            if not self.research.enabled or not self.enabled:
                lines.append("Сбор или новые входы отключены на сервере.")
            elif not self.started_ms(db):
                lines.append("Late15 PAPER остановлен. Запуск: /late15_start.")
            elif not self.research.twap_tick:
                lines.append("Нет подключения TWAP Chainlink. Входы заблокированы.")
            else:
                lines.append("Late15 PAPER включён. Стоп: /late15_stop.")
            models = list(enumerate(MODELS))
            has_probe = self.probe and db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='late15_probe_control'").fetchone()
            probe_since = self.probe_started_ms(db) if has_probe else 0
            if has_probe:
                lines.append("Отдельный TWAP PAPER включён. Стоп: /late15_twap_stop." if probe_since
                             else "Отдельный TWAP PAPER выключен. Старт: /late15_twap_start.")
                models.append((PROBE, PROBE_NAME))
            for i, name in models:
                cash = db.execute("SELECT cash FROM late15_cash WHERE model=?", (i,)).fetchone()[0]
                opened = db.execute("""SELECT COUNT(*) FROM late15 WHERE model=? AND status='paper'
                                       AND known IS NULL""", (i,)).fetchone()[0]
                lines.append(f"\n{name} · свободно ${cash:.2f} · открыто {opened}")
                total = wins = n = brier = peak = dd = 0
                best, since = -STAKE, now
                assets = dict.fromkeys(ASSETS, 0.)
                weeks = [0.]*4
                buckets = [[0,0,0.] for _ in range(3)]
                for asset, stamp, prob, qty, won, known in db.execute("""SELECT asset,signal_ms,
                        probability,qty,won,known FROM late15 WHERE model=? AND status='paper'
                        AND known<=? ORDER BY known,start,asset""", (i,now)):
                    net = qty*won-STAKE
                    total += net
                    best = max(best,net)
                    wins += won
                    n += 1
                    assets[asset] += net
                    since = min(since,stamp//1000)
                    peak = max(peak,total)
                    dd = max(dd,peak-total)
                    brier += (prob-won)**2
                    week = (now-known)//(7*DAY)
                    if week < 4:
                        weeks[week] += net
                    group = buckets[int(prob>=.90)+int(prob>=.95)]
                    group[0] += 1
                    group[1] += won
                    group[2] += prob
                watch, correct = db.execute("""SELECT COUNT(*),SUM(won) FROM late15
                    WHERE model=? AND status='watch' AND known<=?""", (i,now)).fetchone()
                lines.append(f"Только наблюдение свыше 70¢ · верно {correct or 0}/{watch}, вне ROI")
                if not n:
                    lines.append("Закрытых входов пока нет.")
                    continue
                days = (now-since)/DAY
                lines += [f"Побед {wins} из {n} ({wins/n:.1%}) · {n/max(1,days):.1f} закр./день",
                          f"Итог ${total:+.2f} · ROI на оборот {total/(n*STAKE):+.2%} · к старту {total/INITIAL:+.2%}",
                          f"Без лучшей ${total-best:+.2f} · макс. просадка по закрытым ${dd:.2f}",
                          f"BTC ${assets['BTC']:+.2f} · ETH ${assets['ETH']:+.2f} · Brier {brier/n:.3f}",
                          "За 4 недели до сегодня, $ " + " / ".join(f"{p:+.2f}" for p in reversed(weeks)),
                          "Прогноз → факт " + " · ".join(f"{s/k:.1%} → {w/k:.1%} ({k})"
                                                       for k,w,s in buckets if k)]
                if n < 500 or days < 30 or opened:
                    lines.append(f"Предварительно · {n}/500, {int(days)}/30 дней · открыто {opened}")
                else:
                    lines.append("Плюс устойчив к удалению лучшей сделки." if total > 0 and total-best > 0
                                 else "Плюс без лучшей сделки не подтверждён.")
            if probe_since:
                lines.append("\nОбщий период с запуска TWAP PAPER · закрытые входы")
                for i, name in models:
                    count, wins, total = db.execute("""SELECT COUNT(*), COALESCE(SUM(won),0),
                        COALESCE(SUM(qty*won-?),0) FROM late15 WHERE model=? AND status='paper'
                        AND signal_ms>=? AND known<=?""", (STAKE,i,probe_since,now)).fetchone()
                    roi = f"ROI {total/(count*STAKE):+.2%}" if count else "ROI не измерен"
                    lines.append(f"{name}: {count} входов · побед {wins} · ${total:+.2f} · {roi}")
            if has_probe:
                lines.append("\nTWAP · за 24 ч · отдельные замеры")
                lines.extend(f"{reason} · {count}" for reason,count in db.execute("""
                    SELECT reason,COUNT(*) FROM late15_probe_checks WHERE stamp>=?
                    GROUP BY reason ORDER BY COUNT(*) DESC LIMIT 10""", (now-DAY,)))
            lines.append("\nПоток · за 24 ч · обе исходные модели")
            lines.extend(f"{reason} · {count}" for reason,count in db.execute("""
                SELECT reason,COUNT(*) FROM late15_checks WHERE stamp>=?
                GROUP BY reason ORDER BY COUNT(*) DESC LIMIT 8""", (now-DAY,)))
        return "\n".join(lines)
