"""Forward-only 15m research. No order client, no main-account writes."""
from collections import deque
from contextlib import closing
from dataclasses import dataclass
import math
import time

from . import pair15
from .execution import PAPER_BAND, fee_per_share, simulate_buy
from .research15 import ASSETS, LAG_MS, WINDOW, pair_ready

MODELS = ("Поток", "Поток + второй актив")
STAKE, INITIAL = 9., 300.
DAY = 86400
EDGE, MIN_P = .05, .85


@dataclass(frozen=True)
class Evidence:
    side: str
    raw: float
    cross: bool
    quote: float
    watch: bool
    qty: float
    oracle_ts: float
    spot_ts: float


def evidence(asset, start, frame, threshold, fee, sigma, twap, flow, other):
    stamp = frame["received_ms"]/1000
    if not threshold or not math.isfinite(threshold) or threshold <= 0:
        return None, "нет официального порога"
    tick = (twap or {}).get("decision")
    if not tick or not 0 <= stamp-tick[0] <= 2 or not 0 < tick[1] < math.inf:
        return None, "нет свежего TWAP"
    spot = frame.get("reference_spot")
    if (not spot or spot.get("source") != "Binance aggTrade" or not 0 <= stamp-spot["ts"] <= 2
            or not 0 < spot["price"] < math.inf or not flow):
        return None, "нет свежего потока Binance"
    if not sigma:
        return None, "прогрев волатильности"
    if not fee or not pair15.fresh(frame, start):
        return None, "стаканы или комиссия"
    distance = math.log(tick[1]/threshold)
    sign = 1 if distance > 0 else -1
    side = "up" if sign == 1 else "down"
    if (distance == 0 or sign*(spot["price"]-threshold) <= 0
            or sign*flow[0] <= 0 or sign*flow[1] < .10):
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
    return Evidence(side, raw, cross, fill["break_even"], watch, fill["shares"], tick[0], spot["ts"]), None


class Late15:
    def __init__(self, research, pressure, *, enabled=True):
        self.research, self.pressure = research, pressure
        self.enabled = enabled
        self.history = {asset: deque(maxlen=13) for asset in ASSETS}

    @staticmethod
    def setup(db):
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
        if start:
            return "Late15 PAPER включён для двух виртуальных счетов. Пауза основного бота не менялась."
        return "Late15 PAPER остановлен. Новых входов не будет, открытые позиции будут рассчитаны."

    def can_enter(self, db, stamp):
        since = self.started_ms(db)
        return bool(self.enabled and self.research.enabled and self.research.twap_tick
                    and since and since <= stamp)

    def inputs(self, asset, start, frame, meta, *, first):
        """Freeze only on-loop stream state. Keep at most thirteen minute samples."""
        stamp = frame["received_ms"]/1000
        spot = frame.get("reference_spot")
        history = self.history[asset]
        if (first and spot and 0 <= stamp-spot["ts"] <= 2 and 0 < spot["price"] < math.inf
                and spot["source"] == "Binance aggTrade"):
            if history and not 45 <= spot["ts"]-history[-1][0] <= 75:
                history.clear()
            history.append((spot["ts"], spot["price"]))
        if first and not 600 <= stamp-start <= 780:
            return None
        sigma = None
        if len(history) >= 7:
            changes = [math.log(b[1]/a[1]) for a,b in zip(history, list(history)[1:])]
            sigma = max(1e-9, math.sqrt(sum(x*x for x in changes)/len(changes)))
        twap = self.research.twap_tick
        other = "ETH" if asset == "BTC" else "BTC"
        return evidence(asset, start, frame, meta.get("official_threshold"), pair15.schedule(meta["fee"]),
                        sigma, twap(asset, start, stamp) if twap else None,
                        self.pressure(asset, stamp), self.pressure(other, stamp))

    @staticmethod
    def calibrate(db, model, asset, raw, stamp):
        # Exclude the whole resolution second. Include rejected forecasts to avoid lockout.
        bucket = int(raw*20)
        wins, n = db.execute("""SELECT COALESCE(SUM(won),0), COUNT(*) FROM
            (SELECT won FROM late15 WHERE model=? AND asset=? AND known<?
             AND raw>=? AND raw<? AND status!='watch' ORDER BY known DESC, start DESC LIMIT 200)""",
            (model, asset, stamp//1000, bucket/20, (bucket+1)/20)).fetchone()
        return (wins+20*raw)/(n+20)

    def prepare(self, asset, start, stamp, inputs):
        signal, reason = inputs
        if not signal:
            return None, {}, reason
        with closing(self.research.connect()) as db:
            db.execute("BEGIN")
            if not self.can_enter(db, stamp):
                return None, {}, "Late15 PAPER остановлен"
            predictions = {i:self.calibrate(db, i, asset, signal.raw, stamp)
                           for i in range(len(MODELS)) if not i or signal.cross}
        return signal, predictions, None

    def observe(self, asset, start, first, after, fee, plan, ready, confirmation):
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
                  or second.spot_ts <= signal.spot_ts or second.quote > signal.quote+.02+1e-12):
                reason = "не подтверждено через 5 с"
        with closing(self.research.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            # Serialize stop/start and the debit; a pre-start snapshot never opens a position.
            if reason is None and not self.can_enter(db, stamp):
                reason = "Late15 PAPER остановлен"
            if reason is None:
                outcomes = []
                for i, p in predictions.items():
                    if i and not second.cross:
                        continue
                    if signal.watch or second.watch:
                        status = "watch"
                    elif (min(p, second.raw) < MIN_P or
                          min(p-signal.quote, p-second.quote, second.raw-second.quote) < EDGE):
                        status = "filter"
                    elif db.execute("SELECT cash FROM late15_cash WHERE model=?", (i,)).fetchone()[0] < STAKE:
                        status = "cash"
                    else:
                        status = "paper"
                    inserted = db.execute("""INSERT OR IGNORE INTO late15
                        (model,asset,start,signal_ms,fill_ms,side,raw,probability,quote,qty,status,watch)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (i,asset,start,stamp,after["received_ms"],signal.side,signal.raw,p,second.quote,
                         second.qty if status == "paper" else None,status,status == "watch")).rowcount
                    if inserted:
                        outcomes.append(status)
                        if status == "paper":
                            db.execute("UPDATE late15_cash SET cash=cash-? WHERE model=?", (STAKE,i))
                reason = {"paper":"вход", "watch":"наблюдение 70–75¢", "filter":"низкая оценка",
                          "cash":"нет средств", None:"уже учтено"}.get("paper" if "paper" in outcomes else next(iter(outcomes),None))
            db.execute("INSERT OR IGNORE INTO late15_checks VALUES(?,?,?)", (asset,stamp//1000,reason))
            db.execute("DELETE FROM late15_checks WHERE stamp<?", (stamp//1000-7*DAY,))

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
        lines = ["BTC и ETH · поздний PAPER 15m · 20–70¢ · $9 за вход"]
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
            for i, name in enumerate(MODELS):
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
                          f"BTC ${assets['BTC']:+.2f} · ETH ${assets['ETH']:+.2f} · Brier {brier:.3f}",
                          "За 4 недели до сегодня, $ " + " / ".join(f"{p:+.2f}" for p in reversed(weeks)),
                          "Прогноз → факт " + " · ".join(f"{s/k:.1%} → {w/k:.1%} ({k})"
                                                       for k,w,s in buckets if k)]
                if n < 500 or days < 30 or opened:
                    lines.append(f"Предварительно · {n}/500, {int(days)}/30 дней · открыто {opened}")
                else:
                    lines.append("Плюс устойчив к удалению лучшей сделки." if total > 0 and total-best > 0
                                 else "Плюс без лучшей сделки не подтверждён.")
            lines.append("\nЗа 24 ч, замеры по двум моделям вместе")
            lines.extend(f"{reason} · {count}" for reason,count in db.execute("""
                SELECT reason,COUNT(*) FROM late15_checks WHERE stamp>=?
                GROUP BY reason ORDER BY COUNT(*) DESC LIMIT 8""", (now-DAY,)))
        return "\n".join(lines)
