"""Isolated PAPER ledger; consumes only newly collected ETH frames."""
from contextlib import closing
from dataclasses import dataclass
import json
import sqlite3
import time
from pathlib import Path

from . import unified15 as u
from . import loss_guard5
from .research15 import WINDOW

INITIAL = 300.
FRACTION = .03


@dataclass(frozen=True)
class Plan:
    start: int
    stamp: int
    since: float
    stake: float
    reason: str
    market: float | None = None
    prob: float | None = None
    choice: tuple | None = None


class Eth15Wallet:
    def __init__(self, research):
        self.research = research
        self.path = Path(research.path).with_name("eth15_wallet.sqlite3")

    def connect(self):
        db = sqlite3.connect(self.path,timeout=5)
        db.executescript("""
        CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1),
          enabled INTEGER, since REAL, cash REAL);
        INSERT OR IGNORE INTO state VALUES(1,0,0,300);
        CREATE TABLE IF NOT EXISTS decisions(start INTEGER PRIMARY KEY, stamp INTEGER,
          reason TEXT, side TEXT, stake REAL, qty REAL, winner TEXT, pnl REAL);
        CREATE TABLE IF NOT EXISTS forecasts(
          start INTEGER PRIMARY KEY, ready_ms INTEGER, fill_ms INTEGER,
          market REAL, prob REAL);
        """)
        return db

    def toggle(self, enabled, now=None):
        now = time.time() if now is None else now
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if enabled:
                db.execute("UPDATE state SET enabled=1,since=? WHERE id=1 AND enabled=0",(now,))
            else:
                db.execute("UPDATE state SET enabled=0 WHERE id=1")
        return self.report()

    def open_markets(self):
        if not self.path.exists():
            return []
        with closing(self.connect()) as db:
            return db.execute("SELECT 'ETH',start FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchall()

    def settle(self):
        if not self.path.exists():
            return
        with closing(self.connect()) as db, db, closing(self.research.connect()) as source:
            db.execute("BEGIN IMMEDIATE")
            for start,side,stake,qty in db.execute("SELECT start,side,stake,qty FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchall():
                row=source.execute("SELECT winner,known_ts FROM markets WHERE asset='ETH' AND start=?",(start,)).fetchone()
                if not row or row[0] not in ("up","down") or row[1] is None or row[1]<start+WINDOW:
                    continue
                payout=qty if row[0]==side else 0.
                db.execute("UPDATE decisions SET winner=?,pnl=? WHERE start=?",(row[0],payout-stake,start))
                db.execute("UPDATE state SET cash=cash+? WHERE id=1",(payout,))
                # The legacy decisions table has no settlement receipt field.
                # Add a new-only guard ledger, never infer/backfill old closures.
                observed = row[1]*1000  # authoritative persisted receipt, not a reconstruction
                if observed >= loss_guard5.START*1000:
                    db.execute("CREATE TABLE IF NOT EXISTS guard5_closures(start INTEGER PRIMARY KEY,known_ms INTEGER NOT NULL,pnl REAL NOT NULL)")
                    db.execute("INSERT OR IGNORE INTO guard5_closures VALUES(?,?,?)",(start,observed,payout-stake))

    @staticmethod
    def loss_guard(db,stamp):
        if stamp < loss_guard5.START*1000 or not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='guard5_closures'").fetchone():
            return loss_guard5.LossGuard()
        rows = db.execute("SELECT known_ms,pnl FROM guard5_closures WHERE known_ms>=? AND known_ms<=? ORDER BY known_ms,start",(loss_guard5.START*1000,stamp))
        return loss_guard5.from_closed(rows,stamp)

    def prepare(self, asset, start, first, fee):
        stamp = first["received_ms"]
        if asset != "ETH" or not 300 <= stamp/1000-start < 360 or not self.path.exists():
            return None
        with closing(self.connect()) as db:
            enabled, since, cash = db.execute("SELECT enabled,since,cash FROM state").fetchone()
            if not enabled or start < since or db.execute("SELECT 1 FROM decisions WHERE start=?", (start,)).fetchone():
                return None
            stake = cash * FRACTION
            args = (start, stamp, since, stake)
            if db.execute("SELECT 1 FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchone():
                return Plan(*args, "предыдущая позиция не рассчитана")
            if not self.loss_guard(db,stamp).permits(stamp):
                return Plan(*args,loss_guard5.REASON)
        if u.pair15.schedule(fee) is None:
            return Plan(*args, "нет комиссии")
        if not u.pair15.fresh(first, start):
            return Plan(*args, "нет свежей пары стаканов")
        current = {"fee": fee, "first": first}
        with closing(self.research.connect()) as src:
            src.execute("BEGIN")
            forecast = self.forecast(src, start, stamp, exact=True, current=current)
        if not forecast:
            return Plan(*args, "нет пригодного снимка")
        market, prob, payload = forecast
        if prob is None:
            return Plan(*args, "мало истории", market)
        choice, reason = u.decide(start, payload, prob, stake, band=u.PAPER_BAND)
        return Plan(*args, reason, market, prob, choice)

    def observe(self, plan, ready_ms, first, after, fee):
        """Only a plan frozen before the second request may use its quotes."""
        if plan is None or plan.stamp != first["received_ms"]:
            return
        start, stake = plan.start, plan.stake
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            enabled, since, cash = db.execute("SELECT enabled,since,cash FROM state").fetchone()
            if (not enabled or since != plan.since or start < since or
                    db.execute("SELECT 1 FROM decisions WHERE start=?", (start,)).fetchone()):
                return
            reason = plan.reason
            side = qty = fill_ms = None
            if plan.choice:
                if db.execute("SELECT 1 FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchone():
                    reason = "предыдущая позиция не рассчитана"
                elif after is not None and not self.loss_guard(db,after["received_ms"]).permits(after["received_ms"]):
                    reason = loss_guard5.REASON
                elif stake != cash * FRACTION:
                    reason = "средства изменились после прогноза"
                elif not plan.stamp <= ready_ms <= plan.stamp + 2000:
                    reason = "прогноз просрочен"
                else:
                    payload = {"fee": fee, "first": first, "after": after}
                    fill, reason = u.confirm(start, payload, plan.choice, stake, ready_ms, band=u.PAPER_BAND)
                    if fill:
                        side, qty = fill
                        fill_ms = after["received_ms"]
                        db.execute("UPDATE state SET cash=cash-? WHERE id=1", (stake,))
            db.execute("INSERT INTO decisions(start,stamp,reason,side,stake,qty) VALUES(?,?,?,?,?,?)",
                       (start,plan.stamp,reason,side,stake if side else None,qty))
            db.execute("INSERT INTO forecasts VALUES(?,?,?,?,?)",
                       (start, ready_ms, fill_ms, plan.market, plan.prob))

    @staticmethod
    def forecast(src, start, stamp, exact=False, *, current=None):
        # Old audits retain their original common-window Binance filter.
        book_only = current is not None
        sampler = u.book_sample if book_only else u.sample
        if book_only:
            previous = src.execute("""SELECT 1 FROM snapshots WHERE asset='ETH' AND start=?
                AND received_ms>=? AND received_ms<? LIMIT 1""", (start, (start+300)*1000, stamp)).fetchone()
            if previous:
                return None
            payloads = [current]
        else:
            payloads = [json.loads(r[0]) for r in src.execute(
                "SELECT payload FROM snapshots WHERE asset='ETH' AND start=? AND received_ms<=? ORDER BY received_ms",
                (start, stamp))]
        found = sampler(start, payloads)
        if not found or (exact and found[0] != stamp):
            return None
        _, market, x, payload = found
        # Order light market keys first. Invalid samples must not consume the limit.
        keys = src.execute("""SELECT start,winner FROM markets
            WHERE asset='ETH' AND start<? AND winner IN ('up','down')
              AND known_ts+1<=? AND known_ts>=start+?
            ORDER BY known_ts DESC,start DESC""", (start, stamp/1000, WINDOW))
        train = []
        for old, winner in keys:
            rows = src.execute("""SELECT payload FROM snapshots
                WHERE asset='ETH' AND start=? AND received_ms>=? AND received_ms<?
                ORDER BY received_ms,minute""",
                (old, (old+(300 if book_only else 0))*1000, (old+360)*1000))
            sample = sampler(old, (json.loads(row[0]) for row in rows))
            if sample:
                _, m, v, _ = sample
                train.append((u.lr.market_logit(m), (v[0], v[-1]), winner == "up"))
                if len(train) == u.lr.TRAIN_LIMIT:
                    break
        train.reverse()
        weights = u.lr.fit(train)
        p = None if weights is None else u.lr.predict(u.lr.market_logit(market), (x[0], x[-1]), weights)
        return market, p, payload

    @staticmethod
    def readonly(path):
        return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2)

    def audit(self):
        from datetime import datetime, timezone, timedelta
        from math import isclose

        if not self.path.exists():
            return "ETH 15m PAPER: сделки ещё не записаны."
        with closing(self.readonly(self.path)) as db:
            rows = db.execute("""SELECT start,stamp,side,stake,qty,winner,pnl FROM decisions
                WHERE side IS NOT NULL AND winner IS NOT NULL ORDER BY start DESC LIMIT 12""").fetchall()
            saved = {}
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='forecasts'").fetchone():
                saved = {start: (market, prob, ready, filled) for start, market, prob, ready, filled in
                         db.execute("SELECT start,market,prob,ready_ms,fill_ms FROM forecasts WHERE fill_ms IS NOT NULL")}
        if not rows:
            return "ETH 15m PAPER: закрытых сделок пока нет."
        lines = ["ETH 15m · разбор PAPER · последние закрытые сделки",
                 "UTC+5 · вероятности для купленной стороны. Цена — безубыточность с расходами.",
                 "Для новых входов показан записанный прогноз, для старых — пересчёт."]
        pairs = []
        try:
            src = self.readonly(self.research.path)
        except sqlite3.OperationalError:
            src = None
        from contextlib import nullcontext
        with closing(src) if src else nullcontext():
            for start, stamp, side, stake, qty, winner, pnl in reversed(rows):
                when = datetime.fromtimestamp(stamp/1000, timezone(timedelta(hours=5))).strftime("%d.%m %H:%M")
                cost = stake / qty
                line = f"{when} {side.upper()} · цена {cost:.1%} · исход {winner.upper()} · ${pnl:+.2f}"
                matched = False
                if start in saved:
                    market, p, ready, filled = saved[start]
                    line += f" · прогноз +{ready-stamp} мс, вход +{filled-stamp} мс"
                    matched = True
                elif src:
                    replay = self.forecast(src, start, stamp, exact=True)
                    if replay and replay[1] is not None:
                        market, p, payload = replay
                        _, fill = u.entry(start, payload, p, stake)
                        matched = fill and fill[0] == side and isclose(fill[1], qty, rel_tol=1e-8)
                if matched:
                    if side == "down":
                        market, p = 1-market, 1-p
                    pairs.append((p, market, side == winner))
                    lines.append(line + f" · модель {p:.1%} / стакан {market:.1%} · запас {100*(p-cost):+.1f} п.п.")
                    continue
                lines.append(line + " · прогноз не восстановлен")
        if pairs:
            model = sum((p-y)**2 for p, _, y in pairs)/len(pairs)
            book = sum((m-y)**2 for _, m, y in pairs)/len(pairs)
            lines.append(f"Brier на совпавших исполнениях ({len(pairs)}/{len(rows)}): модель {model:.4f}, стакан {book:.4f}. Меньше лучше.")
        lines.append("Для старых сделок пересчёт может отличаться после очистки журнала. Счета не меняются.")
        return "\n".join(lines)

    def report(self):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            enabled,since,cash=db.execute("SELECT enabled,since,cash FROM state WHERE id=1").fetchone()
            rows=db.execute("SELECT start,reason,side,stake,qty,winner,pnl FROM decisions ORDER BY start").fetchall()
            new = db.execute("""SELECT COUNT(*), SUM(pnl), SUM(stake), MAX(pnl), SUM(pnl>0)
                                FROM decisions JOIN forecasts USING(start)
                                WHERE winner IS NOT NULL AND fill_ms IS NOT NULL""").fetchone()
        closed=[r for r in rows if r[5] is not None]
        opened=[r for r in rows if r[2] and r[5] is None]
        pnl=sum(r[6] for r in closed)
        staked=sum(r[3] for r in closed)
        peak=equity=INITIAL
        dd=0.
        for r in closed:
            equity+=r[6];peak=max(peak,equity);dd=max(dd,peak-equity)
        lines=[f"ETH 15m · обученный стакан · PAPER · {'включён' if enabled else 'остановлен'}",
               f"Старт $300 · ставка 3% · свободно ${cash:.2f} · открыто {len(opened)}/1",
               f"Оценено окон {len(rows)} · закрыто {len(closed)} · побед {sum(r[6]>0 for r in closed)}",
               f"P/L ${pnl:+.2f} · ROI {format(pnl/staked, '+.1%') if staked else 'не измерен'} · просадка ${dd:.2f}"]
        if new[0]:
            lines.append(f"Новый алгоритм · побед {new[4]}/{new[0]} · P/L ${new[1]:+.2f} · ROI {new[1]/new[2]:+.1%}")
            if new[0] > 1:
                lines.append(f"Новый алгоритм без лучшей сделки · P/L ${new[1]-new[3]:+.2f}")
        if closed:
            lines.append(f"Вся история без лучшей ${pnl-max(r[6] for r in closed):+.2f}.")
        from collections import Counter
        reasons=Counter(r[1] for r in rows if not r[2])
        lines.append("Пропуски: "+("; ".join(f"{k}: {v}" for k,v in reasons.most_common()) or "нет"))
        for r in rows[-5:]:
            if r[2]:
                lines.append(f"{u.day(r[0]*1000)} {time.strftime('%H:%M UTC',time.gmtime(r[0]))} {r[2].upper()} ${r[3]:.2f} · "+(f"${r[6]:+.2f}" if r[5] else "открыта"))
        lines.append("ROI по закрытым ставкам. Комиссия, +2¢, 5–12 с. Основной счёт не меняется.")
        return "\n".join(lines)
