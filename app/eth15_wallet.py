"""Isolated PAPER ledger; consumes only newly collected ETH frames."""
from contextlib import closing
import json
import sqlite3
import time
from pathlib import Path

from . import unified15 as u
from .research15 import WINDOW

INITIAL = 300.
FRACTION = .03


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

    def settle(self):
        if not self.path.exists():
            return
        with closing(self.connect()) as db, db, closing(self.research.connect()) as source:
            db.execute("BEGIN IMMEDIATE")
            for start,side,stake,qty in db.execute("SELECT start,side,stake,qty FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchall():
                row=source.execute("SELECT winner,known_ts FROM markets WHERE asset='ETH' AND start=?",(start,)).fetchone()
                if not row or row[0] not in ("up","down") or row[1]<start+WINDOW:
                    continue
                payout=qty if row[0]==side else 0.
                db.execute("UPDATE decisions SET winner=?,pnl=? WHERE start=?",(row[0],payout-stake,start))
                db.execute("UPDATE state SET cash=cash+? WHERE id=1",(payout,))

    def observe(self, asset, start, first, after):
        # Called only by collector after writing a fresh minute sample, never by report/replay.
        if asset!="ETH" or not 300 <= first["received_ms"]/1000-start < 360:
            return
        if not self.path.exists():
            return
        stamp=first["received_ms"]
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            enabled,since,cash=db.execute("SELECT enabled,since,cash FROM state WHERE id=1").fetchone()
            if not enabled or start<since or db.execute("SELECT 1 FROM decisions WHERE start=?",(start,)).fetchone():
                return
            reason="нет пригодного снимка"
            side=stake=qty=None
            if db.execute("SELECT 1 FROM decisions WHERE side IS NOT NULL AND winner IS NULL").fetchone():
                reason="предыдущая позиция не рассчитана"
            else:
                with closing(self.research.connect()) as src:
                    payloads=[json.loads(r[0]) for r in src.execute("SELECT payload FROM snapshots WHERE asset='ETH' AND start=? AND received_ms<=? ORDER BY received_ms",(start,stamp))]
                    found=u.sample(start,payloads)
                    if found:
                        _,market,x,payload=found
                        rows=src.execute("""SELECT m.start,m.winner,m.known_ts,s.payload FROM markets m
                          JOIN snapshots s USING(asset,start) WHERE m.asset='ETH' AND m.start<? AND
                          m.winner IN ('up','down') AND m.known_ts+1<=? ORDER BY m.start,s.received_ms""",(start,stamp/1000))
                        groups={}
                        for old,winner,known,raw in rows:
                            groups.setdefault((old,winner,known),[]).append(json.loads(raw))
                        train=[]
                        for (old,winner,known),frames in groups.items():
                            sample=u.sample(old,frames)
                            if sample and known>=old+WINDOW:
                                _,m,v,_=sample
                                train.append((known,u.lr.market_logit(m),(v[0],v[2]),winner=="up"))
                        train.sort(key=lambda r:r[0])
                        weights=u.lr.fit([r[1:] for r in train[-u.lr.TRAIN_LIMIT:]])
                        reason="мало истории"
                        if weights is not None:
                            p=u.lr.predict(u.lr.market_logit(market),(x[0],x[2]),weights)
                            stake=cash*FRACTION
                            signal,fill=u.entry(start,payload,p,stake) if stake>0 else (False,None)
                            reason="нет преимущества" if not signal else "нет исполнения после задержки"
                            if fill:
                                side,qty=fill
                                reason="открыто"
                                db.execute("UPDATE state SET cash=cash-? WHERE id=1",(stake,))
            db.execute("INSERT INTO decisions(start,stamp,reason,side,stake,qty) VALUES(?,?,?,?,?,?)",
                       (start,stamp,reason,side,stake if side else None,qty))

    def report(self):
        with closing(self.connect()) as db:
            enabled,since,cash=db.execute("SELECT enabled,since,cash FROM state WHERE id=1").fetchone()
            rows=db.execute("SELECT start,reason,side,stake,qty,winner,pnl FROM decisions ORDER BY start").fetchall()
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
               f"P/L ${pnl:+.2f} · ROI {pnl/staked if staked else 0:+.1%} · просадка ${dd:.2f}"]
        if closed:
            lines.append(f"Без лучшей ${pnl-max(r[6] for r in closed):+.2f}.")
        from collections import Counter
        reasons=Counter(r[1] for r in rows if not r[2])
        lines.append("Пропуски: "+("; ".join(f"{k}: {v}" for k,v in reasons.most_common()) or "нет"))
        for r in rows[-5:]:
            if r[2]:
                lines.append(f"{u.day(r[0]*1000)} {time.strftime('%H:%M UTC',time.gmtime(r[0]))} {r[2].upper()} ${r[3]:.2f} · "+(f"${r[6]:+.2f}" if r[5] else "открыта"))
        lines.append("Только новые рынки после запуска. Комиссия, +2¢, 5–12 с. Основной счёт не меняется.")
        return "\n".join(lines)
