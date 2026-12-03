"""SQLite-хранилище: баланс, сделки, пробы модели (для калибровки), настройки."""
from __future__ import annotations

import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path


class DB:
    def __init__(self, path, start_balance):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = str(path)
        self.start_balance = float(start_balance)
        # WAL needs shared-memory support from the filesystem hosting the database.
        # Let SQLite migrate an existing WAL database before starting transactions.
        with closing(sqlite3.connect(self.path, timeout=15, isolation_level=None)) as c:
            mode = c.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            if mode != "delete":
                raise sqlite3.OperationalError(f"Could not activate SQLite rollback journal: {mode}")
        with self._tx() as c:
            c.execute("CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), "
                      "balance REAL NOT NULL, paused INTEGER NOT NULL DEFAULT 0, admin_id INTEGER NOT NULL DEFAULT 0)")
            c.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            c.execute("CREATE TABLE IF NOT EXISTS trades ("
                      "id INTEGER PRIMARY KEY AUTOINCREMENT, slug TEXT NOT NULL, url TEXT, asset TEXT NOT NULL, "
                      "side TEXT NOT NULL, token TEXT, entry REAL, shares REAL, stake REAL, fee REAL, "
                      "p_model REAL, edge REAL, regime TEXT, open_price REAL, opened_ts INTEGER, end_ts INTEGER, "
                      "status TEXT NOT NULL DEFAULT 'OPEN', outcome TEXT, pnl REAL, closed_ts INTEGER)")
            c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_trades_slug ON trades(slug)")
            c.execute("CREATE INDEX IF NOT EXISTS ix_trades_status ON trades(status)")
            c.execute("CREATE TABLE IF NOT EXISTS probes ("
                      "id INTEGER PRIMARY KEY AUTOINCREMENT, slug TEXT NOT NULL, asset TEXT, bucket INTEGER NOT NULL, "
                      "ts INTEGER, end_ts INTEGER, p_up REAL, up_ask REAL, down_ask REAL, outcome_up INTEGER, "
                      "UNIQUE(slug, bucket))")
            c.execute("INSERT OR IGNORE INTO state(id, balance) VALUES(1, ?)", (self.start_balance,))

    # ---------- соединения ----------
    @contextmanager
    def _tx(self):
        c = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        c.row_factory = sqlite3.Row
        try:
            c.execute("BEGIN IMMEDIATE")
            yield c
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            c.close()

    @contextmanager
    def _ro(self):
        c = sqlite3.connect(self.path, timeout=15)
        c.row_factory = sqlite3.Row
        try:
            yield c
        finally:
            c.close()

    # ---------- состояние ----------
    def state(self):
        with self._ro() as c:
            return c.execute("SELECT * FROM state WHERE id=1").fetchone()

    def set_admin(self, uid: int) -> bool:
        with self._tx() as c:
            return c.execute("UPDATE state SET admin_id=? WHERE id=1 AND admin_id=0", (uid,)).rowcount == 1

    def pause(self, value: bool):
        with self._tx() as c:
            c.execute("UPDATE state SET paused=? WHERE id=1", (int(value),))

    def equity(self) -> float:
        with self._ro() as c:
            bal = c.execute("SELECT balance FROM state WHERE id=1").fetchone()[0]
            locked = c.execute("SELECT COALESCE(SUM(stake),0) FROM trades WHERE status='OPEN'").fetchone()[0]
            return bal + locked

    # ---------- настройки ----------
    def all_settings(self) -> dict:
        with self._ro() as c:
            return {r["key"]: r["value"] for r in c.execute("SELECT key, value FROM settings")}

    def get_setting(self, key):
        with self._ro() as c:
            r = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            return r["value"] if r else None

    def put_setting(self, key, value):
        with self._tx() as c:
            c.execute("INSERT INTO settings(key,value) VALUES(?,?) "
                      "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    # ---------- сделки ----------
    def open_trade(self, t: dict):
        """Резервирует ставку из баланса. Одна сделка на рынок (unique slug)."""
        with self._tx() as c:
            bal = c.execute("SELECT balance FROM state WHERE id=1").fetchone()[0]
            if t["stake"] > bal + 1e-9:
                return None
            try:
                cur = c.execute(
                    "INSERT INTO trades(slug,url,asset,side,token,entry,shares,stake,fee,p_model,edge,regime,"
                    "open_price,opened_ts,end_ts,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'OPEN')",
                    (t["slug"], t.get("url"), t["asset"], t["side"], t.get("token"), t["entry"], t["shares"],
                     t["stake"], t["fee"], t.get("p_model"), t.get("edge"), t.get("regime"),
                     t.get("open_price"), t["opened_ts"], t["end_ts"]))
            except sqlite3.IntegrityError:
                return None
            c.execute("UPDATE state SET balance=balance-? WHERE id=1", (t["stake"],))
            return cur.lastrowid

    def close_trade(self, tid: int, outcome: str, won: bool, now: int | None = None):
        with self._tx() as c:
            t = c.execute("SELECT * FROM trades WHERE id=? AND status='OPEN'", (tid,)).fetchone()
            if not t:
                return None
            payout = t["shares"] if won else 0.0
            pnl = payout - t["stake"]
            c.execute("UPDATE trades SET status='CLOSED', outcome=?, pnl=?, closed_ts=? WHERE id=?",
                      (outcome, pnl, int(now or time.time()), tid))
            c.execute("UPDATE state SET balance=balance+? WHERE id=1", (payout,))
            bal = c.execute("SELECT balance FROM state WHERE id=1").fetchone()[0]
            return pnl, bal

    def void_trade(self, tid: int, now: int | None = None):
        """Рынок не разрешился вовремя — ставка возвращается."""
        with self._tx() as c:
            t = c.execute("SELECT * FROM trades WHERE id=? AND status='OPEN'", (tid,)).fetchone()
            if not t:
                return False
            c.execute("UPDATE trades SET status='VOID', pnl=0, closed_ts=? WHERE id=?", (int(now or time.time()), tid))
            c.execute("UPDATE state SET balance=balance+? WHERE id=1", (t["stake"],))
            return True

    def open_trades(self):
        with self._ro() as c:
            return c.execute("SELECT * FROM trades WHERE status='OPEN' ORDER BY id").fetchall()

    def has_trade(self, slug) -> bool:
        with self._ro() as c:
            return c.execute("SELECT 1 FROM trades WHERE slug=?", (slug,)).fetchone() is not None

    def trades(self, limit=10):
        with self._ro() as c:
            return c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT ?", (limit,)).fetchall()

    def stats(self):
        with self._ro() as c:
            return c.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(pnl>0),0) wins, COALESCE(SUM(pnl<=0),0) losses, "
                "COALESCE(SUM(pnl),0) pnl, COALESCE(SUM(stake),0) staked FROM trades WHERE status='CLOSED'").fetchone()

    def count_opened_since(self, ts) -> int:
        with self._ro() as c:
            return c.execute("SELECT COUNT(*) FROM trades WHERE opened_ts>=?", (ts,)).fetchone()[0]

    def realized_since(self, ts) -> float:
        with self._ro() as c:
            return c.execute("SELECT COALESCE(SUM(pnl),0) FROM trades WHERE status='CLOSED' AND closed_ts>=?",
                             (ts,)).fetchone()[0]

    def range_stats(self, a, b):
        with self._ro() as c:
            return c.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(pnl>0),0) wins, COALESCE(SUM(pnl),0) pnl FROM trades "
                "WHERE status='CLOSED' AND closed_ts>=? AND closed_ts<?", (a, b)).fetchone()

    def recent_closed_pnls(self, n, after_id=0):
        with self._ro() as c:
            rows = c.execute("SELECT pnl FROM trades WHERE status='CLOSED' AND id>? "
                             "ORDER BY closed_ts DESC, id DESC LIMIT ?", (after_id, n)).fetchall()
            return [r[0] for r in rows]

    def max_closed_id(self) -> int:
        with self._ro() as c:
            return c.execute("SELECT COALESCE(MAX(id),0) FROM trades WHERE status='CLOSED'").fetchone()[0]

    def reset(self) -> bool:
        with self._tx() as c:
            if c.execute("SELECT 1 FROM trades WHERE status='OPEN'").fetchone():
                return False
            c.execute("DELETE FROM trades")
            c.execute("DELETE FROM settings WHERE key LIKE '\\_%' ESCAPE '\\'")
            c.execute("UPDATE state SET balance=?, paused=0 WHERE id=1", (self.start_balance,))
            return True

    # ---------- пробы модели ----------
    def record_probe(self, p: dict) -> bool:
        with self._tx() as c:
            return c.execute(
                "INSERT OR IGNORE INTO probes(slug,asset,bucket,ts,end_ts,p_up,up_ask,down_ask) VALUES(?,?,?,?,?,?,?,?)",
                (p["slug"], p["asset"], p["bucket"], p["ts"], p["end_ts"], p["p_up"], p.get("up_ask"),
                 p.get("down_ask"))).rowcount == 1

    def pending_probe_slugs(self, now, max_age):
        with self._ro() as c:
            rows = c.execute("SELECT slug, MAX(end_ts) e FROM probes WHERE outcome_up IS NULL AND end_ts<=? "
                             "AND end_ts>=? GROUP BY slug", (now, now - max_age)).fetchall()
            return [(r["slug"], r["e"]) for r in rows]

    def settle_probes(self, slug, up_won: int):
        with self._tx() as c:
            c.execute("UPDATE probes SET outcome_up=? WHERE slug=? AND outcome_up IS NULL", (up_won, slug))

    def expire_probes(self, cutoff):
        with self._tx() as c:
            c.execute("UPDATE probes SET outcome_up=-1 WHERE outcome_up IS NULL AND end_ts<?", (cutoff,))

    def settled_probes(self, limit=20000):
        with self._ro() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM probes WHERE outcome_up IN (0,1) ORDER BY id DESC LIMIT ?", (limit,))]
