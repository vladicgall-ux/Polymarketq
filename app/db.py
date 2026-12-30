"""SQLite-хранилище: баланс, сделки, пробы модели (для калибровки), настройки."""
from __future__ import annotations

import sqlite3
from . import filtered_forward
import math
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
            c.execute("CREATE TABLE IF NOT EXISTS trade_reports (trade_id INTEGER PRIMARY KEY, balance REAL NOT NULL)")
            c.execute("CREATE TABLE IF NOT EXISTS paper_comparison ("
                      "slug TEXT NOT NULL, variant TEXT NOT NULL, asset TEXT NOT NULL, end_ts INTEGER NOT NULL, "
                      "side TEXT NOT NULL, shares REAL NOT NULL, stake REAL NOT NULL, pnl REAL, "
                      "PRIMARY KEY(slug, variant))")
            c.execute(filtered_forward.SQL)
            c.execute("CREATE TABLE IF NOT EXISTS groq_reviews ("
                      "slug TEXT NOT NULL, version TEXT NOT NULL, model TEXT NOT NULL, "
                      "decision TEXT NOT NULL, regime TEXT NOT NULL, reason_code TEXT NOT NULL, reason TEXT NOT NULL, "
                      "reviewed_ts INTEGER NOT NULL, latency_ms INTEGER NOT NULL, PRIMARY KEY(slug, version, model))")
            c.execute("CREATE TABLE IF NOT EXISTS groq_replays ("
                      "slug TEXT NOT NULL, version TEXT NOT NULL, model TEXT NOT NULL, snapshot TEXT NOT NULL, "
                      "conflict INTEGER NOT NULL, total_ms INTEGER NOT NULL, input_entry REAL, "
                      "status TEXT NOT NULL, replay_entry REAL, replay_shares REAL, PRIMARY KEY(slug, version, model))")
            c.execute("CREATE TABLE IF NOT EXISTS eth_fast ("
                      "slug TEXT PRIMARY KEY, end_ts INTEGER NOT NULL, observed_ms INTEGER NOT NULL, "
                      "side TEXT NOT NULL, probability REAL NOT NULL, fills TEXT NOT NULL)")
            c.execute("CREATE TABLE IF NOT EXISTS market_log ("
                      "slug TEXT NOT NULL, asset TEXT NOT NULL, end_ts INTEGER NOT NULL, bucket INTEGER NOT NULL, "
                      "observed_ms INTEGER NOT NULL, p_up REAL NOT NULL, snapshot TEXT NOT NULL, PRIMARY KEY(slug,bucket))")
            c.execute("CREATE INDEX IF NOT EXISTS ix_market_log_end ON market_log(end_ts)")
            c.execute("CREATE TABLE IF NOT EXISTS market_log_fresh5 ("
                      "slug TEXT NOT NULL, asset TEXT NOT NULL, end_ts INTEGER NOT NULL, sec INTEGER NOT NULL, "
                      "observed_ms INTEGER NOT NULL, snapshot TEXT NOT NULL, PRIMARY KEY(slug,sec))")
            c.execute("CREATE INDEX IF NOT EXISTS ix_market_log_fresh5_end ON market_log_fresh5(end_ts)")
            c.execute("CREATE TABLE IF NOT EXISTS market_log_smart5 ("
                      "slug TEXT NOT NULL, asset TEXT NOT NULL, end_ts INTEGER NOT NULL, slot INTEGER NOT NULL, "
                      "observed_ms INTEGER NOT NULL, snapshot TEXT NOT NULL, PRIMARY KEY(slug,slot))")
            c.execute("CREATE INDEX IF NOT EXISTS ix_market_log_smart5_end ON market_log_smart5(end_ts)")
            c.execute("CREATE TABLE IF NOT EXISTS timing_entries ("
                      "slug TEXT NOT NULL, variant TEXT NOT NULL, asset TEXT NOT NULL, end_ts INTEGER NOT NULL, "
                      "entry_sec REAL NOT NULL, threshold_sec INTEGER NOT NULL, side TEXT NOT NULL, entry REAL NOT NULL, "
                      "shares REAL NOT NULL, fee REAL NOT NULL, stake REAL NOT NULL, PRIMARY KEY(slug,variant))")
            c.execute("CREATE INDEX IF NOT EXISTS ix_timing_entries_end ON timing_entries(end_ts)")
            c.execute("CREATE TABLE IF NOT EXISTS market_log_outcomes ("
                      "slug TEXT PRIMARY KEY, end_ts INTEGER NOT NULL, known_ts INTEGER NOT NULL, winner TEXT NOT NULL)")
            c.execute("CREATE INDEX IF NOT EXISTS ix_market_log_outcomes_end ON market_log_outcomes(end_ts)")
            c.execute("CREATE TABLE IF NOT EXISTS signal_frames ("
                      "trade_id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, frames TEXT NOT NULL)")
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
    def open_trade(self, t: dict, *, max_open=None):
        """Резервирует ставку из баланса. Одна сделка на рынок (unique slug)."""
        with self._tx() as c:
            state=c.execute("SELECT balance, paused FROM state WHERE id=1").fetchone()
            bal=state["balance"]
            if not (math.isfinite(t["stake"]) and 0<t["stake"]<=bal+1e-9
                    and math.isfinite(t["shares"]) and t["shares"]>0
                    and str(t["side"]).lower() in ("up","down")):
                return None
            if max_open is not None:
                # The engine's risk decision is checked again inside the
                # same write transaction as reserved cash and unique market.
                if state["paused"] or c.execute("SELECT COUNT(*) FROM trades WHERE status='OPEN'").fetchone()[0]>=max_open:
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

    def close_trade(self, tid: int, outcome: str, won: bool, now: int | None = None, *, queue_report: bool = False):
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
            if queue_report:
                c.execute("INSERT INTO trade_reports VALUES (?, ?)", (tid, bal))
            return pnl, bal

    def pending_trade_reports(self):
        with self._ro() as c:
            return c.execute("SELECT t.*, r.balance AS report_balance FROM trade_reports r "
                             "JOIN trades t ON t.id=r.trade_id ORDER BY t.id LIMIT 5").fetchall()

    def mark_trade_report_sent(self, trade_id):
        with self._tx() as c:
            c.execute("DELETE FROM trade_reports WHERE trade_id=?", (trade_id,))

    def record_comparison(self, slug, variant, asset, end_ts, side, shares, stake, *, forward=None):
        with self._tx() as c:
            added = c.execute("INSERT OR IGNORE INTO paper_comparison VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
                             (slug, variant, asset, end_ts, side, shares, stake)).rowcount == 1
            if added and variant == 'filtered' and forward is not None:
                c.execute('SAVEPOINT paper_forward')
                try:
                    filtered_forward.record(c, slug, asset, end_ts, forward[0], side, *forward[1:])
                except Exception:
                    c.execute('ROLLBACK TO paper_forward')
                    # Research ledger failure must not change the original comparison.
                    import logging
                    logging.getLogger(__name__).exception('PAPER filtered forward failed')
                finally:
                    c.execute('RELEASE paper_forward')
            return added

    def record_groq_review(self, *values, replay=None):
        with self._tx() as c:
            added = c.execute("INSERT OR IGNORE INTO groq_reviews VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", values)
            if added.rowcount == 1 and replay is not None:
                c.execute("INSERT INTO groq_replays VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (*values[:3], *replay))

    def groq_review_rows(self, since, version, model):
        with self._ro() as c:
            return c.execute(
                "SELECT p.asset, p.stake, p.pnl, g.decision, g.reason_code, g.reason, "
                "CASE WHEN p.pnl IS NOT NULL THEN (p.pnl + p.stake) > 0 END AS won, "
                "x.conflict, x.total_ms, x.status AS reprice_status, x.replay_shares, x.input_entry, x.replay_entry "
                "FROM groq_reviews g JOIN paper_comparison p ON p.slug=g.slug AND p.variant='filtered' "
                "LEFT JOIN groq_replays x ON x.slug=g.slug AND x.version=g.version AND x.model=g.model "
                "WHERE g.reviewed_ts>=? AND g.version=? AND g.model=? ORDER BY p.end_ts, p.slug",
                (since, version, model),
            ).fetchall()

    def pending_comparison(self, now, max_age):
        with self._ro() as c:
            return c.execute("SELECT slug, end_ts FROM paper_comparison WHERE pnl IS NULL "
                             "AND end_ts BETWEEN ? AND ? GROUP BY slug", (now - max_age, now)).fetchall()

    def settle_comparison(self, slug, winner, known=None):
        with self._tx() as c:
            c.execute("UPDATE paper_comparison SET pnl=(CASE WHEN lower(side)=lower(?) THEN shares ELSE 0 END)-stake "
                      "WHERE slug=? AND pnl IS NULL", (winner, slug))
            if known is not None:
                filtered_forward.settle(c, slug, winner, known)

    def comparison_rows(self, start, end):
        with self._ro() as c:
            return c.execute("SELECT * FROM paper_comparison WHERE end_ts>=? AND end_ts<? ORDER BY end_ts, slug",
                             (start, end)).fetchall()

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

    def set_paper_test(self, balance: float, stake_percent: float, min_stake: float) -> bool:
        with self._tx() as c:
            if c.execute("SELECT 1 FROM trades WHERE status='OPEN'").fetchone():
                return False
            c.execute("UPDATE state SET balance=? WHERE id=1", (balance,))
            c.executemany("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) "
                          "DO UPDATE SET value=excluded.value",
                          (("_paper_test_start", str(balance)), ("stake_percent", str(stake_percent)),
                           ("min_stake_usd", str(min_stake))))
            return True

    def reset(self) -> bool:
        with self._tx() as c:
            if c.execute("SELECT 1 FROM trades WHERE status='OPEN'").fetchone():
                return False
            c.execute("DELETE FROM trade_reports")
            c.execute("DELETE FROM signal_frames")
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


    # ---------- наблюдения и сравнение времени входа ----------
    def log_market(self, slug, asset, end_ts, bucket, observed_ms, p_up, snapshot):
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO market_log VALUES (?, ?, ?, ?, ?, ?, ?)",
                      (slug, asset, end_ts, bucket, observed_ms, p_up, snapshot))

    def log_fresh5(self, slug, asset, end_ts, sec, observed_ms, snapshot):
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO market_log_fresh5 VALUES (?, ?, ?, ?, ?, ?)",
                      (slug, asset, end_ts, sec, observed_ms, snapshot))

    def log_smart5(self, slug, asset, end_ts, slot, observed_ms, snapshot):
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO market_log_smart5 VALUES (?, ?, ?, ?, ?, ?)",
                      (slug, asset, end_ts, slot, observed_ms, snapshot))

    def log_timing(self, slug, variant, asset, end_ts, elapsed, threshold, side, fill, stake):
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO timing_entries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                      (slug, variant, asset, end_ts, elapsed, threshold, side, fill["entry"],
                       fill["shares"], fill["fee"], stake))

    def pending_market_logs(self, now, max_age):
        with self._ro() as c:
            return c.execute("SELECT l.slug, l.end_ts FROM market_log l "
                             "WHERE l.end_ts BETWEEN ? AND ? AND NOT EXISTS "
                             "(SELECT 1 FROM market_log_outcomes o WHERE o.slug=l.slug) "
                             "GROUP BY l.slug, l.end_ts", (now - max_age, now)).fetchall()

    def finalize_market_log(self, slug, end_ts, known_ts, winner):
        if winner.casefold() not in ("up", "down"):
            return
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO market_log_outcomes "
                      "SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM market_log WHERE slug=?)",
                      (slug, end_ts, known_ts, winner, slug))

    def timing_report_data(self, start, end):
        with self._ro() as c:
            counts = c.execute(
                "SELECT COUNT(DISTINCT l.slug), COUNT(DISTINCT o.slug), COUNT(*) "
                "FROM market_log l LEFT JOIN market_log_outcomes o ON o.slug=l.slug "
                "WHERE l.end_ts>=? AND l.end_ts<?", (start, end)).fetchone()
            rows = c.execute("SELECT e.*, lower(e.side)=lower(o.winner) AS won, CASE "
                             "WHEN o.winner IS NULL THEN NULL "
                             "WHEN lower(e.side)=lower(o.winner) THEN e.shares-e.stake ELSE -e.stake END AS pnl "
                             "FROM timing_entries e LEFT JOIN market_log_outcomes o ON e.slug=o.slug "
                             "WHERE e.end_ts>=? AND e.end_ts<? ORDER BY e.end_ts, e.slug", (start, end)).fetchall()
            return rows, *counts

    def record_eth_fast(self, *values):
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO eth_fast VALUES (?, ?, ?, ?, ?, ?)", values)

    def eth_fast_rows(self, cutoff):
        with self._ro() as c:
            return c.execute(
                "SELECT f.*, o.winner, o.known_ts FROM eth_fast f LEFT JOIN market_log_outcomes o ON f.slug=o.slug "
                "WHERE f.end_ts>=? ORDER BY f.end_ts, f.slug", (cutoff,)).fetchall()

    def prune_market_log(self, cutoff, *, eth_cutoff=None):
        with self._tx() as c:
            for table in ("market_log", "market_log_fresh5", "market_log_smart5", "timing_entries"):
                c.execute(f"DELETE FROM {table} WHERE end_ts<?", (cutoff,))
            c.execute("DELETE FROM eth_fast WHERE end_ts<?",
                      (cutoff if eth_cutoff is None else min(eth_cutoff, cutoff),))
            c.execute("DELETE FROM market_log_outcomes WHERE end_ts<? "
                      "AND NOT EXISTS (SELECT 1 FROM eth_fast f WHERE f.slug=market_log_outcomes.slug)",
                      (cutoff,))


    def log_signal_frames(self, trade_id, ts, frames):
        with self._tx() as c:
            c.execute("DELETE FROM signal_frames WHERE ts < ?", (ts - 7 * 86400,))
            c.execute("INSERT OR IGNORE INTO signal_frames "
                      "SELECT id, ?, ? FROM trades WHERE id=?", (ts, frames, trade_id))

    def signal_frame_rows(self, cutoff):
        with self._ro() as c:
            return [dict(row) for row in c.execute(
                "SELECT f.frames, t.asset, t.side, t.outcome, t.status FROM signal_frames f "
                "JOIN trades t ON t.id=f.trade_id WHERE f.ts>=? ORDER BY f.ts DESC LIMIT 500", (cutoff,))]
