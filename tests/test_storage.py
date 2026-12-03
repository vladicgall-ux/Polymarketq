import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from app.db import DB


class StorageTests(unittest.TestCase):
    def test_existing_wal_database_keeps_balance_settings_and_open_trade(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gallyam.sqlite3"
            db = DB(path, 622)
            with closing(sqlite3.connect(path)) as connection:
                self.assertEqual(connection.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            db.put_setting("stake_percent", "4")
            trade_id = db.open_trade({
                "slug": "btc-test", "asset": "BTC", "side": "Down",
                "entry": 0.5, "shares": 40, "stake": 20, "fee": 0,
                "opened_ts": 600, "end_ts": 900,
            })
            self.assertIsNotNone(trade_id)
            reopened = DB(path, 999)
            self.assertEqual(reopened.state()["balance"], 602)
            self.assertEqual(reopened.get_setting("stake_percent"), "4")
            self.assertEqual(reopened.open_trades()[0]["id"], trade_id)
            with closing(sqlite3.connect(path)) as connection:
                self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            reopened.pause(True)
            self.assertTrue(reopened.state()["paused"])
