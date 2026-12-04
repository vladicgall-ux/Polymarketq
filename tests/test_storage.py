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


def test_data_dir_preserves_sqlite_when_workdir_changes(tmp_path):
    import os
    from pathlib import Path
    import subprocess
    import sys

    dirs = [tmp_path / "old-app", tmp_path / "new-app"]
    for folder in dirs:
        folder.mkdir()
    data = tmp_path / "persistent"
    path = data / "gallyam.sqlite3"
    env = {**os.environ, "DATA_DIR": str(data),
           "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
    env.pop("DB_PATH", None)
    code = "from app import config; from app.db import DB; db = DB(config.DB_PATH, 300); "
    subprocess.run([sys.executable, "-c", code + 'db.put_setting("stake_percent", "4")'],
                   cwd=dirs[0], env=env, check=True)
    env["DB_PATH"] = "data/gallyam.sqlite3"  # the old sample env value
    subprocess.run([sys.executable, "-c", code + 'assert db.get_setting("stake_percent") == "4"'],
                   cwd=dirs[1], env=env, check=True)
    assert path.is_file()
    assert not any((folder / "data").exists() for folder in dirs)

    custom = data / "other.sqlite3"
    env["DB_PATH"] = str(custom)
    subprocess.run([sys.executable, "-c", code + 'assert db.get_setting("stake_percent") is None'],
                   cwd=dirs[1], env=env, check=True)
    assert custom.is_file()
