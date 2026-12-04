"""Export PAPER observations without Telegram, a wallet, or a writeable database."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3


def export(path, output, *, start=0):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(
            "SELECT l.*, o.winner, o.known_ts FROM market_log l "
            "LEFT JOIN market_log_outcomes o ON o.slug=l.slug WHERE l.end_ts>=? "
            "ORDER BY l.end_ts, l.slug, l.bucket", (start,),
        )
        for row in rows:
            data = dict(row)
            data["features"] = json.loads(data.pop("snapshot"))
            output.write(json.dumps(data, ensure_ascii=False) + "\n")


def main():
    import sys

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="data/gallyam.sqlite3")
    parser.add_argument("--from-ts", type=int, default=0, help="first market end (Unix timestamp in seconds)")
    args = parser.parse_args()
    export(args.db, sys.stdout, start=args.from_ts)


if __name__ == "__main__":
    main()
