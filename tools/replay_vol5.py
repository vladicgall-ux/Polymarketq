"""Run from the repo root with python -m tools.replay_vol5 DATA_DIR [--fetch]."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import csv
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import sqlite3
import zipfile

from app.vol5 import RULES, SIDES, Score, entries, select, signal
from tools.replay_maker15 import fetch_metadata


def candles(folder, asset):
    data = {}
    for path in sorted(folder.glob(asset.upper()+"USDT-1m-*.zip")):
        with zipfile.ZipFile(path) as archive, archive.open(path.stem+".csv") as raw:
            for row in csv.reader(io.TextIOWrapper(raw)):
                stamp = int(row[0])
                t = stamp // (1000000 if stamp >= 10**15 else 1000)
                data[t] = {"t": t, "o": float(row[1]), "c": float(row[4])}
    return data


def quotes(folder):
    windows = defaultdict(dict)
    for path in sorted(folder.glob("*.db")):
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            for slug, start, stamp, *frame in db.execute("""
                SELECT slug,window_start,ts_ms,up_ask,up_ask_sz,down_ask,down_ask_sz
                FROM ticks WHERE window_s=300 AND secs_into BETWEEN 74 AND 94 AND ok=1"""):
                windows[start, slug][stamp-start*1000] = frame
    return windows


def evaluate(folder, fetch=False):
    data = {a: candles(folder, a) for a in ("btc", "eth")}
    windows = quotes(folder)
    path = folder / "settled5.json"
    if fetch:
        if path.exists():
            raise FileExistsError(path)
        meta = fetch_metadata(windows, minutes=5)
        with path.open("x") as handle:
            json.dump(meta, handle)
    else:
        meta = json.loads(path.read_text())
    groups = defaultdict(lambda: defaultdict(Score))
    counts = Counter()
    midpoint = int(datetime(2026, 8, 16, 6, tzinfo=timezone.utc).timestamp())
    split = int(datetime(2026, 8, 13, 12, 30, tzinfo=timezone.utc).timestamp())
    for (start, slug), samples in sorted(windows.items()):
        asset = slug.split("-")[0]
        if asset not in data or slug != f"{asset}-updown-5m-{start}" or slug not in meta:
            continue
        winner, rate, exponent, source, _ = meta[slug]
        if winner not in SIDES:
            continue
        counts["matched"] += 1
        pair = select(sorted(samples))
        if pair is None:
            continue
        first, second = (samples[t] for t in pair)
        if not all(isinstance(p, (int, float)) for p in first+second):
            continue
        feature = signal([data[asset].get(t, {}) for t in range(start-59*60, start+60, 60)]
                         + [{"t": start+60}], start)
        if not feature:
            continue
        phase = "early" if start < split else "late"
        oracle = "60s" if source == f"https://data.chain.link/streams/{asset}-usd-twap-60s-streams" else "other"
        counts[phase, oracle] += 1
        for model, fee in (("archive", (rate, exponent)), ("dec", (.05 if asset == "btc" else .01, 1))):
            trades = entries(feature, first, second, fee)
            keys = [phase, phase+"-"+oracle]
            if model == "dec" and oracle == "60s":
                keys.extend([phase+"-"+asset, phase+"-"+feature[0]])
                if feature[0] == "normal":
                    keys.extend(["normal-"+asset, "normal-first" if start < midpoint else "normal-last"])
                    stress = entries(feature, first, second, fee, slippage=.03)
                    for rule, trade in stress.items():
                        groups["stress", "normal"][rule].add(trade, winner)
            for key in keys:
                for rule, trade in trades.items():
                    groups[model, key][rule].add(trade, winner)
    print("windows", len(windows), counts)
    for key, scores in sorted(groups.items()):
        print(*key, " | ".join(scores[r].line() for r in RULES))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    evaluate(args.folder, args.fetch)
