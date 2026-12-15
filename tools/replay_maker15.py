"""Offline test of maker15 rules. Inputs are local top-of-book databases and Gamma metadata."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
import argparse
import json
import sqlite3
import urllib.parse
import urllib.request
from contextlib import closing

from app.maker15 import SIDES, LABELS, Result, plan, fills, pressure


def read(folder):
    windows = defaultdict(dict)
    for path in sorted(folder.glob("*.db")):
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            for slug,start,stamp,*prices in db.execute("""SELECT slug,window_start,ts_ms,
                up_bid,up_ask,up_bid_sz,up_ask_sz,down_bid,down_ask,down_bid_sz,down_ask_sz
                FROM ticks WHERE window_s=900 AND ok=1 AND secs_into BETWEEN 300 AND 446"""):
                t = stamp-start*1000
                if all(isinstance(p,(int,float)) for p in prices):
                    windows[start,slug][t] = dict(zip(SIDES, (prices[:4],prices[4:])))
    return windows


def fetch_metadata(windows, *, minutes=15):
    # Public Polymarket endpoints only. Run explicitly, outside the bot.
    slugs = sorted({slug for start,slug in windows
                    if slug in (f"btc-updown-{minutes}m-{start}",f"eth-updown-{minutes}m-{start}")})
    result = {}
    for i in range(0,len(slugs),48):
        keys = slugs[i:i+48]
        query = urllib.parse.urlencode([("slug",s) for s in keys])
        url = "https://gamma-api.polymarket.com/markets?closed=true&limit=100&"+query
        with urllib.request.urlopen(url,timeout=30) as response:
            for market in json.load(response):
                slug = market["slug"]
                fees = market.get("feeSchedule")
                if slug not in keys or market.get("closed") is not True or not fees:
                    continue
                prices = json.loads(market["outcomePrices"])
                if sorted(prices) != ["0","1"]:
                    continue
                winner = json.loads(market["outcomes"])[prices.index("1")].lower()
                result[slug] = [winner,fees["rate"],fees["exponent"],market.get("resolutionSource"),
                                market.get("closedTime")]
    return result


def evaluate(folder, current=False, fetch=False):
    windows = read(folder)
    path = folder/"settled.json"
    if fetch:
        if path.exists():
            raise FileExistsError("Keep the existing settled.json or use a new directory")
        meta = fetch_metadata(windows)
        with path.open("x") as handle:
            json.dump(meta,handle)
    else:
        meta = json.loads(path.read_text())
    groups = defaultdict(lambda:[Result() for _ in LABELS])
    counts = Counter()
    # First three files through Aug 13 12:30 UTC, then last two files.
    split = int(datetime(2026,8,13,12,30,tzinfo=timezone.utc).timestamp())
    for (start,slug), samples in sorted(windows.items()):
        asset = slug.split("-")[0]
        if asset not in ("btc","eth") or slug != f"{asset}-updown-15m-{start}" or slug not in meta:
            continue
        winner,rate,exponent,source,_ = meta[slug]
        if source != f"https://data.chain.link/streams/{asset}-usd-twap-60s-streams" or winner not in SIDES:
            continue
        counts["with_outcome"] += 1
        times = sorted(samples)
        if times[0] > 305000:
            continue
        second = next((t for t in times if 5000 <= t-times[0] <= 12000), None)
        if second is None:
            continue
        counts["pairs"] += 1
        if current:
            rate,exponent = (.05 if asset == "btc" else .01), 1
        order = plan(samples[times[0]],samples[second],(rate,exponent))
        if not order:
            continue
        counts["eligible"] += 1
        later = [t for t in times if second < t <= second+120000]
        complete = later and max(b-a for a,b in zip([second]+later,later+[second+120000])) <= 10000
        if not complete:
            counts["incomplete"] += 1
        taken = fills(order,(samples[t] for t in later),pressure(order,samples[times[0]],samples[second]))
        phase = "early" if start < split else "holdout"
        for key in ("all",phase,phase+"-"+asset):
            counts[key] += 1
            for index,(result, trades) in enumerate(zip(groups[key], taken)):
                if index in (1,2) and not complete:
                    continue
                result.add(trades,winner)
    print("windows",len(windows),counts)
    for key, results in groups.items():
        print(key)
        for label, result in zip(LABELS,results):
            print(result.line(label), "paired",result.double, "single_net", round(result.single_net,2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder",type=Path)
    parser.add_argument("--current",action="store_true",help="Stress with BTC 5%, ETH 1% fee coefficients")
    parser.add_argument("--fetch",action="store_true",help="Fetch public Gamma outcomes into a new settled.json")
    args = parser.parse_args()
    evaluate(args.folder,args.current,args.fetch)
