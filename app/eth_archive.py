"""Offline ETH archive importer; never writes to the bot database."""
import argparse
import gzip
import json
import math
import os
import tempfile
from collections import Counter
from datetime import date, datetime, time, timezone
from pathlib import Path

SOURCE = "https://huggingface.co/datasets/kachoio/polymarket-5-minute-crypto-up-down-markets"
PRICE_FIELDS = ("bu", "au", "bd", "ad")
SIZE_FIELDS = ("sau", "sad")


def export_day(db, markets, ticks, day, sink):
    start = int(datetime.combine(day, time(), tzinfo=timezone.utc).timestamp())
    end = start + 86400
    query = """
    SELECT m.condition_id, m.slug, CAST(epoch(m.market_start) AS BIGINT), m.outcome
    FROM read_parquet(?) AS m
    WHERE epoch(m.market_start) >= ? AND epoch(m.market_start) < ?
      AND epoch(m.market_end) = epoch(m.market_start) + 300
      AND m.slug = 'eth-updown-5m-' || CAST(CAST(epoch(m.market_start) AS BIGINT) AS VARCHAR)
    ORDER BY m.market_start, m.slug
    """
    raw = db.execute(query, [str(markets), start, end]).fetchall()
    by_id = {}
    seen_starts = set()
    for ident, slug, window_start, outcome in raw:
        if ident in by_id or window_start in seen_starts:
            raise ValueError(f"Дублированный рынок: {slug}")
        seen_starts.add(window_start)
        by_id[ident] = (slug, window_start, outcome if outcome in ("Up", "Down") else None)
    if not by_id:
        raise ValueError("За выбранный день нет 5-минутных рынков ETH.")
    def emit(row):
        sink.write(json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n")

    emit({"type": "meta", "source": SOURCE, "day_utc": str(day), "asset": "ETH",
          "data": "top_of_book_1s", "outcome_known_at": None,
          "limitations": ["no_full_book", "no_historical_fees", "no_binance_flow", "no_receive_timestamps"]})
    for ident, (slug, starts, winner) in by_id.items():
        emit({"type": "market", "condition_id": ident, "slug": slug, "start": starts,
              "end": starts + 300, "winner": winner})

    counts = Counter()
    seen = set()
    paired = Counter()
    gaps = []
    last = {}
    cursor = db.execute("""
        SELECT DISTINCT condition_id,t,bu,au,bd,ad,sau,sad FROM read_parquet(?)
        WHERE t >= ? AND t < ? ORDER BY condition_id,t,bu,au,bd,ad,sau,sad
        """, [str(ticks), start, end])
    rows = cursor.fetchmany(2048)
    prev = None
    while rows:
        for ident, ts, *values in rows:
            if ident not in by_id or not by_id[ident][1] <= ts < by_id[ident][1] + 300:
                continue
            key = ident, ts
            if prev == key:
                raise ValueError(f"Противоречивые снимки рынка на секунде {ts}.")
            prev = key
            if ident in last:
                gaps.append(ts - last[ident])
            last[ident] = ts
            seen.add(ident)
            clean = [float(v) if v is not None and math.isfinite(v) else None for v in values]
            clean = [v if v is not None and (0 < v <= 1 if i < 4 else v > 0) else None
                     for i, v in enumerate(clean)]
            bu, au, bd, ad, sau, sad = clean
            if au and ad and sau and sad and (not bu or bu <= au) and (not bd or bd <= ad):
                paired[ident] += 1
            counts[ident] += 1
            emit({"type": "tick", "condition_id": ident, "ts": ts, **dict(zip(PRICE_FIELDS + SIZE_FIELDS, clean))})
        rows = cursor.fetchmany(2048)
    summary = {"markets": len(by_id), "with_ticks": len(seen), "complete_300_ticks": sum(n == 300 for n in counts.values()),
               "with_outcome": sum(value[2] is not None for value in by_id.values()),
               "ticks": sum(counts.values()), "paired_asks": sum(paired.values()),
               "one_second_intervals": sum(n == 1 for n in gaps), "intervals": len(gaps),
               "max_gap_s": max(gaps, default=None)}
    emit({"type": "summary", **summary})
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--markets", type=Path, required=True)
    parser.add_argument("--ticks", type=Path, required=True)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--out", type=Path, required=True, help="New .jsonl.gz file")
    args = parser.parse_args()
    if args.out.suffixes[-2:] != [".jsonl", ".gz"] or args.out.exists():
        parser.error("--out must be a new .jsonl.gz file")
    if not args.markets.is_file() or not args.ticks.is_file():
        parser.error("Provide both local source Parquet files.")
    try:
        import duckdb
    except ImportError:
        parser.error("Offline importer requires duckdb. Bot runtime does not.")
    fd, temp = tempfile.mkstemp(dir=args.out.parent)
    os.close(fd)
    try:
        with duckdb.connect() as db, gzip.open(temp, "wt", encoding="utf-8") as sink:
            summary = export_day(db, args.markets, args.ticks, args.day, sink)
        os.link(temp, args.out)  # Atomic no-overwrite publication.
        print(json.dumps(summary, ensure_ascii=False))
    finally:
        os.unlink(temp)


if __name__ == "__main__":
    main()
