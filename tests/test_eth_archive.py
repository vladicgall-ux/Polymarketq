import io
import json
from datetime import date

import pytest

from app.eth_archive import export_day

duckdb = pytest.importorskip("duckdb")


def test_separate_export_filters_eth_and_preserves_unknown_known_time(tmp_path):
    markets = tmp_path / "markets.parquet"
    ticks = tmp_path / "ticks.parquet"
    day = date(2026, 4, 6)
    stamp = 1775433600
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE m(condition_id VARCHAR, slug VARCHAR, market_start TIMESTAMPTZ,
                   market_end TIMESTAMPTZ, outcome VARCHAR)""")
        db.execute("INSERT INTO m VALUES ('eth', ?, to_timestamp(?), to_timestamp(?), 'Up')",
                   [f"eth-updown-5m-{stamp}", stamp, stamp + 300])
        db.execute("INSERT INTO m VALUES ('other', ?, to_timestamp(?), to_timestamp(?), 'Up')",
                   [f"btc-updown-5m-{stamp}", stamp, stamp + 300])
        db.execute("""CREATE TABLE b(condition_id VARCHAR,t BIGINT,bu DOUBLE,au DOUBLE,bd DOUBLE,ad DOUBLE,
                   sau DOUBLE,sad DOUBLE)""")
        db.execute("INSERT INTO b VALUES ('eth',?,.4,.42,.55,.57,9,10), ('eth',?,.4,.42,.55,.57,9,10), "
                   "('eth',?,.4,.42,.55,.57,0,10), ('other',?,.4,.42,.55,.57,9,10)",
                   [stamp, stamp, stamp + 2, stamp])
        db.execute("COPY m TO ? (FORMAT parquet)", [str(markets)])
        db.execute("COPY b TO ? (FORMAT parquet)", [str(ticks)])
        output = io.StringIO()
        summary = export_day(db, markets, ticks, day, output)
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        assert summary["markets"] == 1 and summary["ticks"] == 2 and summary["max_gap_s"] == 2
        assert summary["paired_asks"] == 1 and summary["with_outcome"] == 1
        assert rows[0]["outcome_known_at"] is None and "no_historical_fees" in rows[0]["limitations"]
        assert rows[1]["condition_id"] == "eth" and rows[3]["sau"] is None
