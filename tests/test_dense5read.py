import sqlite3
from app import dense5read
from app.db import DB


LEGACY_SQL = """SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o ON o.slug=f.slug AND o.end_ts=f.end_ts
WHERE f.end_ts>=? AND f.end_ts<=? AND f.observed_ms<=?"""


def expected(db, since, until, now, asset=None):
    suffix=' AND f.asset=?' if asset is not None else ''
    args=(since,until,now*1000) if asset is None else (since,until,now*1000,asset)
    return db.execute(LEGACY_SQL+suffix+' ORDER BY f.end_ts,f.slug,f.observed_ms',args).fetchall()


def populate(path):
    # Deliberately include exact chunk boundaries, ties, different assets,
    # absent/mismatched official outcomes, and a frame after report cutoff.
    start=1798000000
    db=DB(path,300)
    for i,end in enumerate((start-1,start,start+3599,start+3600,start+3601,start+7200,start+7201)):
        for asset in ('ETH','BTC'):
            slug=f'{asset.lower()}-updown-5m-{end-300}'
            for sec in (76,81):
                observed=(end-300)*1000+sec*1000
                db.log_fresh5(slug,asset,end,sec,observed,f'{asset}:{i}:{sec}')
                db.log_market(slug,asset,end,sec//5,observed,.5,'{}')
            if i%2:
                db.finalize_market_log(slug,end+(1 if asset=='ETH' else 0),end+5,'Up')
    db.log_fresh5('future-frame','BTC',start+7200,75,(start+9000)*1000,'{}')
    return db,start


def test_legacy_rows_order_bounds_and_asset_filter(tmp_path):
    db,start=populate(tmp_path/'journal.sqlite3')
    with sqlite3.connect(db.path) as conn:
        original=list(conn.iterdump())
    with sqlite3.connect((tmp_path/'journal.sqlite3').as_uri()+'?mode=ro',uri=True) as conn:
        for asset in (None,'BTC','ETH','missing'):
            for lo,hi,now in [(start,start+7200,start+8000),(start+3600,start+3600,start+8000),
                              (start+7200,start+7200,start+8000),(start+10,start,start+8000),
                              (start+.5,start+3600.5,start+8000),(start,start+7200,start+100)]:
                assert list(dense5read.records(conn,lo,hi,now,asset=asset))==expected(conn,lo,hi,now,asset)
        assert not conn.in_transaction
    with sqlite3.connect(db.path) as conn:
        assert list(conn.iterdump())==original


def test_read_lock_released_before_yield_and_writer_preserved(tmp_path):
    db,start=populate(tmp_path/'journal.sqlite3')
    with sqlite3.connect((tmp_path/'journal.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=.1) as reader:
        baseline=expected(reader,start,start+7200,start+8000)
        rows=dense5read.records(reader,start,start+7200,start+8000)
        first=next(rows)
        # A writer COMMIT fails under DELETE journaling while an unfinished
        # SELECT still holds a shared lock. A suspended bounded iterator has
        # already exhausted its cursor, so this write must succeed instead.
        with sqlite3.connect(db.path,timeout=.1,isolation_level=None) as writer:
            assert writer.execute('pragma journal_mode').fetchone()[0]=='delete'
            writer.execute('BEGIN IMMEDIATE')
            writer.execute('INSERT INTO market_log_fresh5 VALUES (?,?,?,?,?,?)',
                           ('new-future','BTC',start+9000,75,(start+9000)*1000,'{}'))
            writer.execute('COMMIT')
        assert [first,*rows]==baseline
    with sqlite3.connect(db.path) as conn:
        assert conn.execute("select snapshot from market_log_fresh5 where slug='new-future'").fetchone()==('{}',)
        assert conn.execute('pragma integrity_check').fetchone()==('ok',)


def test_interim_backdated_frames_and_outcomes_do_not_change_section(tmp_path):
    db,start=populate(tmp_path/'journal.sqlite3')
    now=start+8000
    with sqlite3.connect((tmp_path/'journal.sqlite3').as_uri()+'?mode=ro',uri=True) as reader:
        baseline=expected(reader,start,start+7200,now)
        rows=dense5read.records(reader,start,start+7200,now)
        first=next(rows) # ceilings and first hour now read; future hours not yet read
        # Append an observation and official outcome that predate `now` but
        # commit after the scan began. They must appear only in the NEXT scan,
        # just like a SELECT statement that already started before commit.
        late_end=start+3601
        slug=f'btc-updown-5m-{late_end-300}'
        db.log_fresh5(slug,'BTC',late_end,82,(late_end-300)*1000+82000,'late frame')
        db.finalize_market_log(slug,late_end,late_end+5,'Down')
        assert [first,*rows]==baseline
        following=list(dense5read.records(reader,start,start+7200,now))
        assert following==expected(reader,start,start+7200,now)
        assert following!=baseline
        assert any(r[4]=='late frame' and r[5]=='Down' for r in following)


def test_read_only_and_missing_schema_failure_is_not_empty_success(tmp_path):
    import pytest
    path=tmp_path/'journal.sqlite3'
    db,start=populate(path)
    with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as reader:
        assert list(dense5read.records(reader,start,start+7200,start+8000))
        with pytest.raises(sqlite3.OperationalError,match='readonly'):
            reader.execute("delete from market_log_fresh5")
    with sqlite3.connect(db.path) as conn:
        conn.execute('DROP TABLE market_log_outcomes')
    with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as reader:
        with pytest.raises(sqlite3.OperationalError,match='no such table'):
            list(dense5read.records(reader,start,start+7200,start+8000))
        with pytest.raises(sqlite3.OperationalError,match='no such table'):
            list(dense5read.records(reader,start+7200,start,start+8000))


def test_full_report_old_vs_bounded_with_all_dense_studies_active(tmp_path,monkeypatch):
    import json
    from app import fresh5,fast_chart5,bid_quality5,btc_fresh_reversal5,paired_chart5,reportall
    from test_combined5 import consistent_row
    from test_bid_quality5 import samples as bid_samples
    from test_fast_chart5 import data as fast_samples
    from test_btc_fresh_reversal5 import windows as reversal_samples
    db=DB(tmp_path/'journal.sqlite3',300);db.pause(True)
    cases=[(fresh5.START,consistent_row(fresh5.START)[2]),
           (fast_chart5.START,fast_samples(fast_chart5.START)),
           (bid_quality5.START,bid_samples(bid_quality5.START*1000)),
           (btc_fresh_reversal5.START,reversal_samples(btc_fresh_reversal5.START)[2]),
           (paired_chart5.START,fast_samples(paired_chart5.START))]
    for i,(start,frames) in enumerate(cases):
        for asset in ('BTC','ETH'):
            slug=f'{asset.lower()}-updown-5m-{start}'
            for ms,raw in frames.items():
                snapshot=json.loads(raw)
                db.log_fresh5(slug,asset,start+300,ms//1000,start*1000+ms,json.dumps(snapshot))
                db.log_market(slug,asset,start+300,ms//5000,start*1000+ms,.5,json.dumps(snapshot))
            db.finalize_market_log(slug,start+300,start+310,'Up' if i%2 else 'Down')
    now=paired_chart5.START+700
    with sqlite3.connect(db.path) as conn:original=list(conn.iterdump())
    fast=reportall.collect(db.path,now)
    monkeypatch.setattr(dense5read,'records',expected)
    legacy=reportall.collect(db.path,now)
    assert fast==legacy
    assert reportall.messages(fast,now)==reportall.messages(legacy,now)
    sections=dict(fast)
    assert 'новый журнал' in sections['quality5']
    assert 'ускоренное подтверждение' in sections['chart5']
    assert 'Качество bid+spread' in sections['chart5']
    assert 'BTC защищённый: свежая пара' in sections['chart5']
    assert 'Общий BTC/ETH недоступен' not in sections['chart5']
    assert 'Раздел недоступен' not in '\n'.join(sections.values())
    with sqlite3.connect(db.path) as conn:assert list(conn.iterdump())==original
