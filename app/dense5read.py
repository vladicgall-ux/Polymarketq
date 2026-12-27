"""Bounded read-only dense market journal scan for PAPER reports.

The host uses SQLite rollback journaling (DELETE). Fetch each chronological
hour completely before yielding its rows, so SQLite releases the SELECT read
lock between ranges instead of holding it over the whole historical interval.
Callers must use their existing read-only connection, without a long explicit
transaction. The fixed report cutoff, total order, join, and inclusive end
bounds are unchanged. Capture append-only rowid ceilings in one statement to
exclude interim inserts and outcome finalizations, including delayed writes
stamped before the cutoff. Like existing sparse scans this is not an atomic
snapshot across report sections, or across concurrent prune/deletes/manual
rowid reuse. The bot uses ordinary INSERT OR IGNORE and oldest-row pruning.
"""

CHUNK_SECONDS = 3600


def records(db, since, until, now, *, asset=None):
    """Yield the legacy selected columns in exactly the same SQL order."""
    lower = since
    # Both ceilings are captured in one short read statement, before any
    # range scan. Delayed inserts to either append-only table then stay outside
    # this section even if their observed/known timestamps precede cutoff.
    frames_max,outcomes_max=db.execute("""SELECT
      (SELECT COALESCE(MAX(rowid),0) FROM market_log_fresh5),
      (SELECT COALESCE(MAX(rowid),0) FROM market_log_outcomes)""").fetchall()[0]
    # Optional predicate is a fixed SQL fragment, never caller-provided SQL.
    asset_clause = ' AND f.asset=?' if asset is not None else ''
    sql = ("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
      FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o ON o.slug=f.slug AND o.end_ts=f.end_ts AND o.rowid<=?
      WHERE f.rowid<=? AND f.end_ts>=? AND f.end_ts<? AND f.end_ts<=? AND f.observed_ms<=?"""
      + asset_clause + " ORDER BY f.end_ts,f.slug,f.observed_ms")
    while lower <= until:
        upper = lower + CHUNK_SECONDS
        args=(outcomes_max,frames_max,lower,upper,until,now*1000)
        if asset is not None:
            args += (asset,)
        # Do not yield directly from the live cursor: its read lock would then
        # span Python grouping/yielding work. fetchall exhausts this bounded
        # statement before any row is returned to the caller.
        yield from db.execute(sql,args).fetchall()
        lower=upper
