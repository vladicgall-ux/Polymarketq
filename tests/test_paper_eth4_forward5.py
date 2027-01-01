import json
import sqlite3

from app import paper_adaptive_forward5 as study


def market(db, epoch, later_probability=.65):
    slug = f"eth-updown-5m-{epoch//1000}"
    end = (epoch + study.SPAN) // 1000
    db.execute("INSERT INTO timing_entries VALUES(?,?,?,?,?,?,?)",
               (slug, "ETH", end, 62., "Up", 60, "standard"))
    for seconds, probability in ((65,.70),(70,later_probability),(75,later_probability)):
        t = epoch + seconds * 1000
        data = {"spot_guard": False, "fee_schedule": [.01, 1], "regime": "calm",
                "up_asks": [[.53, 100]], "down_asks": [[.48, 100]],
                "bid_snapshot": {"up": [t-100, [[.52, 100]]], "down": [t-100, [[.47, 100]]]},
                "book_seen_ms": {"up": t-100, "down": t-100}}
        db.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                   ("ETH", slug, end, seconds//5, t, probability, json.dumps(data)))
    db.execute("INSERT INTO market_log_outcomes VALUES(?,?,?,?)", (slug, end, end+35, "Up"))


def test_eth4_portfolios_start_together_and_leave_existing_portfolios_intact():
    t = study.parse_time(study.ETH4_START)
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE market_log(asset,slug,end_ts,bucket,observed_ms,p_up,snapshot);
            CREATE TABLE timing_entries(slug,asset,end_ts,entry_sec,side,threshold_sec,variant);
            CREATE TABLE market_log_outcomes(slug,end_ts,known_ts,winner);
        """)
        market(db,t-study.SPAN)
        market(db,t)
        market(db,t+study.SPAN,.68)
        end=t+2*study.SPAN
        regular = study.run(db,t-study.SPAN,end,end+40_000,ledger=True)["portfolios"]
        early = study.run(db,t-study.SPAN,end,t,eth4_start=t)["portfolios"]
        assert all(p["name"] not in study.ETH4_ARMS for p in early)
        extended = study.run(db,t-study.SPAN,end,end+40_000,ledger=True,eth4_start=t)["portfolios"]
        assert extended[:-2] == regular
        first, second = extended[-2:]
        assert (first["name"],second["name"]) == study.ETH4_ARMS
        assert first["fills_closed"]==2 and second["fills_closed"]==1
        assert second["skips"]["probability_dropped"]==1
        assert first["trades"][0]["stake"]==second["trades"][0]["stake"]==3.
        assert all(tr["decision_ms"]>=t and .57<tr["all_in"]<.58
                   for p in (first,second) for tr in p["trades"])
        assert abs(first["trades"][1]["stake"]-.01*first["trades"][0]["balance"])<1e-8


def test_report_shows_both_eth4_variants_and_rejection_reason(monkeypatch):
    from types import SimpleNamespace
    import sys

    from app import report_worker, reportall

    t = study.parse_time(study.ETH4_START)
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE market_log(asset,slug,end_ts,bucket,observed_ms,p_up,snapshot);
            CREATE TABLE timing_entries(slug,asset,end_ts,entry_sec,side,threshold_sec,variant);
            CREATE TABLE market_log_outcomes(slug,end_ts,known_ts,winner);
        """)
        market(db,t)

        class BorrowedDB:
            def __getattr__(self, name):
                return getattr(db,name)

            def close(self):
                pass

        real_sqlite = study.sqlite3
        monkeypatch.setattr(study, "sqlite3", SimpleNamespace(
            connect=lambda *_args, **_kwargs: BorrowedDB(),
            OperationalError=real_sqlite.OperationalError,
        ))
        monkeypatch.setattr(reportall, "REPORTS", ())
        for module in (reportall.filtered_forward, reportall.regime_forward5, reportall.cross_asset_adaptive5):
            monkeypatch.setattr(module,"report",lambda *_: "legacy")
        monkeypatch.setattr(report_worker.os, "nice", lambda *_: None, raising=False)
        import contextlib
        import io
        monkeypatch.setattr(sys,"argv",["app.report_worker","trial.sqlite3",str((t+study.SPAN+40_000)//1000)])
        out=io.StringIO()
        with contextlib.redirect_stdout(out):
            report_worker.main()
        sections=dict(json.loads(out.getvalue()))
        assert sections["filtered_forward"]=="legacy"
        report=sections["paper_adaptive_forward5"]
        assert "ETH 4¢ · повторная проверка · от 5 с · входов 1" in report
        assert "ETH 4¢ · защита от ослабления сигнала · от 5 с · входов 0" in report
        assert "вероятность снизилась более чем на 2 п.п." in report
