from app.eth15_wallet import Eth15Wallet
from app.research15 import Research15
from app import unified15 as u
from contextlib import closing


def frame(t):
    return {"received_ms":t*1000,"books":{s:{"stamp_ms":t*1000,"asks":[[.4,100]]} for s in ("up","down")},
            "reference_spot":{"ts":t,"price":100+(t%900)/10000}}


def test_wallet_start_no_backfill_settle_once(tmp_path, monkeypatch):
    research=Research15(tmp_path/"main.sqlite3")
    research.setup()
    w=Eth15Wallet(research)
    assert "остановлен" in w.report()
    w.toggle(True,now=1801)
    meta={"fee":[0,1],"source":"test"}
    monkeypatch.setattr(u.lr,"fit",lambda rows:(0.,0.))
    monkeypatch.setattr(u.lr,"predict",lambda *a:.8)
    for start in (1800,2700,3600):
        for t in range(start,start+360,60):
            first,after=frame(t),frame(t+5)
            research.save("ETH",start,t//60,meta,first,after)
            w.observe("ETH",start,first,after)
    with closing(w.connect()) as db:
        rows=db.execute("SELECT start,side,stake FROM decisions ORDER BY start").fetchall()
        assert rows==[(2700,"up",9.),(3600,None,None)]
    research.update_result("ETH",2700,"up",3601)
    w.settle()
    report=w.report()
    assert "закрыто 1" in report and "побед 1" in report
    w.settle()
    assert w.report()==report
    w.toggle(False)
    assert "остановлен" in w.report()
    assert not (tmp_path/"main.sqlite3").exists()


def test_audit_replays_closed_fill_without_mutating_wallet(tmp_path, monkeypatch):
    research = Research15(tmp_path/"main.sqlite3")
    research.setup()
    w = Eth15Wallet(research)
    assert "ещё не записаны" in w.audit()
    assert not w.path.exists()
    w.toggle(True, now=1)
    assert "закрытых сделок пока нет" in w.audit()
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0., 0.))
    monkeypatch.setattr(u.lr, "predict", lambda *a: .2)
    start = 1800
    for t in range(start, start+360, 60):
        first, after = frame(t), frame(t+5)
        research.save("ETH", start, t//60, {"fee":[0,1],"source":"test"}, first, after)
        w.observe("ETH", start, first, after)
    research.update_result("ETH", start, "up", start+901)
    w.settle()
    before = w.report()
    audit = w.audit()
    assert "DOWN · цена 42.0% · исход UP · $-9.00" in audit
    assert "модель 80.0% / стакан 50.0% · запас +38.0 п.п." in audit
    assert "Brier на совпавших исполнениях (1/1): модель 0.6400, стакан 0.2500" in audit
    assert w.report() == before
    with closing(research.connect()) as db, db:
        db.execute("DELETE FROM snapshots WHERE asset='ETH' AND start=?", (start,))
    audit = w.audit()
    assert "DOWN · цена 42.0% · исход UP · $-9.00 · прогноз не восстановлен" in audit
    assert "Brier" not in audit
    assert w.report() == before
