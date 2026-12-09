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
