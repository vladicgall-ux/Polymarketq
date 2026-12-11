
from app import impulse15 as i, research15


def payload(start, minute, price):
    sec = start+minute*60+1
    ms = sec*1000
    book = lambda stamp: {side: {"stamp_ms":stamp,"asks":[(.5,100)]} for side in ("up","down")}
    first = {"received_ms":ms,"books":book(ms-100),"reference_spot":{
             "source":"Binance aggTrade","ts":sec-.2,"price":price}}
    after = {"received_ms":ms+6000,"books":book(ms+5900)}
    return {"first":first,"after":after,"fee":(.05,1)}


def test_fixed_minute_freshness_and_no_future_frames():
    start = i.CUT
    seq = [payload(start,m,100+(m-7)*.05) for m in range(7,11)]
    a = i.sample(start,seq)
    assert a[0] == (start+601)*1000 and a[1] == .5 and a[2][-1] > 0
    assert a == i.sample(start,seq+[payload(start,11,1)])
    assert i.sample(start,seq[1:]) is None
    seq[1]["first"]["reference_spot"]["ts"] -= 3
    assert i.sample(start,seq) is None


def test_training_excludes_future_resolution_and_separates_assets(monkeypatch):
    sizes = []
    def fit(data):
        sizes.append(len(data))
        return (0.,)*len(data[0][1]) if data else None
    monkeypatch.setattr(i.u.lr,"fit",fit)
    def row(asset,start,known,winner):
        ps=[payload(start,m,100+(m-7)*.05) for m in range(7,11)]
        return asset,start,known,winner,*i.sample(start,ps)
    start=i.CUT
    older=start-900
    rows=[row("BTC",older,start+900,"down"),row("ETH",older,older+900,"up"),
          row("BTC",start,start+900,"up"),row("ETH",start,start+900,"up")]
    results=i.evaluate(rows)
    assert not results["forward"]["BTC"][0]["scores"]
    assert len(results["forward"]["ETH"][-1]["scores"])==1
    assert sizes[-3:]==[0,1,1]


def test_report_reads_journal_and_never_touches_main_balance(tmp_path):
    main=tmp_path/"main.sqlite3"
    main.write_bytes(b"untouched")
    research=research15.Research15(main)
    research.setup()
    start=i.CUT
    for m in range(7,11):
        p=payload(start,m,100.+m*.01)
        research.save("BTC",start,m,{"fee":p["fee"],"source":"test"},p["first"],p["after"])
    research.update_result("BTC",start,"up",start+905)
    before=research.path.read_bytes()
    report=i.report(research.path,start+910)
    assert "BTC: пригодно 1, проверено 0." in report
    assert "Новые окна" in report and "не портфель" in report
    assert research.path.read_bytes()==before and main.read_bytes()==b"untouched"
