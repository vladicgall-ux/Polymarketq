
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


def test_endpoints_use_fresh_prices_and_only_the_fixed_two_minutes():
    start = i.ENDPOINT_CUT
    first, last = payload(start, 7, 100.), payload(start, 10, 100.1)
    seq = [first, last]
    assert i.sample(start, seq) is None
    result = i.sample(start, seq, endpoints=True)
    assert .99 < result[2][-1] < 1.
    assert result == i.sample(start, [first, payload(start, 8, 50.),
                                     last, payload(start, 11, 120.)], endpoints=True)
    assert i.sample(start, [first], endpoints=True) is None
    first["first"]["reference_spot"]["ts"] -= 3
    assert i.sample(start, seq, endpoints=True) is None


def test_endpoints_report_uses_same_read_only_journal_without_midpoints(tmp_path):
    main = tmp_path / "main.sqlite3"
    main.write_bytes(b"untouched")
    research = research15.Research15(main)
    research.setup()
    start = i.ENDPOINT_CUT
    for m in (7, 10):
        p = payload(start, m, 100.+m*.01)
        research.save("ETH", start, m, {"fee": p["fee"], "source": "test"}, p["first"], p["after"])
    research.update_result("ETH", start, "down", start+905)
    before = research.path.read_bytes()
    report = i.report(research.path, start+910, endpoints=True)
    assert "ETH: пригодно 1" in report and "Новые окна с 12.12 13:15" in report
    assert "ETH: пригодно 0" in i.report(research.path, start+910)
    assert research.path.read_bytes() == before and main.read_bytes() == b"untouched"


def test_audit_separates_data_loss_from_rejected_signals(tmp_path, monkeypatch):
    from app import impulse15_audit

    main = tmp_path / "main.sqlite3"
    main.write_bytes(b"untouched")
    research = research15.Research15(main)
    research.setup()
    monkeypatch.setattr(i.u.lr, "fit", lambda train: () if train else None)
    monkeypatch.setattr(i.u.lr, "predict", lambda *args: .90)

    def save(start, minutes=(7,8,9,10), mutation=None, outcome=True, resolved=None):
        for m in minutes:
            p = payload(start,m,100.+m*.01)
            if mutation:
                mutation(m,p)
            research.save("ETH",start,m,{"fee":p["fee"],"source":"test"},p["first"],p["after"])
        if outcome:
            research.update_result("ETH",start,"up",resolved or start+901)

    save(i.CUT-1800)
    save(i.CUT, minutes=(7,9,10))
    save(i.CUT+900, mutation=lambda m,p: p["first"].pop("reference_spot") if m==8 else None)
    save(i.CUT+1800, mutation=lambda m,p: p.update(after=None) if m==10 else None)
    save(i.CUT+2700, outcome=False)
    save(i.CUT+3600, resolved=i.CUT+i.DAY+3000)
    save(i.CUT+4500)
    save(i.CUT+i.DAY)
    before = research.path.read_bytes()
    report = impulse15_audit.report(research.path)
    for expected in ("По расписанию: 96; в журнале: 6; пригодно: 2; проверено: 2",
                     "нет рынка в журнале: 90", "нет одного из снимков 7–10-й минут: 1",
                     "нет свежей цены Binance: 1", "официальный исход не был записан к проверке: 2",
                     "2 сигналов, 1 исполнений", "после сигнала нет свежих стаканов в срок: 1"):
        assert expected in report
    assert research.path.read_bytes() == before and main.read_bytes() == b"untouched"


def test_impulse_only_reads_the_reserve_when_fresh():
    from app.lag15 import spot

    start = i.CUT
    seq = [payload(start,m,100.+m*.01) for m in (7,8,9,10)]
    first = seq[1]["first"]
    tick = first.pop("reference_spot")
    first["impulse_spot_backup"] = {**tick,"transport":"REST"}
    assert spot(first) is None and i.sample(start,seq) is not None
    first["impulse_spot_backup"]["ts"] -= 3
    assert i.sample(start,seq) is None
