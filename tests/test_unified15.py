from app import unified15 as u

def frame(t, price=.4):
    return {"received_ms":t*1000,"books":{s:{"stamp_ms":t*1000,"asks":[[price,100]]} for s in ("up","down")},
            "reference_spot":{"ts":t,"price":100+(t-1800)/10000}}

def test_fixed_snapshot_and_execution():
    payloads=[{"first":frame(t),"after":frame(t+5),"fee":[0,1]} for t in range(1800,2160,60)]
    stamp, market, x, p=u.sample(1800,payloads)
    assert stamp==2100000 and market==.5
    assert u.execution(1800,p,.8,"up")[1]>0
    assert u.execution(1800,p,.8,"down")[1]==-9
    p["after"]=None
    assert u.execution(1800,p,.8,"up")== (True,None)

def test_no_training_on_future_labels(monkeypatch):
    seen=[]
    monkeypatch.setattr(u.lr,"fit",lambda rows: seen.append(len(rows)))
    data=[(1800,5000,"up",2100000,.5,(1.,0.,0.),{}),
          (2700,5000,"down",3000000,.5,(1.,0.,0.),{})]
    assert all(not r["pairs"] for r in u.evaluate(data))
    assert seen==[0,0]

def test_missing_journal(tmp_path):
    assert "недоступен" in u.report(tmp_path/"absent.sqlite3")

def test_control_uses_same_windows_and_only_removes_binance(monkeypatch):
    fit=[]
    monkeypatch.setattr(u.lr,"fit",lambda rows: fit.append(rows) or ((0.,)*len(rows[0][1]) if rows else None))
    monkeypatch.setattr(u,"execution",lambda *a:(True,1.))
    data=[(1800,2700,"up",2100000,.5,(1.,2.,3.),{}),
          (2700,3600,"down",3000000,.5,(1.,4.,5.),{})]
    rows=u.evaluate(data)
    assert [len(r["pairs"]) for r in rows]==[1,1,1]
    assert fit[1][0][1]==(1.,2.,3.)
    assert fit[2][0][1]==(1.,3.)
    assert [r["fills"] for r in rows]==[[(3000000,1.)]]*3

def test_metrics_reports_drawdown_and_without_best():
    assert "просадка $9.00" in u.metrics([(1,5),(2,-9),(3,3)])
    assert "без лучшей $-6.00" in u.metrics([(1,5),(2,-9),(3,3)])


def test_stale_first_book_does_not_count_as_signal():
    first = frame(2100)
    first["books"]["up"]["stamp_ms"] -= 2001
    assert u.execution(1800, {"first": first, "after": frame(2105), "fee": [0, 1]}, .8, "up") == (False, None)


def test_missing_fee_or_infinite_depth_does_not_count_as_signal():
    first = frame(2100)
    after = frame(2105)
    assert u.entry(1800, {"first": first, "after": after}, .8) == (False, None)
    first["books"]["up"]["asks"] = [[.4, float("inf")]]
    assert u.entry(1800, {"first": first, "after": after, "fee": [0, 1]}, .8) == (False, None)


def test_delayed_fill_uses_full_ladder_after_costs_not_just_top_price():
    import pytest

    first, after = frame(2100), frame(2106)
    # First level can fill five shares, not the entire $9 stake.
    asks = [[.57, 100], [.40, 5]]
    after["books"]["up"]["asks"] = asks
    payload = {"first": first, "after": after, "fee": [.05, 1]}
    c1 = .42 + .05 * .42 * (1 - .42)
    c2 = .59 + .05 * .59 * (1 - .59)
    expected_qty = 5 + (9 - 5 * c1) / c2
    signal, fill = u.entry(1800, payload, .8)
    assert signal and fill[0] == "up" and fill[1] == pytest.approx(expected_qty)
    # A top-of-book-only estimate would incorrectly keep this signal executable.
    assert .55 - c1 >= .02 and .55 - 9 / expected_qty < .02
    assert u.entry(1800, payload, .55) == (True, None)
    # An otherwise profitable partial execution is not a full PAPER fill.
    after["books"]["up"]["asks"] = [[.40, 5]]
    assert u.entry(1800, payload, .8) == (True, None)
