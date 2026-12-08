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
    assert not u.evaluate(data)["pairs"]
    assert seen==[0,0]

def test_missing_journal(tmp_path):
    assert "недоступен" in u.report(tmp_path/"absent.sqlite3")
