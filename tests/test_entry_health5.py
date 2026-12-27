import sqlite3
from app import entry_health5 as h, btc_fresh_reversal5, chart5
from app.db import DB
from test_btc_fresh_reversal5 import windows

def test_outcome_free_pair_diagnostic():
    e=btc_fresh_reversal5.START
    sparse=[windows(e,stale=True),windows(e+300)]
    dense=[windows(e),windows(e+300)]
    result,cause=h.compare_pairs(sparse,dense,e+390)
    assert result['dense']==1 and result['both']==1
    assert cause['стаканы или комиссия']==1
    no_future,_=h.compare_pairs(sparse,dense,e+80)
    assert no_future['missing']==2 and no_future['dense']==0

def test_read_only_and_active_families(tmp_path):
    e=btc_fresh_reversal5.START
    db=DB(tmp_path/'j.db',300);db.pause(True)
    asset,s,w,o,k=windows(e)
    for ms,snapshot in w.items():
        slug=f'btc-updown-5m-{e}'
        db.log_market(slug,'BTC',e+300,ms//5000,s+ms,.5,snapshot)
        db.log_fresh5(slug,'BTC',e+300,ms//1000,s+ms,snapshot)
    with sqlite3.connect(db.path) as con: before=list(con.iterdump())
    r=h.report(db.path,e+100)
    for text in ('BTC контроль','ETH контроль','обычная','BTC повтор защиты','Зеркало 1','Качество bid+spread','Высокая','Свежая защита','Режимы','ETH одна свеча','BTC новая защита: свежая'):
        assert text.lower() in r.lower()
    with sqlite3.connect(db.path) as con:assert before==list(con.iterdump())
    assert db.state()['paused'] and not db.open_trades()
