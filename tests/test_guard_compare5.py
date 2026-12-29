import hashlib
import json
from pathlib import Path
import pytest
from app import guard_compare5 as g, reportall, chart5, smart_window5 as smart
from app.db import DB
from test_paired_chart5 import row
from test_smart_window5 import window

T=g.START

def test_guard_only_and_independent_stakes():
    rows=[row(T+i*300,winner='down') for i in range(-1,15)]
    protected,shadow=g.compare_chart(rows,T+4600)
    assert len(protected.closed)==6
    assert len(shadow.closed)==15
    assert [r[1] for r in protected.closed[:3]]==pytest.approx([3,2.97,2.94])
    assert protected.closed==shadow.closed[:6]
    assert protected.balance>=282 and shadow.balance<282
    assert protected.skips[g.CAP_REJECTION]>0
    assert not protected.skips['пауза после 5 убытков подряд']
    assert not shadow.skips[g.CAP_REJECTION]
    assert protected is not shadow


def test_smart_guard_only_same_signal_and_time():
    windows=[window('BTC',(T+i*300)*1000,winner='down') for i in range(-1,15)]
    p,s=g.compare_smart(windows,T+4600)
    assert len(p.closed)==6 and len(s.closed)==15
    assert p.closed==s.closed[:6]
    assert p.balance>=282 and s.balance<282
    assert p.skips[g.CAP_REJECTION]>0
    assert not p.skips['пауза после 5 убытков подряд']
    assert p is not s


def test_scope_technical_checks_and_one_open():
    rows=[row(T-300),row(T,known=T+1100),row(T+300),row(T+600,stale=True),row(T+900),row(T+1200,fee=()),row(g.END)]
    for r in g.compare_chart(rows,T+1300):
        assert len(r.closed)==1 and r.opened is None
        assert r.skips['предыдущая позиция не рассчитана']==3
        assert r.skips['стаканы или комиссия']==1
    bad=window(start=(T+300)*1000,all_pairs=False)
    bad.frames[2][1]['legacy']=None
    for r in g.compare_smart([window(start=(T-300)*1000),window(start=T*1000),bad,window(start=g.END*1000)],T+1000):
        assert len(r.closed)==1 and r.opened is None


def test_reportall_separate_rows_hash_and_existing_text(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    for i in range(-1,15):
        t=T+i*300
        a,start,frames,winner,known=row(t,winner='down')
        slug=f'btc-updown-5m-{t}'
        for ms,payload in frames.items():db.log_market(slug,a,t+300,ms//5000,start+ms,.5,payload)
        for slot,(stamp,raw) in window('BTC',start,winner=winner).frames.items():db.log_smart5(slug,a,t+300,slot,stamp,json.dumps(raw))
        db.finalize_market_log(slug,t+300,known,winner)
    before=hashlib.sha256(Path(db.path).read_bytes()).hexdigest()
    now=T+4600
    actual=reportall.collect(db.path,now)
    body=dict(actual)['chart5']
    start=body.index('\n\nОтдельное PAPER сравнение дневной защиты 6%')
    block=body[start:]
    assert block.count('  Новый PAPER 1% / защита 6% · ')==2
    assert block.count('  Теневой контроль 1% / без паузы · ')==2
    assert '0/6 побед' in block and '0/15 побед' in block
    assert 'ошибка расчёта' not in body.lower()
    assert all(len(m.encode('utf-16-le'))//2<4096 for m in reportall.messages(actual,now))
    monkeypatch.setattr(g,'START',now+300)
    legacy=reportall.collect(db.path,now)
    assert [(k,body[:start] if k=='chart5' else v) for k,v in actual]==legacy
    assert hashlib.sha256(Path(db.path).read_bytes()).hexdigest()==before
    assert db.state()['paused'] and not db.open_trades()
