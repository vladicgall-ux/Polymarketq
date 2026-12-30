import hashlib
import json
from pathlib import Path
from app import adaptive5, btc_control_resume5 as c, btc_fresh_resume5, chart5, reportall, vol5
from app.db import DB
from test_adaptive5 import row
from test_chart5 import chart_feature

T=c.START

def make(t, winner='down', asset='BTC', state='normal', **kwargs):
    _,start,samples,w,k = row(t,winner,**kwargs)
    frames={ms:json.dumps(json.loads(s)|{'chart5':chart_feature(state=state,body1=.8)}) for ms,s in samples.items()}
    return asset,start,frames,w,k


def test_both_one_percent_guard_and_shadow_exactly_preserved():
    rows=[make(T-300)]+[make(T+i*300, winner='up' if i<6 else 'down') for i in range(10)]
    rows += [make(T+3000,stale=True),make(T+3300,state='high'),make(T+3600,asset='ETH'),make(c.END)]
    now=T+4000
    raw,common,arms=c.compare(rows,now)
    assert (raw,common)==(12,12)
    opts=dict(adaptive=True,dynamic=True,start_at=T,end_at=c.END,adaptive_entry=chart5.control,market_asset='BTC',collect_events=True)
    orig=adaptive5._replay(rows,now,protected=True,paper_stake_percent=1,disable_loss_streak=False,**opts)
    current=adaptive5._replay(rows,now,protected=False,paper_stake_percent=1,disable_loss_streak=True,**opts)
    assert arms[0][1].closed==orig.closed and arms[0][1].balance==orig.balance
    assert arms[0][1].skips==orig.skips and orig.skips['пауза после 5 убытков подряд']
    assert arms[1][1].closed==current.closed and arms[1][1].balance==current.balance
    assert not current.skips['дневной лимит потери/отдачи пика'] and not current.skips['пауза после 5 убытков подряд']
    assert [orig.closed[0][1],current.closed[0][1]]==[3.,3.]
    assert all(r.opened is None for _,r in arms)
    assert btc_fresh_resume5.START <= T < c.END <= btc_fresh_resume5.END
    assert c.enrolled(T,'BTC') and not c.enrolled(T,'ETH') and not c.enrolled(c.END,'BTC')


def test_real_journal_cutoff_and_read_only_report(tmp_path,monkeypatch):
    db=DB(tmp_path/'journal.db',300);db.pause(True)
    for r in [make(T-300),make(T),make(T+300),make(T+600,known=T+1100),make(T+900),make(T+1200,asset='ETH'),make(c.END)]:
        a,start,frames,w,k=r;t=start//1000;slug=f'{a.lower()}-updown-5m-{t}'
        for ms,payload in frames.items():db.log_market(slug,a,t+300,ms//5000,start+ms,.5,payload)
        db.finalize_market_log(slug,t+300,k,w)
    now=T+975
    before=hashlib.sha256(Path(db.path).read_bytes()).hexdigest()
    report=c.report(db.path,now)
    assert 'записано 4; общих с признаками 3' in report
    assert report.count('2/2 побед')==2 and report.count('открыто 1')==2
    assert 'До начала' in c.report(db.path,T-1)
    full=reportall.collect(db.path,now)
    body=dict(full)['chart5']; at=body.index('\n\n'+c.LABEL)
    assert body[at:]== '\n\n'+report
    assert all(len(s.encode('utf-16-le'))//2<4096 for s in reportall.messages(full,now))
    monkeypatch.setattr(c,'START',now+300)
    assert [(k,body[:at] if k=='chart5' else v) for k,v in full]==reportall.collect(db.path,now)
    assert hashlib.sha256(Path(db.path).read_bytes()).hexdigest()==before
    assert db.state()['paused'] and not db.open_trades()
