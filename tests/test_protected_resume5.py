import sqlite3

from app import adaptive5, bounce5, protected_resume5 as p, reportall
from app.db import DB
from test_adaptive5 import row


def test_new_replay_exact_old_rules_and_separate_period():
    start = p.START
    rows = [row(start-300), row(start), row(start+300,'down'),
            row(start+600,shift=.01), row(p.END)]
    now = p.END + 350
    count, result = p.replay(rows, now)
    expected = adaptive5.replay(rows, now, adaptive=True, dynamic=True, protected=True,
                                start_at=start, end_at=p.END, adaptive_entry=bounce5.protected_reverse)
    assert count == 3
    assert result.closed == expected.closed and result.balance == expected.balance
    assert len(result.closed) == 2 and result.closed[0][1] == 9
    assert result.skips['цена ухудшилась на ≥1¢'] == 1
    assert bounce5.END < p.START
    assert not p.enrolled(p.START-300) and p.enrolled(p.START) and not p.enrolled(p.END)


def test_real_journal_preserves_old_and_all_other_reports(tmp_path):
    db = DB(tmp_path/'journal.db', 300)
    db.pause(True)
    for epoch in [bounce5.ROUTE_START, p.START-300, p.START, p.START+300]:
        _, base, samples, winner, known = row(epoch)
        slug=f'btc-updown-5m-{epoch}'
        for elapsed, sample in samples.items():
            db.log_market(slug,'BTC',epoch+300,elapsed//5000,base+elapsed,.5,sample)
        db.finalize_market_log(slug,epoch+300,known,winner)
    now=p.START+550
    before=bounce5.report(db.path,now)
    with sqlite3.connect(db.path) as conn:
        old=list(conn.iterdump())
    assert 'ещё не начались' in p.report(db.path,p.START-1)
    result=dict(reportall.collect(db.path,now))
    assert result['bounce5'] == before + '\n\n' + p.report(db.path, now)
    assert 'Новых окон BTC: 2, общих пар 2' in result['bounce5']
    assert 'Защищённый разворот (повтор): 1/1 побед' in result['bounce5']
    assert 'открыто 1' in result['bounce5']
    with sqlite3.connect(db.path) as conn:
        assert list(conn.iterdump()) == old
    assert db.state()['paused'] and not db.open_trades()
