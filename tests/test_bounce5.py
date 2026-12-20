import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import adaptive5, bounce5, config
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_adaptive5 import feature, row


@pytest.mark.parametrize('feat,direction', [
    (feature(z5=0, z15=-2, e5=0, body=1), 'up'),
    (feature(z5=-2, z15=2, e5=0, body=-1), 'down'),
    (feature(z5=-2, z15=2, state='high', body=-1), None),
    (feature(z15=.99, body=-1), None),
    (feature(z15=2, e15=.29, body=-1), None),
    (feature(z15=2, body=-.49), None),
    (feature(z15=2, body=1), None),
    (feature(z15=float('nan'), body=1), None),
    (feature(v=2), None),
    (None, None),
])
def test_bounce_gate(feat, direction):
    assert bounce5.classify(feat)[0] == direction


def test_identical_execution_filters_and_daily_guard():
    feat = feature(z5=0, z15=-2, body=1)
    start = bounce5.START
    for kw, valid in [({}, True), ({'stale': True}, False), ({'price': .69}, False),
                      ({'size': 2}, False), ({'shift': -.01}, False), ({'shift': .03}, False)]:
        _, t, samples, *_ = row(start, feat=feat, **kw)
        assert bool(bounce5.entry(t, samples, 9)[0]) == valid
        assert adaptive5.entry(t, samples, 9)[0] is None
    data = [row(start+i*300, 'down', feat=feat) for i in range(-1,5)]
    opt = dict(adaptive=True, dynamic=True, start_at=start, end_at=bounce5.END,
               adaptive_entry=bounce5.entry)
    plain = adaptive5.replay(data, start+1750, **opt)
    guard = adaptive5.replay(data, start+1750, protected=True, **opt)
    assert len(plain.closed) == 5 and len(guard.closed) == 2 and guard.balance >= 282
    early = adaptive5.replay(data, start+240, **opt)
    assert early.opened and not early.closed


def test_trend_audit_independent_overlaps():
    n, gates, overlaps = bounce5.trend_diagnostics([
        feature(z5=.2, z15=.2, e5=.1), feature(z5=.2), feature(),
        feature(state='high', z5=.2)
    ])
    assert n == 3 and gates == {'сила 5m': 2, 'сила 15m': 1, 'ровность 5m': 1}
    assert overlaps == {0: 1, 1: 1, 3: 1}


def test_handler_reads_real_journal_with_comparison(tmp_path, monkeypatch):
    db = DB(tmp_path/'journal.db', 300)
    db.pause(True)
    start = bounce5.START
    for epoch in [start-300,start,start+300]:
        _, base, samples, *_ = row(epoch, feat=feature(z5=0, z15=-2, body=1))
        slug=f'btc-updown-5m-{epoch}'
        for elapsed, sample in samples.items():
            db.log_market(slug,'BTC',epoch+300,elapsed//5000,base+elapsed,.5,sample)
        db.finalize_market_log(slug,epoch+300,epoch+310,'up')
    before = adaptive5.report(db.path,start+550)
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:start+550)

    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            fn=next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='bounce5_report')
            msg=SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    out = asyncio.run(simulate())
    assert 'общих пар 2' in out and 'Адаптивный v1: 0 закрытий' in out
    assert 'Новый отскок: 1/1' in out and 'открыто 1' in out
    assert db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()
    assert adaptive5.report(db.path,start+550) == before


@pytest.mark.parametrize('feat,direction', [
    (feature(z15=-.99, body=1), 'up'),
    (feature(z15=.99, body=-1), 'down'),
    (feature(z15=0, body=1), None),
    (feature(z15=-.99, e15=.29, body=1), None),
    (feature(z15=-.99, body=.49), None),
    (feature(z15=-.99, body=-1), None),
    (feature(z15=-.99, body=1, state='high'), None),
    (feature(z15=float('nan'), body=1), None),
])
def test_strength_candidate_changes_only_strength(feat, direction):
    assert bounce5.classify(feat)[0] is None
    assert bounce5.classify_without_strength(feat)[0] == direction


def test_strength_candidate_respects_execution_and_new_cutoff():
    start = bounce5.STRENGTH_START
    feat = feature(z15=-.99, body=1)
    for kwargs, expected in [({}, True), ({'stale': True}, False),
                             ({'price': .69}, False), ({'size': 2}, False),
                             ({'shift': -.01}, False), ({'shift': .03}, False)]:
        _, t, samples, *_ = row(start, feat=feat, **kwargs)
        assert bool(bounce5.entry_without_strength(t, samples, 9)[0]) == expected
        assert bounce5.entry(t, samples, 9)[0] is None
    rows = [row(start-300, feat=feat), row(start, feat=feat), row(start+300, feat=feat)]
    before = '\n'.join(bounce5.strength_report(rows, start-1))
    pending = '\n'.join(bounce5.strength_report(rows[:2], start+309))
    after = '\n'.join(bounce5.strength_report(rows, start+550))
    assert 'ещё не начались' in before
    assert 'Общих окон: 1' in pending and '0 закрытий · ROI не измерен · открыто 1' in pending
    assert 'Общих окон: 2' in after
    assert 'Контроль: с порогом силы 15m: 0 закрытий' in after
    assert 'Кандидат: без порога силы 15m: 1/1' in after
    assert 'открыто 1' in after


def test_full_report_strength_section_read_only(tmp_path):
    db = DB(tmp_path/'journal.db', 300)
    db.pause(True)
    start = bounce5.STRENGTH_START
    feat = feature(z15=-.99, body=1)
    for epoch in [start-300,start,start+300]:
        _, base, samples, *_ = row(epoch, feat=feat)
        slug = f'btc-updown-5m-{epoch}'
        for elapsed, sample in samples.items():
            db.log_market(slug,'BTC',epoch+300,elapsed//5000,base+elapsed,.5,sample)
        db.finalize_market_log(slug,epoch+300,epoch+310,'up')
    before = db.state()
    out = bounce5.report(db.path,start+550)
    old, new = out.split('Проверка порога силы 15m')
    assert 'общих пар 3' in old and 'Новый отскок: 0 закрытий' in old
    assert 'Общих окон: 2' in new and 'Кандидат: без порога силы 15m: 1/1' in new
    assert len(out) < 4096
    assert db.state() == before and not db.open_trades()


def test_routed_regimes_and_execution_guards():
    start = bounce5.ROUTE_START
    for feat, mode in [
        (feature(state='calm', z5=0, z15=0), 'тихий рынок: разворот'),
        (feature(), 'тренд'),
        (feature(z5=0, z15=-2, body=1), 'отскок'),
        (feature(state='high'), None),
        (feature(z5=0, z15=0), None),
    ]:
        _, t, samples, *_ = row(start, feat=feat)
        fill, _ = bounce5.routed_entry(t, samples, 9)
        assert (fill[3] if fill else None) == mode
    for fn in (bounce5.protected_reverse, bounce5.routed_entry):
        for kwargs in ({'shift': .01}, {'stale': True}, {'size': 2}):
            _, t, samples, *_ = row(start, feat=feature(state='calm'), **kwargs)
            assert fn(t, samples, 9)[0] is None


def test_route_forward_only_same_day_limit():
    start = bounce5.ROUTE_START
    data = [row(start+i*300, 'down') for i in range(-1,5)]
    assert 'ещё не начались' in bounce5.route_report(data, start-1)[1]
    result = '\n'.join(bounce5.route_report(data, start+1750))
    assert 'Общих окон: 5' in result
    assert result.count('0/2 побед') == 2
    assert 'тренд: 2' in result


def test_route_report_sample_stays_under_telegram_limit(tmp_path):
    db = DB(tmp_path/'journal.db', 300)
    start = bounce5.ROUTE_START
    for i, feat in enumerate([feature(state='calm'), feature(), feature(z5=0, z15=-2),
                              feature(state='high'), feature(z5=0, z15=0)]):
        epoch = start+300*i
        _, base, samples, *_ = row(epoch, feat=feat)
        slug = f'btc-updown-5m-{epoch}'
        for elapsed, sample in samples.items():
            db.log_market(slug,'BTC',epoch+300,elapsed//5000,base+elapsed,.5,sample)
        db.finalize_market_log(slug,epoch+300,epoch+310,'up')
    report = bounce5.report(db.path, start+1750)
    assert 'Адаптивные режимы против защищённого разворота' in report
    assert 'тихий рынок: разворот: 1' in report and len(report) < 4096
