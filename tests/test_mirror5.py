import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import adaptive5, config, mirror5 as m
from app.bot import TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings


def window(ts, winner='up', *, up=.58, upsize=40, later=None, stale=False):
    start = ts*1000
    def snap(t, ask, seen):
        return json.dumps({'vol5': ['normal', 'up'], 'up_asks': [[ask, upsize]],
                           'down_asks': [[1.02-ask, 40]], 'fee_schedule': [.05, 1],
                           'book_seen_ms': {'up': start+seen, 'down': start+t}})
    return ('BTC', start, {75000: snap(75000, up, 75000),
                           81000: snap(81000, later or up, 75000 if stale else 81000)},
            winner, ts+310)


def test_opposite_uses_own_ask_fee_and_depth():
    _, s, data, *_ = window(m.START)
    control, e = m.entry(s,data,9)
    assert e is None and control[0] == 'down'
    mirror, e = m.entry(s,data,9,mirror=True)
    assert e is None and mirror[0] == 'up'
    assert mirror[1] == pytest.approx(9/(.60+.05*.60*.40))
    assert mirror[1] != control[1]
    for args, reason in [
        ({'up': .69}, 'цена или глубина противоположной стороны'),
        ({'upsize': 5}, 'цена или глубина противоположной стороны'),
        ({'later': .61}, 'ухудшилась цена противоположной стороны'),
        ({'stale': True}, 'стаканы или комиссия'),
    ]:
        _, s, data, *_ = window(m.START, **args)
        assert m.entry(s,data,9,mirror=True) == (None,reason)


def test_forward_replay_no_lookahead_and_one_position():
    t = m.START
    first = (*window(t)[:-1],t+390)
    rows = [window(t-300), first, window(t+300), window(m.END)]
    def replay(now):
        return adaptive5.replay(rows,now,adaptive=True,dynamic=True,
            start_at=t,end_at=m.END,adaptive_entry=lambda s,w,k:m.entry(s,w,k,mirror=True),
            collect_events=True)
    pending = replay(t+389)
    assert len(pending.events) == 1 and not pending.closed and pending.balance == 291
    final = replay(t+610)
    assert len(final.closed) == 1 and final.closed[0][2] > 0
    assert final.skips['предыдущая позиция не рассчитана'] == 1


def test_telegram_report_read_only(tmp_path, monkeypatch):
    now = m.START+311
    db = DB(tmp_path/'scratch.db',300)
    db.pause(True)
    monkeypatch.setattr(m.vol5,'_windows',lambda *a,**k:[window(m.START)])
    monkeypatch.setattr(config,'TOKEN','123:test-only')
    monkeypatch.setattr('time.time',lambda:now)
    async def simulate():
        ui = TelegramUI(db,Settings(db),Runtime())
        try:
            fn = next(h.callback for h in ui.dp.message.handlers
                      if h.callback.__name__ == 'mirror5_report')
            msg = SimpleNamespace(answer=AsyncMock())
            await fn(msg)
            return msg.answer.await_args.args[0]
        finally:
            await ui.bot.session.close()
    output = asyncio.run(simulate())
    assert 'Контроль: 0/1' in output and 'Зеркало: 1/1' in output
    assert 'оба 1' in output
    assert db.state()['balance'] == 300 and db.state()['paused'] and not db.open_trades()


def test_mirror_audit_preserves_replay_and_reports_exact_window(tmp_path, monkeypatch):
    t = m.START
    rows = [window(t, winner='down', up=.69),
            window(t+300, later=.61),
            window(t+600, upsize=5),
            window(t+900, winner='up'),
            window(t+1200)]
    now = t+1510
    args = dict(adaptive=True, dynamic=True, start_at=t, end_at=m.END,
                adaptive_entry=lambda s,w,k:m.entry(s,w,k,mirror=True),
                collect_events=True)
    records = {}
    original = adaptive5.replay(rows, now, **args)
    inspected = adaptive5.replay(rows, now, **args, audit=records)
    assert original == inspected
    assert records[t*1000] == 'цена или глубина противоположной стороны'
    assert records[(t+300)*1000] == 'ухудшилась цена противоположной стороны'
    assert records[(t+600)*1000] == 'цена или глубина противоположной стороны'
    assert records[(t+900)*1000] is None
    assert records[(t+1200)*1000] is None
    db = DB(tmp_path/'scratch.db',300)
    monkeypatch.setattr(m.vol5,'_windows',lambda *a,**k:rows)
    full = m.report(db.path, now)
    assert '08:00' in full and 'вне 20–70¢' in full
    assert 'рост 3.0¢ > 2¢' in full
    assert 'доступно $' in full
    assert 'З: UP' in full and len(full) < 4000
    selected = m.report(db.path, now, '22.12 08:06')
    assert '22.12 08:05' in selected and 'рост 3.0¢ > 2¢' in selected
    assert '22.12 08:10' not in selected
    assert 'Запись выбранного окна отсутствует' in m.report(db.path, now, '22.12 09:00')
    assert 'Формат:' in m.report(db.path, now, 'oops')
