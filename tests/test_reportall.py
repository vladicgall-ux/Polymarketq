import asyncio
import html
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app import config, reportall, fresh5, protected_resume5, fast_chart5
from app.bot import TelegramUI, COMMANDS
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_combined5 import consistent_row


def test_collect_is_existing_reports_with_same_cutoff_and_no_state_change(tmp_path):
    db = DB(tmp_path/'journal.db', 300)
    db.pause(True)
    for i, asset in enumerate(('BTC', 'ETH')):
        start = fresh5.START + i*300
        _, base, samples, winner, known = consistent_row(start)
        slug = f'{asset.lower()}-updown-5m-{start}'
        for elapsed, payload in samples.items():
            db.log_market(slug, asset, start+300, elapsed//5000, base+elapsed, .5, payload)
        # Journal need not have dense frames in order to produce other reports.
        db.finalize_market_log(slug, start+300, known, winner)
    now = fresh5.START + 700
    with sqlite3.connect(db.path) as conn:
        before = list(conn.iterdump())
    result = reportall.collect(db.path, now)
    assert len(result) == 12
    for (name, body), (expected, module) in zip(result, reportall.REPORTS):
        assert name == expected
        expected_body = module.report(db.path, now)
        if name == "bounce5":
            expected_body += "\n\n" + protected_resume5.report(db.path, now)
        if name == "chart5":
            expected_body += "\n\n" + fast_chart5.report(db.path, now)
        assert body == expected_body
        assert 'Раздел недоступен: ошибка расчёта.' not in body
    with sqlite3.connect(db.path) as conn:
        assert list(conn.iterdump()) == before
    assert db.state()['paused'] and not db.open_trades()


def test_chunking_unicode_and_html():
    original = 'a&<😀>' * 1550 + '\n' + 'last\n'
    parts = reportall.split(original)
    assert ''.join(parts) == original
    out = reportall.messages([('test', original)], fresh5.START)
    assert len(out) > 2 and 'last' in out[-1]
    assert all(len(s.encode('utf-16-le'))//2 < 4096 for s in out)
    assert all('/test' in s for s in out)
    assert '&amp;' in out[0] and '&lt;' in out[0]


def test_error_section_does_not_hide_other_reports(monkeypatch, tmp_path):
    db = DB(tmp_path/'journal.db', 300)
    def fail(*args):
        raise RuntimeError('private exception')
    name, module = reportall.REPORTS[1]
    monkeypatch.setattr(module, 'report', fail)
    result = dict(reportall.collect(db.path, fresh5.START+60))
    assert 'Раздел недоступен' in result[name]
    assert 'private exception' not in result[name]
    assert len(result) == 12 and 'реальные ордера' in result['chart5'].lower()


def test_telegram_handler_one_command_all_sections_and_no_balance_change(tmp_path, monkeypatch):
    db = DB(tmp_path/'journal.db', 300); db.pause(True)
    monkeypatch.setattr(config, 'TOKEN', '123:test-only')
    monkeypatch.setattr('time.time', lambda: fresh5.START+620)
    before = db.state()
    async def simulate():
        ui = TelegramUI(db, Settings(db), Runtime())
        try:
            handler = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__=='reportall_report')
            msg = SimpleNamespace(answer=AsyncMock())
            await handler(msg)
            out = [x.args[0] for x in msg.answer.await_args_list]
            assert all(len(s.encode('utf-16-le'))//2 < 4096 for s in out)
            assert all('/reportall' in s and 'Реальных ордеров нет' in s for s in out)
            assert len(out) >= 11
            for name in [n for n,_ in reportall.REPORTS] + ['source5','latency']:
                assert any(f'/{name} ·' in s for s in out)
            assert not ui._reportall_busy and not ui._thresholds_running
        finally:
            await ui.bot.session.close()
    asyncio.run(simulate())
    assert ('reportall', 'Все активные тесты BTC/ETH PAPER') in COMMANDS
    assert db.state()==before and not db.open_trades()
