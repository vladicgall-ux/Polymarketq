import asyncio
import sqlite3
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace
from app import config, fresh5, reportall, report_worker
from app.bot import TelegramUI
from app.db import DB
from app.settings import Settings
from app.runtime import Runtime


def test_isolated_report_exact_read_only(tmp_path):
    db=DB(tmp_path/'journal.db',300);db.pause(True);now=fresh5.START+620
    with sqlite3.connect(db.path) as conn:before=list(conn.iterdump())
    expected=reportall.collect(db.path,now)
    actual=asyncio.run(report_worker.collect_isolated(db.path,now))
    assert actual==expected
    with sqlite3.connect(db.path) as conn:assert list(conn.iterdump())==before
    assert not db.open_trades()


def test_worker_timeout_kills_child(tmp_path):
    class Process:
        returncode=None
        killed=False
        async def communicate(self):await asyncio.sleep(10)
        def kill(self):self.killed=True;self.returncode=-9
        async def wait(self):return self.returncode
    child=Process()
    async def go():
        with patch.object(report_worker,'TIMEOUT',.01),patch.object(asyncio,'create_subprocess_exec',AsyncMock(return_value=child)):
            try:await report_worker.collect_isolated(tmp_path/'db',1)
            except asyncio.TimeoutError:pass
            else:assert False
        assert child.killed
    asyncio.run(go())


def test_failure_report_does_not_retry_or_fabricate(tmp_path,monkeypatch):
    monkeypatch.setattr(config,'TOKEN','123456:test-only')
    db=DB(tmp_path/'journal.db',300);before=db.state()
    async def go():
        ui=TelegramUI(db,Settings(db),Runtime());m=SimpleNamespace(message_id=55,answer=AsyncMock())
        try:
            with patch('app.bot.collect_isolated',AsyncMock(side_effect=RuntimeError('test'))) as worker:
                await ui.report_all(m,bridge=True)
                assert worker.await_count==1 and m.answer.await_count==1
                assert 'недоступен' in m.answer.call_args.args[0]
                assert m.answer.call_args.kwargs['reply_parameters'].message_id==55
            assert not ui._reportall_busy and db.state()==before
        finally:await ui.bot.session.close()
    asyncio.run(go())


def test_rest_failure_backoff_does_not_delay_other_asset(monkeypatch):
    import httpx
    from app.feeds import BinanceCandles
    t=[1000.0]; calls=[]
    class Response:
        status_code=200
        def raise_for_status(self):pass
        def json(self):return []
    class Client:
        async def __aenter__(self):return self
        async def __aexit__(self,*args):pass
        async def get(self,url,params):
            calls.append(params['symbol'])
            if params['symbol']=='BTCUSDT':raise httpx.ReadTimeout('test')
            return Response()
    async def sleep(seconds):
        assert seconds==15
        t[0]+=seconds
        if len(calls)>=3:raise asyncio.CancelledError
    stream=BinanceCandles(proxy60_enabled=True)
    with patch('app.feeds.httpx.AsyncClient',return_value=Client()),patch('app.feeds.time.monotonic',side_effect=lambda:t[0]),patch('app.feeds.time.time',side_effect=lambda:t[0]),patch('app.feeds.asyncio.sleep',side_effect=sleep):
        try:asyncio.run(stream._recover_kline60())
        except asyncio.CancelledError:pass
    assert calls==['BTCUSDT','ETHUSDT','ETHUSDT']
    assert stream.kline60.counts['BTC']['rest_error']==1
