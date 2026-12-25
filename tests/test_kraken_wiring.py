import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from app import config, main
from app.bot import TelegramUI
from app.kraken_shadow import KrakenShadow


def _fresh(observer, ident, stamp, price):
    stamp_s=datetime.fromtimestamp(stamp,timezone.utc).isoformat()
    return observer.ingest({'channel':'trade','type':'update','data':[{'symbol':'BTC/USD','trade_id':ident,'price':price,'timestamp':stamp_s}]},stamp+.01)


def test_source_report_preserves_unknown_proxy_and_compares_only_fresh_spot():
    shadow=KrakenShadow()
    assert _fresh(shadow,1,1000.1,50010)==1
    ui=SimpleNamespace(chainlink_feed=None,twap_feed=None,market_data=None,
                       chainlink_explicitly_disabled=True,kraken_shadow=shadow,
                       binance_spot_stream=SimpleNamespace(last_trade={'BTC':(1000.1,50000)}))
    description=TelegramUI._source5_text(ui,1000.2)
    assert '50010.00 USD' in description and '50000.00' in description and '+2.00 б.п.' in description
    assert '0/60 секунд' in description and 'недостаточно данных' in description
    assert 'не официальный Chainlink TWAP и не вход' in description
    assert 'отключён (PAPER_CHAINLINK_ENABLED=0)' in description
    stale=TelegramUI._source5_text(ui,1004.2)
    assert 'свежей цены нет' in stale and 'нет двух свежих сопоставимых цен' in stale
    ui.kraken_shadow=None
    assert 'независимое наблюдение: выключено' in TelegramUI._source5_text(ui,1004.2)


def test_main_wires_optional_independent_kraken_observer(tmp_path,monkeypatch):
    monkeypatch.setattr(config,'TOKEN','123456:fake-token')
    monkeypatch.setattr(config,'ADMIN_ID',1)
    monkeypatch.setattr(config,'DB_PATH',str(tmp_path/'test.sqlite3'))
    monkeypatch.setenv('PAPER_KRAKEN_SHADOW','1')
    monkeypatch.setenv('PAPER_CHAINLINK_ENABLED','0')
    constructed=[]
    class Shadow:
        def __init__(self): constructed.append(self)
        async def run(self): await asyncio.Event().wait()
        def snapshot(self,now): return {'status':'warming','coverage_seconds':0,'counts':{}}
    monkeypatch.setattr(main,'KrakenShadow',Shadow)
    async def verify(ui):
        assert len(constructed)==1 and ui.kraken_shadow is constructed[0]
        assert ui.binance_spot_stream is not None
        assert ui.chainlink_feed is None and ui.twap_feed is None
        assert ui.research15.spot_tick is not None and ui.research15.chainlink_tick is None
        assert 'Kraken BTC/USD · warming' in ui._source5_text(1000.)
        assert any(t.get_coro().__qualname__.endswith('Shadow.run') for t in asyncio.all_tasks())
    monkeypatch.setattr(TelegramUI,'run',verify)
    asyncio.run(main.main())


def test_journal_shadows_are_optional_and_comparisons_only_frozen_known_market_pairs():
    import json
    from app.research import pack_snapshot
    from app.fresh5 import shadow_coverage
    common=dict(open_price=50000,spot=50001,sigma=.01,source='Binance WS',up_asks=[],down_asks=[],cfg={'fee_pct':0.,'slippage':0.},elapsed=75,acquisition_ms=1,event_ms=1,blocked=False)
    fresh={'source':'kraken_spot_trade_shadow','status':'warming','latest_spot_usd':50002,'proxy_twap60_usd':None,'coverage_seconds':59,'proxy_only':True}
    old=json.loads(pack_snapshot(**common))
    assert 'kraken_shadow' not in old
    a=json.loads(pack_snapshot(**common,kraken_shadow=fresh))
    b=json.loads(pack_snapshot(**(common|{'spot':50003}),kraken_shadow=fresh|{'latest_spot_usd':50004,'proxy_twap60_usd':50000,'coverage_seconds':60}))
    assert a['spot']==old['spot'] and a['kraken_shadow']==fresh
    r=('BTC',0,{75000:json.dumps(a),80000:json.dumps(b)},None,None)
    assert shadow_coverage([(r,(75000,80000))])==(1,1,0,1,1)
    b['source']='Chainlink'
    r=('BTC',0,{75000:json.dumps(a),80000:json.dumps(b)},None,None)
    assert shadow_coverage([(r,(75000,80000))])==(1,1,0,0,0)
    old_r=('BTC',0,{75000:json.dumps(old),80000:json.dumps(b)},None,None)
    assert shadow_coverage([(old_r,(75000,80000)),(r,None)])==(0,0,0,0,0)
