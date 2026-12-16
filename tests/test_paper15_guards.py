"""Regression cases for forward PAPER decisions. All stores are test-local."""
import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import lag15, research15 as r, unified15 as u
from app.eth15_wallet import Eth15Wallet


START = 900 * 100
META = {"fee": [.05, 1], "source": "test", "closed": False, "official_threshold": 100.}


def frame(t, price=None, depth=100):
    ms = round(t*1000)
    return {
        "received_ms": ms,
        "reference_spot": None if price is None else {
            "ts": t, "price": price, "source": "Binance aggTrade"},
        "books": {side: {"stamp_ms": ms, "asks": [[ask, depth]]}
                  for side, ask in (("up", .40), ("down", .60))},
    }


def setup(tmp_path):
    collector = r.Research15(tmp_path/"unused")
    collector.setup()
    collector.wallet = Eth15Wallet(collector)
    collector.lag_wallet = lag15.Lag15Wallet(collector)
    assert "ROI не измерен" in collector.wallet.toggle(True, now=1)
    return collector


def test_book_uses_only_known_outcomes_without_binance(tmp_path):
    c = setup(tmp_path)
    for n in range(1, 52):
        old = START-900*n
        c.save("ETH", old, 5, META, frame(old+300), None)
        known = START+300 if n == 1 else START+301 if n == 2 else old+900
        c.update_result("ETH", old, "up", known)
    assert c.wallet.prepare("ETH", START, frame(START+300), META["fee"]).reason == "мало истории"
    plan = c.wallet.prepare("ETH", START, frame(START+301), META["fee"])
    assert plan.choice[0] == "up" and plan.market == .4
    assert u.sample(START, [{"first": frame(START+301), "fee": META["fee"]}]) is None


@pytest.mark.parametrize("delay,offset,expected", [
    (.25, 5249, "не выдержана задержка после прогноза"),
    (.25, 5250, "открыто"),
    (2.001, 6000, "прогноз просрочен"),
])
def test_collector_freezes_before_second_request(tmp_path, monkeypatch, delay, offset, expected):
    c = setup(tmp_path)
    t = START+300
    clock = SimpleNamespace(now=t)
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: clock.now))
    c.get_meta = AsyncMock(return_value=META)
    events = []

    async def get_frame(*args):
        if not events:
            events.append("first")
            return frame(t)
        events.append("second")
        second = frame(t+6)
        second["books"]["down"]["stamp_ms"] = t*1000+offset
        return second

    def predict(*args):
        events.append("predict")
        clock.now += delay
        return .8

    c.frame = get_frame
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0.,0.))
    monkeypatch.setattr(u.lr, "predict", predict)
    monkeypatch.setattr(r.asyncio, "sleep", AsyncMock())
    asyncio.run(c.sample(None, "ETH", t))
    assert events == ["first", "predict", "second"]
    with closing(c.wallet.connect()) as db:
        assert db.execute("SELECT reason FROM decisions").fetchone()[0] == expected
        prob, ready, filled = db.execute("SELECT prob,ready_ms,fill_ms FROM forecasts").fetchone()
        assert prob == .8 and ready >= t*1000
        assert filled == ((t+6)*1000 if expected == "открыто" else None)
        assert db.execute("SELECT cash FROM state").fetchone()[0] == (291 if filled else 300)


def test_age_cleanup_preserves_and_recovers_open_positions(tmp_path, monkeypatch):
    c = setup(tmp_path)
    monkeypatch.setattr(u.lr, "fit", lambda data: (0., 0.))
    monkeypatch.setattr(u.lr, "predict", lambda *args: .8)
    a, b = frame(START+300), frame(START+306)
    plan = c.wallet.prepare("ETH", START, a, META["fee"])
    c.save("ETH", START, 5, META, a, b)
    c.wallet.observe(plan, a["received_ms"], a, b, META["fee"])
    c.lag_wallet.toggle(True, START-60)
    # Emulate an older installation where only the BTC fill survived cleanup.
    c.lag_wallet.observe("BTC", START, META, frame(START+540, 99.98),
                         frame(START+600, 100.05), frame(START+606, 100.05))
    now = START+r.KEEP+1
    c.update_result("ETH", START, "down", now-1)
    assert c.pending(now) == [("BTC", START)]
    c.update_result("BTC", START, "up", now)
    c.wallet.settle()
    c.lag_wallet.settle()
    assert c.wallet.open_markets() == c.lag_wallet.open_markets() == []
    assert "Новый алгоритм · побед 0/1 · P/L $-9.00 · ROI -100.0%" in c.wallet.report()
    assert "Закрыто 1 · побед 1" in c.lag_wallet.report(now)
    c.pending(now+1)
    with closing(c.connect()) as db:
        assert db.execute("SELECT COUNT(*) FROM markets").fetchone()[0] == 0


@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("eth_time,winner", [(605, "ETH"), (606, "BTC")])
def test_lag_batch_order(tmp_path, reverse, eth_time, winner):
    c = setup(tmp_path)
    c.lag_wallet.toggle(True, START-60)
    rows = [(asset, START, META, frame(START+540, 100.02), frame(START+600, 99.95),
             frame(START+delay, 99.95)) for asset, delay in (("ETH", eth_time), ("BTC", 606))]
    c.lag_wallet.observe_batch(rows[::-1] if reverse else rows)
    assert c.lag_wallet.open_markets() == [(winner, START)]
    with closing(c.lag_wallet.connect()) as db:
        assert db.execute("SELECT COUNT(*) FROM observations WHERE signal=1").fetchone()[0] == 2


def test_exact_edge_depth_and_price_boundaries():
    p = {"first": frame(START+300), "after": frame(START+306), "fee": META["fee"]}
    assert u.entry(START, p, .45218)[1] is not None
    assert not u.entry(START, p, .452179)[0]
    p["first"] = frame(START+300, depth=1)
    assert "глубины" in u.decide(START, p, .8)[1]
    assert lag15.candidate(START, 100, frame(START+540, 99.98001), frame(START+600, 100.05))[1] is None
    assert lag15.candidate(START, 100, frame(START+540, 99.98), frame(START+600, 100.04999))[1] is None


@pytest.mark.parametrize("failed", [True, False])
def test_rest_attempt_survives_failed_book(tmp_path, monkeypatch, failed):
    c = setup(tmp_path)
    t = START+420
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: t))
    monkeypatch.setattr(r.asyncio, "sleep", AsyncMock())
    c.spot_tick = lambda asset: (t-1.8, 100)
    c.get_meta = AsyncMock(return_value=META)
    c.impulse_spot_backup = AsyncMock(return_value=(
        {"source":"Binance aggTrade","transport":"REST","ts":t,"price":100}, "fresh"))
    c.frame = AsyncMock(side_effect=[TimeoutError()] if failed else [frame(t+.4), frame(t+6)])
    if failed:
        with pytest.raises(TimeoutError):
            asyncio.run(c.sample(None, "ETH", t))
    else:
        asyncio.run(c.sample(None, "ETH", t))
    report = c.report(t+10)
    assert "Запросов REST с новым учётом: 1." in report
    if failed:
        assert "Ошибок первого стакана после запроса REST: 1." in report
    else:
        assert "резерв REST 1" in report


def test_slow_late15_plan_does_not_expire_independent_eth15_plan(tmp_path, monkeypatch):
    c = setup(tmp_path)
    t = START+300
    clock = SimpleNamespace(now=float(t))
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: clock.now))
    c.get_meta = AsyncMock(return_value=META)
    c.frame = AsyncMock(side_effect=[frame(t), frame(t+5.25)])
    sleep = AsyncMock()
    monkeypatch.setattr(r.asyncio, "sleep", sleep)
    monkeypatch.setattr(u.lr, "fit", lambda rows: (0., 0.))

    def predict(*args):
        clock.now = t+.25
        return .8

    def late_prepare(*args):
        clock.now = t+2.25
        return (object(), {}, None)

    observed = []
    c.late = SimpleNamespace(enabled=True, probe=False, timing_collecting=lambda start: False,
                             inputs=lambda *args, **kwargs: (object(), None),
                             prepare=late_prepare, observe=lambda *args: observed.append(args))
    monkeypatch.setattr(u.lr, "predict", predict)
    asyncio.run(c.sample(None, "ETH", t))

    sleep.assert_awaited_once_with(3.)
    assert observed[0][6] == (t+2.25)*1000
    with closing(c.wallet.connect()) as db:
        assert db.execute("SELECT ready_ms, fill_ms FROM forecasts").fetchone() == (
            (t+.25)*1000, (t+5.25)*1000)
        assert db.execute("SELECT cash FROM state").fetchone()[0] == 291
