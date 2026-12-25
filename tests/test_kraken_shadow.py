"""Network-free Kraken shadow observer tests."""
import asyncio
import math
from datetime import datetime, timezone

import pytest
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from app import kraken_shadow as ks


BASE = 1_798_210_800.0


def stamp(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def trade(ts, ident, price=95_000, symbol=ks.SYMBOL):
    return {"symbol": symbol, "trade_id": ident, "price": price, "timestamp": stamp(ts)}


def frame(*trades, kind="update"):
    return {"channel": "trade", "type": kind, "data": list(trades)}


def populate(obs, *, count=60, skip=(), id_step=1):
    for i in range(count):
        if i not in skip:
            assert obs.ingest(frame(trade(BASE + i + 0.1, i * id_step, 100 + i)), BASE + i + 0.2) == 1


def test_full_60_completed_seconds_exact_proxy_and_report():
    obs = ks.KrakenShadow()
    populate(obs)
    report = obs.snapshot(BASE + 60.1)
    assert report["status"] == "ready"
    assert report["proxy_only"] is True
    assert report["source"] == "kraken_spot_trade_shadow"
    assert report["symbol"] == "BTC/USD"
    assert report["coverage_seconds"] == report["observed_seconds"] == 60
    assert report["missing_seconds"] == 0
    assert report["window_start_s"] == BASE
    assert report["window_end_s"] == BASE + 60
    assert report["proxy_twap60_usd"] == pytest.approx(129.5)
    assert report["source_age_s"] == pytest.approx(1.0, abs=1e-6)
    assert report["transport_age_s"] == pytest.approx(0.1, abs=1e-6)
    assert report["receive_age_s"] == pytest.approx(0.9, abs=1e-6)
    assert report == obs.snapshot(BASE + 60.1)  # read-only call
    report["counts"]["ticks_accepted"] = 0
    assert obs.snapshot(BASE + 60.1)["counts"]["ticks_accepted"] == 60


def test_one_missing_second_never_imputed():
    obs = ks.KrakenShadow()
    populate(obs, skip=(20,))
    result = obs.snapshot(BASE + 60.1)
    assert result["coverage_seconds"] == 59
    assert result["missing_seconds"] == 1
    assert result["status"] == "warming"
    assert result["proxy_twap60_usd"] is None


def test_current_unfinished_second_excluded_and_decimation():
    obs = ks.KrakenShadow()
    populate(obs)
    obs.ingest(frame(trade(BASE + 59.8, 60, 159.5)), BASE + 59.9)
    obs.ingest(frame(trade(BASE + 60.05, 61, 99999)), BASE + 60.1)
    report = obs.snapshot(BASE + 60.2)
    assert report["status"] == "ready"
    assert report["proxy_twap60_usd"] == pytest.approx(129.5 + 0.5 / 60)
    assert report["counts"]["decimated"] == 1
    assert report["coverage_seconds"] == 60


def test_noncontiguous_ids_are_not_assumed_missing():
    obs = ks.KrakenShadow()
    populate(obs, id_step=3)
    assert obs.snapshot(BASE + 60.1)["status"] == "ready"
    assert obs.snapshot(BASE + 60.1)["counts"].get("temporal_gaps", 0) == 0


def test_duplicate_older_id_and_same_timestamp_higher_id():
    obs = ks.KrakenShadow()
    ts = BASE + 1
    obs.ingest(frame(trade(ts, 3, 100)), ts + 0.1)
    assert obs.ingest(frame(trade(ts, 3, 1000)), ts + 0.2) == 0
    assert obs.ingest(frame(trade(ts, 2, 1000)), ts + 0.2) == 0
    assert obs.ingest(frame(trade(ts, 4, 101)), ts + 0.2) == 1
    report = obs.snapshot(ts + 0.3)
    assert report["counts"]["duplicates"] == 1
    assert report["counts"]["older_id"] == 1
    assert report["counts"]["ticks_accepted"] == 2
    assert report["counts"]["decimated"] == 1


def test_newer_id_with_earlier_source_timestamp_invalidates_coverage():
    obs = ks.KrakenShadow()
    populate(obs)
    assert obs.ingest(frame(trade(BASE + 58.9, 60)), BASE + 59.9) == 0
    report = obs.snapshot(BASE + 60.1)
    assert report["counts"]["out_of_order_source"] == 1
    assert report["source_timestamp"] is None
    assert report["proxy_twap60_usd"] is None
    assert report["coverage_seconds"] == 0
    assert obs.ingest(frame(trade(BASE + 60.2, 61)), BASE + 60.3) == 1


def test_future_stale_and_heartbeat_do_not_refresh_source():
    obs = ks.KrakenShadow()
    populate(obs)
    assert obs.ingest(frame(trade(BASE + 61.1, 60)), BASE + 60.2) == 0
    assert obs.ingest(frame(trade(BASE + 59.2, 61)), BASE + 70) == 0
    obs.ingest({"channel": "heartbeat"}, BASE + 70)
    report = obs.snapshot(BASE + 70.1)
    assert report["status"] == "stale"
    assert report["source_age_s"] > 10
    assert report["proxy_twap60_usd"] is None
    assert report["counts"]["future_source"] == 1
    assert report["counts"]["stale_source"] == 1


def test_gap_and_disconnect_clear_all_coverage():
    obs = ks.KrakenShadow()
    populate(obs)
    assert obs.ingest(frame(trade(BASE + 65.2, 100)), BASE + 65.3) == 1
    report = obs.snapshot(BASE + 66.0)
    assert report["counts"]["temporal_gaps"] == 1
    assert report["coverage_seconds"] == 1
    assert report["proxy_twap60_usd"] is None
    obs.reset(status="disconnected")
    report = obs.snapshot(BASE + 66.0)
    assert report["status"] == "disconnected"
    assert report["source_age_s"] is None
    assert report["coverage_seconds"] == 0
    # Connection generation can begin at a new ID without prior watermark.
    assert obs.ingest(frame(trade(BASE + 66, 1)), BASE + 66.1) == 1


def test_past_asof_after_later_arrival_rejected():
    obs = ks.KrakenShadow()
    populate(obs)
    obs.ingest(frame(trade(BASE + 60.1, 60, 999999)), BASE + 60.2)
    back = obs.snapshot(BASE + 60.15)
    assert back["status"] == "clock_regression"
    assert back["proxy_twap60_usd"] is None
    assert back["receive_age_s"] is None
    assert obs.snapshot(BASE + 60.3)["status"] == "ready"


def test_receive_clock_regression_invalidates_window():
    obs = ks.KrakenShadow()
    populate(obs)
    assert obs.ingest(frame(trade(BASE + 59.15, 60)), BASE + 59.17) == 0
    report = obs.snapshot(BASE + 60.1)
    assert report["counts"]["receive_clock_regression"] == 1
    assert report["coverage_seconds"] == 0
    assert report["proxy_twap60_usd"] is None


@pytest.mark.parametrize("bad", [
    None, [], {}, {"symbol": "BTC/USD", "trade_id": True, "price": 1, "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": "1", "price": 1, "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": 1, "price": math.inf, "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": 1, "price": "nan", "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": 1, "price": -1, "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": 1, "price": True, "timestamp": stamp(BASE)},
    {"symbol": "BTC/USD", "trade_id": 1, "price": 1, "timestamp": "2026-12-25T00:00:00"},
    {"symbol": "BTC/USD", "trade_id": 1, "price": 1, "timestamp": "bad"},
])
def test_malformed_trade_rejected(bad):
    obs = ks.KrakenShadow()
    assert obs.ingest(frame(bad), BASE + 0.1) == 0
    assert obs.snapshot(BASE + 0.1)["counts"]["malformed"] == 1
    assert obs.snapshot(BASE + 0.1)["source_age_s"] is None


def test_snapshot_and_other_symbol_ignored():
    obs = ks.KrakenShadow()
    assert obs.ingest(frame(trade(BASE, 1), kind="snapshot"), BASE + 0.1) == 0
    assert obs.ingest(frame(trade(BASE, 1, symbol="ETH/USD")), BASE + 0.1) == 0
    report = obs.snapshot(BASE + 0.2)
    assert report["counts"]["other_symbol"] == 1
    assert report["counts"]["snapshots_ignored"] == 1
    assert report["proxy_twap60_usd"] is None


def test_bounded_buffer_high_frequency_and_many_seconds():
    obs = ks.KrakenShadow()
    for second in range(240):
        for tick in range(20):
            now = BASE + second + tick / 40
            obs.ingest(frame(trade(now, second * 20 + tick, 100 + second)), now + 0.01)
    assert len(obs._buckets) <= ks.MAX_BUCKETS
    report = obs.snapshot(BASE + 240.0)
    assert report["status"] == "ready"
    assert report["proxy_twap60_usd"] == pytest.approx(100 + (180 + 239) / 2)
    assert report["counts"]["ticks_accepted"] == 4800
    assert report["counts"]["decimated"] == 240 * 19


class _FakeSocket:
    def __init__(self, messages):
        self.messages = list(messages)
        self.sent = []

    async def send(self, value):
        self.sent.append(value)

    async def recv(self):
        if not self.messages:
            raise OSError("test disconnect")
        return self.messages.pop(0)


class _SocketContext:
    def __init__(self, ws):
        self.ws = ws

    async def __aenter__(self):
        return self.ws

    async def __aexit__(self, *_):
        return False


def test_403_stops_no_retries_no_auth_no_proxy(monkeypatch):
    attempted = []

    class Block:
        async def __aenter__(self):
            raise InvalidStatus(Response(403, "Forbidden", Headers()))

        async def __aexit__(self, *_):
            return False

    def fake_connect(uri, **kwargs):
        attempted.append((uri, kwargs))
        return Block()

    monkeypatch.setattr(ks, "connect", fake_connect)
    obs = ks.KrakenShadow()
    asyncio.run(obs.run())
    assert len(attempted) == 1
    assert attempted[0][0] == ks.URL
    assert attempted[0][1]["proxy"] is None
    assert obs.snapshot()["status"] == "blocked"
    assert obs.snapshot()["counts"]["http_403"] == 1
    assert obs.snapshot()["proxy_twap60_usd"] is None


def test_subscription_rejection_stops_and_request_read_only(monkeypatch):
    import json
    ws = _FakeSocket([json.dumps({"method": "subscribe", "success": False, "error": "test rejected"})])
    monkeypatch.setattr(ks, "connect", lambda *_args, **_kwargs: _SocketContext(ws))
    obs = ks.KrakenShadow()
    asyncio.run(obs.run())
    assert obs.snapshot()["status"] == "subscription_rejected"
    assert obs.snapshot()["counts"]["subscription_rejected"] == 1
    assert json.loads(ws.sent[0]) == ks.SUBSCRIPTION
    assert set(ks.SUBSCRIPTION["params"]) == {"channel", "symbol", "snapshot"}
    assert ks.SUBSCRIPTION["params"]["snapshot"] is False


def test_disconnect_and_cancel_during_backoff(monkeypatch):
    import json
    now = datetime.now(timezone.utc).timestamp()
    ack = {"method": "subscribe", "success": True, "result": {"channel": "trade", "symbol": ks.SYMBOL}, "req_id": 1}
    ws = _FakeSocket([json.dumps(ack), json.dumps(frame(trade(now - 0.1, 1, 99)))])
    monkeypatch.setattr(ks, "connect", lambda *_args, **_kwargs: _SocketContext(ws))
    orig_sleep = asyncio.sleep
    delays = []

    async def stop_backoff(delay):
        if delay == 0:
            return await orig_sleep(0)
        delays.append(delay)
        raise asyncio.CancelledError

    monkeypatch.setattr(ks.asyncio, "sleep", stop_backoff)
    obs = ks.KrakenShadow()
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(obs.run())
    result = obs.snapshot()
    assert result["counts"]["ticks_accepted"] == 1
    assert delays[0] >= 5
    assert result["status"] == "stopped"
    assert result["coverage_seconds"] == 0
    assert result["source_age_s"] is None
    assert result["proxy_twap60_usd"] is None


def test_429_retry_after_is_respected():
    headers = Headers([("Retry-After", "123")])
    exc = InvalidStatus(Response(429, "Too Many Requests", headers))
    assert ks.KrakenShadow._retry_after(exc) == 123


def test_fresh_spot_available_without_complete_proxy():
    obs = ks.KrakenShadow()
    populate(obs, skip=(20,))
    result = obs.snapshot(BASE + 60.1)
    assert result["status"] == "warming"
    assert result["coverage_seconds"] == 59
    assert result["latest_spot_usd"] == 159
    assert result["proxy_twap60_usd"] is None
    assert obs.snapshot(BASE + 63)["latest_spot_usd"] is None
    obs.reset()
    assert obs.snapshot(BASE + 63)["latest_spot_usd"] is None


def test_future_unreceived_and_clock_regression_never_publish_spot():
    obs = ks.KrakenShadow()
    assert obs.ingest(frame(trade(BASE + 1, 1, 190)), BASE) == 0
    assert obs.snapshot(BASE + 0.1)["latest_spot_usd"] is None
    assert obs.ingest(frame(trade(BASE + 0.1, 2, 100)), BASE + 0.2) == 1
    assert obs.snapshot(BASE + 0.15)["latest_spot_usd"] is None
    assert obs.snapshot(BASE + 0.3)["latest_spot_usd"] == 100
    # Malformed future tick cannot replace the last valid spot.
    assert obs.ingest(frame(trade(BASE + 1, 3, 900)), BASE + 0.3) == 0
    assert obs.snapshot(BASE + 0.4)["latest_spot_usd"] == 100


def test_http_date_retry_after(monkeypatch):
    from email.utils import format_datetime
    now = datetime.now(timezone.utc).timestamp()
    headers = Headers([("Retry-After", format_datetime(datetime.fromtimestamp(now + 180, timezone.utc), usegmt=True))])
    exc = InvalidStatus(Response(429, "Too Many Requests", headers))
    monkeypatch.setattr(ks.time, "time", lambda: now)
    assert ks.KrakenShadow._retry_after(exc) == pytest.approx(180, abs=1.0)


def test_reconnect_resets_data_before_new_subscription(monkeypatch):
    import json
    obs = ks.KrakenShadow()
    now = datetime.now(timezone.utc).timestamp()
    ack = {"method": "subscribe", "success": True, "result": {"channel": "trade", "symbol": ks.SYMBOL}, "req_id": 1}
    first = _FakeSocket([json.dumps(ack), json.dumps(frame(trade(now - 0.1, 100, 99)))])
    second = _FakeSocket([json.dumps({"method": "subscribe", "success": False})])
    entered = []

    def fake_connect(uri, **kwargs):
        entered.append(uri)
        if len(entered) == 1:
            return _SocketContext(first)
        snapshot = obs.snapshot()
        assert snapshot["status"] == "connecting"
        assert snapshot["coverage_seconds"] == 0
        assert snapshot["latest_spot_usd"] is None
        assert snapshot["source_timestamp"] is None
        return _SocketContext(second)

    orig_sleep = asyncio.sleep

    async def immediate_backoff(delay):
        await orig_sleep(0)
        if delay:
            assert delay >= 5

    monkeypatch.setattr(ks, "connect", fake_connect)
    monkeypatch.setattr(ks.asyncio, "sleep", immediate_backoff)
    asyncio.run(obs.run())
    assert len(entered) == 2
    assert obs.snapshot()["status"] == "subscription_rejected"
    assert obs.snapshot()["counts"]["connection_attempts"] == 2
    assert obs.snapshot()["counts"]["subscriptions_acked"] == 1
