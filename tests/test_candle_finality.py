import asyncio

import httpx
import pytest

from app import feeds


def ws(minute, timestamp, price, final=False):
    return {"data": {"s": "BTCUSDT", "E": int(timestamp*1000), "k": {
        "i": "1m", "t": minute*1000, "o": "100", "c": str(price), "x": final,
    }}}


@pytest.mark.parametrize("requested,next_bar,completed", [
    (899.9, False, False), (899.9, True, True), (900.0, False, True),
])
def test_rest_tail_only_promoted_when_completion_is_known(monkeypatch, requested, next_bar, completed):
    clock = [requested]
    monkeypatch.setattr(feeds.time, "time", lambda: clock[0])
    rows = [[t*1000, "100", "110", "90", "101"] for t in range(120, 900, 60)]
    if next_bar:
        rows.append([900000, "100", "110", "90", "100"])

    def respond(_):
        clock[0] = 900.1
        return httpx.Response(200, json=rows)

    async def run():
        stream = feeds.BinanceCandles()
        stream.ingest(ws(900, 900.1, 105))
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            feed = feeds.PriceFeed(client, stream=stream)
            for _ in range(2):  # Immediate merge and subsequent cache read.
                data = await feed.klines("BTC")
                assert (840 in {c["t"] for c in data}) is completed
                if completed:
                    assert data[-1]["c"] == 105

    asyncio.run(run())


def test_final_ws_survives_later_nonfinal_and_older_final_can_win(monkeypatch):
    monkeypatch.setattr(feeds.time, "time", lambda: 901)
    stream = feeds.BinanceCandles()
    stream.ingest(ws(840, 900.5, 101))
    stream.ingest(ws(840, 900.4, 102, True))
    stream.ingest(ws(840, 900.6, 90))
    stream.ingest(ws(840, 900.7, 91, True))
    stream.ingest(ws(900, 900.8, 103))
    assert [c["c"] for c in stream.merge("BTC", [], 901)] == [102, 103]
    assert stream._late_closes["BTC"][840] == (901, 102)
