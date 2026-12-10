from app.eth15_exit import replay
from app.unified15 import shares

START = 1_800_000_000
FEE = (0.05, 1)


def packet(second, bid=0.60, bid_size=100):
    stamp = (START + second) * 1000
    return {"received_ms": stamp, "books": {
        side: {"stamp_ms": stamp, "asks": [(0.48, 100)], "bids": [(bid, bid_size)]}
        for side in ("up", "down")
    }}


def pair(first, second):
    return {"fee": FEE, "first": first, "after": second}


def run(*later):
    entry = pair(packet(300), packet(305))
    stake = 9
    qty = shares(entry["after"], "down", FEE, stake)
    return replay(START, entry["first"]["received_ms"], "down", stake, qty, -stake, [entry, *later])


def test_exit_requires_fresh_full_size_delayed_bid():
    pnl, signalled, exited = run(pair(packet(420), packet(425)))
    assert pnl > 0.45
    assert signalled and exited
    assert run(pair(packet(420), packet(425, bid_size=1))) == (-9, True, False)
    assert run(pair(packet(420), packet(424))) == (-9, True, False)


def test_failed_exit_can_retry_and_must_be_before_market_end():
    pnl, signalled, exited = run(pair(packet(420), packet(425, bid=0.30)), pair(packet(480), packet(485)))
    assert pnl > 0.45 and signalled and exited
    assert run(pair(packet(895), packet(900))) == (-9, True, False)
    assert run() is None
