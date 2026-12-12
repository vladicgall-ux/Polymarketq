from copy import deepcopy

from app import eth15_chainlink as cl
from app.research15 import Research15


def payload(start, offset=300, after=True):
    stamp = (start + offset) * 1000
    book = lambda ms: {side: {"stamp_ms": ms, "asks": [[.5, 50.]]} for side in ("up", "down")}
    first = {"received_ms": stamp, "books": book(stamp), "chainlink_probe": {
        "opening": [start+1, 2000.], "decision": [start+offset-1, 2002.],
    }}
    second = {"received_ms": stamp+5500, "books": book(stamp+5500)} if after else None
    return {"first": first, "after": second, "fee": [0., 1.]}


def test_sample_rejects_late_or_stale_tick_and_keeps_missing_execution():
    start = cl.START
    p = payload(start, after=False)
    assert cl.sample(start, p)[:2] == ((start+300)*1000, .5)
    assert cl.u.execution(start, p, .9, "up") == (True, None)
    for invalid in ([start+301, 2000.], [start+294, 2000.], [start+299, float("nan")]):
        q = deepcopy(p)
        q["first"]["chainlink_probe"]["decision"] = invalid
        assert cl.sample(start, q) is None
    q = deepcopy(p)
    q["first"]["chainlink_probe"]["opening"][0] = start+3
    assert cl.sample(start, q) is None
    assert cl.sample(start, payload(start, 360)) is None


def test_report_uses_absolute_minute_and_only_known_earlier_outcomes(tmp_path):
    sampler = Research15(tmp_path / "main.sqlite3")
    sampler.setup()
    end = cl.START + 900
    for start in range(cl.START - 51*900, end, 900):
        p = payload(start)
        sampler.save("ETH", start, start//60+5, {"fee": p["fee"], "source": "official"}, p["first"], p["after"])
        known = start+900 if start < cl.START-900 or start == cl.START else cl.START+400
        sampler.update_result("ETH", start, "up", known)
    assert "пригодных" in cl.report(sampler.path, end).lower()
    assert "проверено на общих окнах: 1" in cl.report(sampler.path, end)
    with sampler.connect() as db:
        db.execute("UPDATE markets SET known_ts=? WHERE start=?", (cl.START+300, cl.START-1800))
    assert "проверено на общих окнах: 0" in cl.report(sampler.path, end)


def test_twap_feed_uses_separate_channel_and_exact_start():
    from app.chainlink_feed import ChainlinkFeed

    feed = ChainlinkFeed({}, "test", twap=True)
    spec = feed.subscription()["subscriptions"]
    assert spec == [{"channel":"price.crypto.twap", "filter":{
        "symbol":"ethusd", "provider":"chainlink", "window_seconds":60}}]
    start = cl.TWAP_START

    def send(channel, offset, seconds=60, carried=False):
        feed.ingest({"channel":channel,"payload":{"symbol":"ethusd","source":"chainlink",
            "window_seconds":seconds,"timestamp":(start+offset)*1000,
            "full_accuracy_value":"2000.01","is_carried_forward":carried}})

    send("price.crypto",0)
    send("price.crypto.twap",0,seconds=30)
    send("price.crypto.twap",0,carried=True)
    send("price.crypto.twap",1)
    assert feed.research_snapshot("ETH",start,start+1)["opening"] is None
    send("price.crypto.twap",0)
    send("price.crypto.twap",300)
    assert feed.research_snapshot("ETH",start,start+301) == {
        "opening":(start,2000.01), "decision":(start+300,2000.01)}
    assert feed.research_snapshot("ETH",start,start+306)["decision"] is None


def test_twap_replay_never_uses_spot_or_late_opening():
    start = cl.TWAP_START
    p = payload(start)
    first = p["first"]
    assert cl.sample(start,p,twap=True) is None
    first["chainlink_twap60"] = {"opening":[start+1,2000.],"decision":[start+300,2002.]}
    assert cl.sample(start,p,twap=True) is None
    first["chainlink_twap60"]["opening"][0] = start
    assert cl.sample(start,p,twap=True) is not None
