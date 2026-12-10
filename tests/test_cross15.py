from copy import deepcopy
from datetime import datetime, timezone

import pytest

from app.cross15 import parse, cost


def test_cross15_requires_live_official_threshold_and_exact_expiry_rules():
    end = 1800
    slug = "eth-updown-5m-1500"
    event = {"slug": slug, "eventMetadata": {"priceToBeat": 1500}, "markets": [{
        "slug": slug, "closed": False, "resolutionSource": "https://data.chain.link/streams/eth-usd-twap-60s-streams",
        "description": '60-second time-weighted average price (TWAP) at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to "Down".',
        "endDate": datetime.fromtimestamp(end,timezone.utc).isoformat(),
        "outcomes": '["Down","Up"]', "clobTokenIds": '["1","2"]',
        "feesEnabled": True, "feeSchedule": {"rate": .05, "exponent": 1},
    }]}
    assert parse(event, "ETH", 5, end) == (1500, {"up":"2","down":"1"}, (.05,1))
    assert parse(event, "ETH", 15, end) is None
    for patch in ({"closed":True}, {"endDate":"2026-01-01T00:00:00Z"}, {"description":"different price"}):
        other = deepcopy(event); other["markets"][0].update(patch)
        assert parse(other, "ETH", 5, end) is None
    event["eventMetadata"] = None
    assert parse(event, "ETH", 5, end) is None


def test_cross15_cost_sweeps_depth_and_adds_slippage():
    assert cost({"asks":[(.4, 4), (.5, 5)]}, (0,1)) == pytest.approx(4*.42+5*.52)
    assert cost({"asks":[(.4, 8)]}, (0,1)) is None
