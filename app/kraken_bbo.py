"""Independent public BTC/USD best-bid/offer midpoint observer (PAPER only).

A 60s proxy requires 60 observed one-second closes from actual BBO updates.
No carry-forward, interpolation, fabricated quote or use as official settlement.
Trade observer remains a separate stream and separate journal field.
"""
from __future__ import annotations

import math
from collections import deque
from typing import Any

from .kraken_shadow import KrakenShadow, SYMBOL

SOURCE = "kraken_spot_bbo_mid_shadow"
SUBSCRIPTION = {
    "method": "subscribe",
    "params": {"channel": "ticker", "symbol": [SYMBOL],
               "event_trigger": "bbo", "snapshot": False},
    "req_id": 1,
}


class KrakenBBOShadow(KrakenShadow):
    _subscription = SUBSCRIPTION
    _channel = "ticker"

    def __init__(self, **kwargs):
        # A separate receive-clock quote-state metric. The strict 60 observed
        # closes above remain unchanged; no artificial ticks are added.
        self._states = deque(maxlen=16384)
        super().__init__(**kwargs)

    def _clear_window(self):
        super()._clear_window()
        self._states.clear()

    def _ingest_trade(self, trade, received_at):
        accepted = super()._ingest_trade(trade, received_at)
        if accepted:
            sample = self._last
            # Keep genuine accepted samples, with the time they were observable.
            if self._states and sample.received_at == self._states[-1].received_at:
                self._states[-1] = sample
            else:
                self._states.append(sample)
            cutoff = sample.received_at - 64.
            while len(self._states) > 1 and self._states[1].received_at < cutoff:
                self._states.popleft()
        return accepted

    def _quote_state60(self, now, status):
        # Kraken documents BBO updates only when best prices change. Between
        # real events, a quoted state is a time-weighted *hypothesis*, not a
        # new observation. Cap each state's age from its exchange timestamp at
        # 3 seconds (the existing max_source_age). A gap invalidates coverage.
        # Integrate only receive-time intervals, never future arrivals.
        end = math.floor(now)
        start = end - 60
        if status in ("clock_regression", "disconnected", "stale", "idle", "invalid_proxy"):
            return 0., None
        samples = [v for v in self._states if v.received_at <= now and v.received_at <= end]
        covered = 0.
        weighted = []
        for i, sample in enumerate(samples):
            left = max(start, sample.received_at)
            right = min(end, sample.source_at+min(3.,self.max_source_age_s),
                        samples[i+1].received_at if i+1 < len(samples) else end)
            if right > left:
                elapsed = right-left
                covered += elapsed
                weighted.append(sample.price*(elapsed/60.))
        if not math.isclose(covered, 60., abs_tol=1e-7, rel_tol=0.):
            return min(60., max(0., covered)), None
        try: proxy = math.fsum(weighted)
        except OverflowError: proxy = None
        if proxy is None or not math.isfinite(proxy) or proxy <= 0:
            return min(60., covered), None
        return 60., proxy

    def ingest(self, message: Any, received_at: float) -> int:
        # Only actual ticker updates; acknowledgements, snapshots and heartbeats
        # never count as observations. There is no exchange trade ID on BBO.
        if type(received_at) not in (int, float) or not math.isfinite(received_at):
            self._counts["malformed"] += 1
            return 0
        if not isinstance(message, dict):
            self._counts["malformed"] += 1
            return 0
        if message.get("channel") != self._channel:
            return 0
        if message.get("type") == "snapshot":
            self._counts["snapshots_ignored"] += 1
            return 0
        data = message.get("data")
        if message.get("type") != "update" or not isinstance(data, list) or not 0 < len(data) <= 4096:
            self._counts["malformed"] += 1
            return 0
        accepted = 0
        for item in data:
            self._counts["ticks_received"] += 1
            try:
                if not isinstance(item, dict):
                    raise ValueError("quote")
                if item.get("symbol") != SYMBOL:
                    if isinstance(item.get("symbol"), str):
                        self._counts["other_symbol"] += 1
                        continue
                    raise ValueError("symbol")
                if any(type(item[k]) not in (int, float, str) for k in ("bid", "ask")):
                    raise ValueError("quote type")
                bid, ask = float(item["bid"]), float(item["ask"])
                if not (math.isfinite(bid) and math.isfinite(ask) and 0 < bid <= ask):
                    raise ValueError("crossed/invalid book")
                price = bid / 2 + ask / 2
                # A local monotone ordinal is not an exchange sequence or proof
                # of continuity. Parent validation still checks source/receive
                # times, strict freshness, temporal gaps and reconnect resets.
                ident = 1 if self._last_ident is None else self._last_ident + 1
                accepted += int(self._ingest_trade({
                    "symbol": SYMBOL, "trade_id": ident, "price": price,
                    "timestamp": item["timestamp"],
                }, float(received_at)))
            except (KeyError, ValueError, TypeError, OverflowError):
                self._counts["malformed"] += 1
        return accepted

    def snapshot(self, now=None):
        value = super().snapshot(now)
        value["source"] = SOURCE
        value["price_kind"] = "best_bid_offer_midpoint"
        seconds, state = self._quote_state60(value["observed_at"], value["status"])
        value["state_coverage_s"] = seconds
        value["state_twap60_usd"] = state
        value["state_method"] = "receive_clock_bbo_state_max_age_3s"
        return value
