"""Independent public BTC/USD best-bid/offer midpoint observer (PAPER only).

A 60s proxy requires 60 observed one-second closes from actual BBO updates.
No carry-forward, interpolation, fabricated quote or use as official settlement.
Trade observer remains a separate stream and separate journal field.
"""
from __future__ import annotations

import math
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
        return value
