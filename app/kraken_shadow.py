"""Public Kraken BTC/USD observation for PAPER diagnostics only.

This module has no account, order or settlement functionality. Its proxy is the
mean of 60 *observed* one-second closes, not Chainlink's authoritative TWAP.
Missing seconds are never imputed. Reports are as-of the local receive clock.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import random
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus, WebSocketException

URL = "wss://ws.kraken.com/v2"
SYMBOL = "BTC/USD"
SOURCE = "kraken_spot_trade_shadow"
WINDOW_SECONDS = 60
MAX_BUCKETS = WINDOW_SECONDS + 4
SUBSCRIPTION = {
    "method": "subscribe",
    "params": {"channel": "trade", "symbol": [SYMBOL], "snapshot": False},
    "req_id": 1,
}
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Sample:
    second: int
    source_at: float
    received_at: float
    price: float
    ident: int


def _source_timestamp(raw: Any) -> float:
    if not isinstance(raw, str) or "T" not in raw or len(raw) > 64:
        raise ValueError("invalid RFC3339 source timestamp")
    parsed = datetime.fromisoformat(raw)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("missing timestamp timezone")
    return parsed.timestamp()


class KrakenShadow:
    """Single asyncio-loop observer. Snapshot is synchronous and side-effect free."""

    _subscription = SUBSCRIPTION
    _channel = "trade"

    def __init__(
        self,
        *,
        max_source_age_s: float = 3.0,
        receive_timeout_s: float = 10.0,
        idle_trade_timeout_s: float = 20.0,
    ) -> None:
        for value in (max_source_age_s, receive_timeout_s, idle_trade_timeout_s):
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError("timeouts must be finite and positive")
        self.max_source_age_s = float(max_source_age_s)
        self.receive_timeout_s = float(receive_timeout_s)
        self.idle_trade_timeout_s = float(idle_trade_timeout_s)
        self._buckets: deque[_Sample] = deque(maxlen=MAX_BUCKETS)
        self._last: _Sample | None = None
        self._last_ident: int | None = None
        self._last_source_at: float | None = None
        self._last_received_at: float | None = None
        self._state = "idle"
        self._running = False
        self._generation = 0
        self._counts: Counter[str] = Counter()

    def _clear_window(self) -> None:
        self._buckets.clear()
        self._last = None

    def reset(self, *, status: str = "disconnected") -> None:
        """Invalidate all market data on a connection-generation boundary."""
        self._clear_window()
        self._last_ident = None
        self._last_source_at = None
        self._last_received_at = None
        self._state = status
        self._generation += 1
        self._counts["resets"] += 1

    def ingest(self, message: Any, received_at: float) -> int:
        """Consume one documented trade update, returning accepted tick count.

        Only genuine live updates are accepted. Snapshot/history, heartbeats,
        acknowledgement frames and unrelated instruments cannot establish price
        freshness. IDs need only increase; we do NOT assume contiguous IDs.
        """
        if type(received_at) not in (float, int) or not math.isfinite(received_at):
            self._counts["malformed"] += 1
            return 0
        if not isinstance(message, dict):
            self._counts["malformed"] += 1
            return 0
        if message.get("channel") != "trade":
            return 0
        if message.get("type") == "snapshot":
            self._counts["snapshots_ignored"] += 1
            return 0
        if message.get("type") != "update":
            self._counts["malformed"] += 1
            return 0
        data = message.get("data")
        if not isinstance(data, list) or not data or len(data) > 4096:
            self._counts["malformed"] += 1
            return 0
        accepted = 0
        for trade in data:
            self._counts["ticks_received"] += 1
            if self._ingest_trade(trade, float(received_at)):
                accepted += 1
        return accepted

    def _ingest_trade(self, trade: Any, received_at: float) -> bool:
        try:
            if not isinstance(trade, dict):
                raise TypeError("trade")
            if trade.get("symbol") != SYMBOL:
                if isinstance(trade.get("symbol"), str):
                    self._counts["other_symbol"] += 1
                    return False
                raise ValueError("symbol")
            ident = trade["trade_id"]
            if type(ident) is not int or ident < 0:
                raise ValueError("trade id")
            raw_price = trade["price"]
            if type(raw_price) not in (int, float, str):
                raise ValueError("price type")
            price = float(raw_price)
            stamp = _source_timestamp(trade["timestamp"])
            if not math.isfinite(price) or price <= 0 or not math.isfinite(stamp):
                raise ValueError("nonfinite/nonpositive price or timestamp")
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            self._counts["malformed"] += 1
            return False

        lag = received_at - stamp
        if lag < 0:
            self._counts["future_source"] += 1
            return False
        if lag > self.max_source_age_s:
            self._counts["stale_source"] += 1
            return False
        # A repeated or old ID cannot update a bucket. IDs are monotonic within
        # a connection, but their differences aren't a proof of missed ticks.
        if self._last_ident is not None and ident <= self._last_ident:
            self._counts["duplicates" if ident == self._last_ident else "older_id"] += 1
            return False
        if self._last_source_at is not None and stamp < self._last_source_at:
            self._counts["out_of_order_source"] += 1
            self._clear_window()
            self._state = "warming"
            return False
        if self._last_received_at is not None and received_at < self._last_received_at:
            self._counts["receive_clock_regression"] += 1
            self._clear_window()
            self._state = "warming"
            return False
        if self._last_source_at is not None and stamp - self._last_source_at > self.max_source_age_s:
            self._counts["temporal_gaps"] += 1
            self._clear_window()

        sample = _Sample(math.floor(stamp), stamp, received_at, price, ident)
        if self._buckets and sample.second == self._buckets[-1].second:
            self._buckets[-1] = sample
            self._counts["decimated"] += 1
        else:
            self._buckets.append(sample)
        self._last = sample
        self._last_ident = ident
        self._last_source_at = stamp
        self._last_received_at = received_at
        self._state = "observing"
        self._counts["ticks_accepted"] += 1
        return True

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        """Report a 60-second equal-time close proxy (never authoritative).

        The interval is [floor(now)-60, floor(now)); unfinished current seconds
        aren't included. Every second needs an observed close and all points
        must have been received by now. Future/as-of-clock-regressed queries
        are rejected rather than rewriting the past using newer arrivals.
        """
        if now is None:
            now = time.time()
        if type(now) not in (int, float) or not math.isfinite(now):
            raise ValueError("now must be a finite UTC Unix timestamp")
        now = float(now)
        end = math.floor(now)
        start = end - WINDOW_SECONDS
        last = self._last
        source_age = None if last is None else now - last.source_at
        receive_age = None if last is None else now - last.received_at
        transport_age = None if last is None else last.received_at - last.source_at
        clock_regression = (
            (self._last_received_at is not None and now < self._last_received_at)
            or (last is not None and (source_age < 0 or receive_age < 0))
        )
        observed = {
            sample.second: sample.price
            for sample in self._buckets
            if start <= sample.second < end
            and sample.source_at <= now
            and sample.received_at <= now
        }
        coverage = len(observed)
        status = self._state
        proxy = None
        latest_spot = None
        if clock_regression:
            status = "clock_regression"
        elif status == "observing":
            if last is None:
                status = "warming"
            elif source_age > self.max_source_age_s or receive_age > self.max_source_age_s:
                status = "stale"
            else:
                latest_spot = last.price
                if coverage != WINDOW_SECONDS:
                    status = "warming"
                else:
                    # Avoid overflow from summing many individually finite values.
                    try:
                        proxy = math.fsum(price / WINDOW_SECONDS for price in observed.values())
                    except OverflowError:
                        proxy = None
                    if proxy is None or not math.isfinite(proxy) or proxy <= 0:
                        status = "invalid_proxy"
                        proxy = None
                        latest_spot = None
                    else:
                        status = "ready"
        return {
            "source": SOURCE,
            "symbol": SYMBOL,
            "status": status,
            "generation": self._generation,
            "observed_at": now,
            "source_timestamp": None if last is None or clock_regression else last.source_at,
            "received_at": None if last is None or clock_regression else last.received_at,
            "source_age_s": source_age if not clock_regression and source_age is not None and source_age >= 0 else None,
            "receive_age_s": receive_age if not clock_regression and receive_age is not None and receive_age >= 0 else None,
            "transport_age_s": None if clock_regression else transport_age,
            "window_start_s": start,
            "window_end_s": end,
            "coverage_seconds": coverage,
            "observed_seconds": coverage,
            "missing_seconds": WINDOW_SECONDS - coverage,
            "latest_spot_usd": latest_spot,
            "proxy_twap60_usd": proxy,
            "proxy_only": True,
            "counts": dict(self._counts),
        }

    @staticmethod
    def _retry_after(exc: InvalidStatus) -> float | None:
        if exc.response.status_code != 429:
            return None
        raw = exc.response.headers.get("Retry-After")
        if raw is not None:
            try:
                duration = float(raw)
            except (TypeError, ValueError):
                try:
                    date = parsedate_to_datetime(raw)
                    if date.tzinfo is None:
                        return 60.0
                    duration = date.timestamp() - time.time()
                except (TypeError, ValueError, OverflowError, OSError):
                    return 60.0
            if math.isfinite(duration) and duration >= 0:
                return max(60.0, duration)
        return 60.0

    async def run(self) -> None:
        """Run independently; cancel the task to stop.

        No credentials, account channels, order methods, proxy selection or
        fallback hosts. Authorization/policy rejections end this observer.
        """
        if self._running:
            raise RuntimeError("KrakenShadow already running")
        self._running = True
        delay = 5.0
        try:
            while True:
                self.reset(status="connecting")
                self._counts["connection_attempts"] += 1
                retry_after = None
                had_trade = False
                try:
                    async with connect(
                        URL, open_timeout=8, close_timeout=2,
                        max_queue=8, max_size=512 * 1024, proxy=None,
                        ping_interval=20, ping_timeout=20,
                    ) as ws:
                        self._state = "subscribing"
                        async with asyncio.timeout(self.receive_timeout_s):
                            await ws.send(json.dumps(self._subscription))
                        acked = False
                        loop = asyncio.get_running_loop()
                        last_tick_mono = loop.time()
                        while True:
                            async with asyncio.timeout(self.receive_timeout_s):
                                raw = await ws.recv()
                            received_at = time.time()  # captured before parsing
                            malformed_frame = False
                            try:
                                message = json.loads(raw)
                            except (ValueError, UnicodeDecodeError, TypeError, RecursionError):
                                self._counts["malformed"] += 1
                                message = None
                                malformed_frame = True
                            if isinstance(message, dict) and message.get("method") == "subscribe":
                                if message.get("success") is False:
                                    self._counts["subscription_rejected"] += 1
                                    self.reset(status="subscription_rejected")
                                    return  # do not retry an explicit subscription rejection
                                result = message.get("result")
                                if (
                                    message.get("success") is True
                                    and isinstance(result, dict)
                                    and result.get("channel") == self._channel
                                    and result.get("symbol") == SYMBOL
                                    and (self._channel != "ticker" or result.get("event_trigger") == "bbo")
                                    and message.get("req_id", 1) == 1
                                ):
                                    if not acked:
                                        self._counts["subscriptions_acked"] += 1
                                        self._state = "warming"
                                    acked = True
                            if acked and not malformed_frame and self.ingest(message, received_at):
                                had_trade = True
                                last_tick_mono = loop.time()
                            if loop.time() - last_tick_mono > self.idle_trade_timeout_s:
                                self._counts["idle_trade_timeouts"] += 1
                                raise TimeoutError("no fresh live trade")
                            # Buffered recv may not yield; yield to other bots.
                            await asyncio.sleep(0)
                except InvalidStatus as exc:
                    code = exc.response.status_code
                    self._counts[f"http_{code}"] += 1
                    if code in (401, 403, 451):
                        self.reset(status="blocked")
                        return
                    retry_after = self._retry_after(exc)
                    log.warning("Kraken PAPER shadow connection refused: HTTP %s", code)
                except (OSError, TimeoutError, WebSocketException):
                    self._counts["disconnects"] += 1
                    log.warning("Kraken PAPER shadow connection lost")
                # No old price history survives a disconnect or reconnect.
                self.reset(status="disconnected")
                if had_trade:
                    delay = 5.0
                await asyncio.sleep(max(retry_after or 0.0, delay + random.random()))
                delay = min(delay * 2.0, 60.0)
        finally:
            self._running = False
            if self._state not in ("blocked", "subscription_rejected"):
                self.reset(status="stopped")
