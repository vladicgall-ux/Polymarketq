"""Strategy-independent, offline order rehearsal. No signing or delivery path.

One session models one portfolio and one selected strategy for a bounded replay.
Amounts and reservations are simulated, never credentials or account balances.
"""
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_CEILING
import re
from threading import Lock

from .execution import PAPER_MAX, PAPER_MIN, valid_fee_schedule, validated_levels

DELAY_MS = 5000
MAX_WAIT_MS = 12000
MAX_AGE_MS = 2000
CUSHION = Decimal("0.02")
CENT = Decimal("0.01")


@dataclass(frozen=True)
class Intent:
    strategy: str
    slug: str
    side: str
    token: str
    signal_ms: int
    shares: int
    max_cents: int


@dataclass(frozen=True)
class Book:
    token: str
    ask_ms: int
    bid_ms: int
    asks: tuple
    bids: tuple


@dataclass(frozen=True)
class Snapshot:
    slug: str
    up: Book
    down: Book
    tick: float
    min_shares: float
    fee_schedule: tuple
    tradable: bool


@dataclass(frozen=True)
class Checks:
    # Unknown or missing permissions must never default to pass.
    paused: bool | None = None
    blocked: bool | None = None
    risk_ok: bool | None = None
    checked_ms: int | None = None


@dataclass(frozen=True)
class Preview:
    reason: str
    intent: Intent | None = None
    limit: Decimal | None = None
    reserved_cents: int = 0


def _positive_int(value):
    return type(value) is int and value > 0


def _fresh(stamp, earliest, now):
    return _positive_int(stamp) and earliest <= stamp <= now and now - stamp <= MAX_AGE_MS


def _levels(book, earliest, now, tick):
    if not (_fresh(book.ask_ms, earliest, now) and _fresh(book.bid_ms, earliest, now)):
        return None
    asks, bids = validated_levels(book.asks), validated_levels(book.bids)
    if not asks or not bids or bids[-1][0] >= asks[0][0]:
        return None
    if any(Decimal(str(p)) % tick for p, _ in asks + bids):
        return None
    return asks


def _evaluate(intent, market, checks, now):
    if checks.paused is not False:
        return Preview("pause")
    if checks.blocked is not False:
        return Preview("geoblock" if checks.blocked is True else "geo_unknown")
    if checks.risk_ok is not True:
        return Preview("risk")
    if not _positive_int(now):
        return Preview("timing")
    match = re.fullmatch(r"(?:btc|eth)-updown-(5|15)m-([0-9]{10})", market.slug)
    if not match or intent.slug != market.slug or market.tradable is not True:
        return Preview("market")
    start = int(match[2]) * 1000
    length = int(match[1]) * 60000
    if start % length or not start <= intent.signal_ms <= now < start + length:
        return Preview("window")
    target = intent.signal_ms + DELAY_MS
    if not target <= now <= intent.signal_ms + MAX_WAIT_MS:
        return Preview("timing")
    if not _fresh(checks.checked_ms, target, now):
        return Preview("stale_checks")
    if (intent.side not in ("up", "down") or market.up.token == market.down.token
            or any(not re.fullmatch(r"[1-9][0-9]{0,77}", b.token) for b in (market.up, market.down))
            or intent.token != (market.up if intent.side == "up" else market.down).token):
        return Preview("token")
    if (type(market.tick) not in (int, float) or market.tick not in (.1, .01, .001, .0001)
            or type(market.min_shares) not in (int, float)
            or not 0 < market.min_shares <= intent.shares):
        return Preview("market_rules")
    if (not isinstance(market.fee_schedule, (tuple, list))
            or not valid_fee_schedule(market.fee_schedule) or market.fee_schedule[1] != 1):
        return Preview("fee_unknown")
    tick = Decimal(str(market.tick))
    up, down = (_levels(b, target, now, tick) for b in (market.up, market.down))
    if not up or not down:
        return Preview("book")
    asks = up if intent.side == "up" else down
    remaining = Decimal(intent.shares)
    for price, size in asks:
        if price < PAPER_MIN:
            return Preview("price_floor")
        remaining -= Decimal(str(size))
        if remaining <= 0:
            break
    if remaining > 0:
        return Preview("depth")

    # BUY FOK rehearsal. Reserve at the worst allowed level for every share.
    limit = ((Decimal(str(price)) + CUSHION) / tick).to_integral_value(rounding=ROUND_CEILING) * tick
    if limit > Decimal(str(PAPER_MAX)):
        return Preview("price_cap")
    rate = Decimal(str(market.fee_schedule[0]))
    per_share = limit + rate * limit * (1 - limit)
    if per_share > min(Decimal(str(PAPER_MAX)), CENT * intent.max_cents):
        return Preview("price_cap")
    reserve = int((per_share * intent.shares / CENT).to_integral_value(rounding=ROUND_CEILING))
    return Preview("simulated", intent, limit, reserve)


class PreviewSession:
    """One bounded simulation. No funds released or reusable across restarts."""

    def __init__(self, strategy, *, budget_cents, order_cap_cents):
        if not isinstance(strategy, str) or not strategy.strip():
            raise ValueError("Select exactly one strategy for this simulation")
        if not (_positive_int(budget_cents) and _positive_int(order_cap_cents)):
            raise ValueError("Positive integer simulation limits required")
        self._strategy = strategy
        self._remaining = budget_cents
        self._cap = order_cap_cents
        self._windows = set()
        self._lock = Lock()

    def preview(self, intent: Intent, market: Snapshot, checks: Checks, *, now_ms: int) -> Preview:
        if not isinstance(intent, Intent) or intent.strategy != self._strategy:
            return Preview("strategy")
        if not (isinstance(intent.slug, str) and _positive_int(intent.signal_ms)
                and _positive_int(intent.shares) and _positive_int(intent.max_cents)
                and 20 <= intent.max_cents <= 70):
            return Preview("intent")
        with self._lock:
            if intent.slug in self._windows:
                return Preview("duplicate")
            try:
                result = _evaluate(intent, market, checks, now_ms)
            except (TypeError, ValueError, ArithmeticError, AttributeError, IndexError, KeyError):
                return Preview("invalid_data")
            if result.reason != "simulated":
                return result
            if result.reserved_cents > self._cap:
                return Preview("order_cap")
            if result.reserved_cents > self._remaining:
                return Preview("budget")
            self._remaining -= result.reserved_cents
            self._windows.add(intent.slug)
            return result


def self_check():
    """Fixed synthetic inputs only. No account, external clock or market feed."""
    stamp = 1800000000000
    now = stamp + 81000
    signal = Intent("fixture", "btc-updown-5m-1800000000", "up", "11", stamp + 75000, 5, 70)
    up = Book("11", now, now, ((.50, 8),), ((.49, 8),))
    down = Book("12", now, now, ((.51, 8),), ((.50, 8),))
    market = Snapshot(signal.slug, up, down, .01, 5, (.07, 1), True)
    checks = Checks(False, False, True, now)
    session = PreviewSession("fixture", budget_cents=500, order_cap_cents=300)
    cases = (
        ("геоблокировка", market, replace(checks, blocked=True), "geoblock"),
        ("неизвестный геостатус", market, replace(checks, blocked=None), "geo_unknown"),
        ("пауза", market, replace(checks, paused=True), "pause"),
        ("риск", market, replace(checks, risk_ok=False), "risk"),
        ("старая котировка", replace(market, down=replace(down, bid_ms=now-3000)), checks, "book"),
        ("лимит 70¢", replace(market, up=replace(up, asks=((.68, 8),))), checks, "price_cap"),
        ("нехватка объёма", replace(market, up=replace(up, asks=((.50, 4),))), checks, "depth"),
        ("расчёт заявки", market, checks, "simulated"),
        ("повтор", market, checks, "duplicate"),
    )
    failed = []
    for label, frame, state, expected in cases:
        result = session.preview(signal, frame, state, now_ms=now)
        if result.reason != expected or (expected == "simulated" and result.reserved_cents != 269):
            failed.append(label)
    summary = "Ошибки проверки — " + ", ".join(failed) if failed else f"Пройдено {len(cases)} из {len(cases)} проверок."
    return ("PAPER · самопроверка на искусственных данных\n" + summary +
            "\nСтратегия не подключена. Отправка ордеров отсутствует."
            "\nТекущий геофильтр сервера проверяется через /apicheck.")


if __name__ == "__main__":
    print(self_check())
