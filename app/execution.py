"""Симуляция исполнения (paper): проход по стакану, комиссия, проскальзывание, расчёт P/L."""
from __future__ import annotations

import math

PAPER_BAND = PAPER_MIN, PAPER_MAX = .20, .70


def in_band(ask, cost, band):
    low, high = band
    return (math.isfinite(cost) and max(PAPER_MIN, low)-1e-12 <= ask <= cost
            and cost <= min(PAPER_MAX, high)+1e-12)


def vwap_fill(asks, usd: float):
    """asks: [(price, size)] по возрастанию цены. Возвращает (средняя цена, акций) или None, если глубины мало."""
    remaining, shares, cost = usd, 0.0, 0.0
    for price, size in sorted(asks):
        if price <= 0 or size <= 0:
            continue
        take = min(remaining, price * size)
        shares += take / price
        cost += take
        remaining -= take
        if remaining <= 1e-9:
            break
    if remaining > 1e-6 or shares <= 0:
        return None
    return cost / shares, shares


def fee_per_share(price, schedule):
    rate, exponent = schedule
    return rate * (price * (1 - price)) ** exponent


def valid_fee_schedule(schedule):
    """Reject unavailable/malformed tariff instead of inventing a rebate."""
    try:
        rate, exponent = schedule
        return (type(rate) in (float, int) and type(exponent) in (float, int)
                and math.isfinite(rate) and math.isfinite(exponent)
                and 0 <= rate <= 1 and exponent > 0)
    except (TypeError, ValueError, OverflowError):
        return False


def validated_levels(asks):
    """Aggregated CLOB levels are unique. Never count duplicates as liquidity."""
    try:
        levels = sorted(asks)
        if not levels or any(
                type(p) not in (int, float) or type(q) not in (int, float)
                or not math.isfinite(p) or not math.isfinite(q)
                or not 0 < p < 1 or q <= 0 for p, q in levels):
            return None
        if any(a[0] == b[0] for a, b in zip(levels, levels[1:])):
            return None
        return levels
    except (TypeError, ValueError):
        return None


def simulate_buy(asks, stake: float, fee_pct: float, slippage: float, schedule=None, *, band=None):
    """Возвращает dict(entry, shares, fee, break_even) либо None."""
    if not (math.isfinite(stake) and stake > 0 and math.isfinite(slippage)
            and slippage >= 0 and (valid_fee_schedule(schedule) if schedule is not None
                                  else math.isfinite(fee_pct) and 0 <= fee_pct < 100)):
        return None
    asks = validated_levels(asks)
    if asks is None:
        return None
    if schedule is not None or band is not None:
        remaining, shares, cost, fees = stake, 0.0, 0.0, 0.0
        for ask, size in asks:
            price = ask + slippage
            if not 0 < price < 1 or size <= 0:
                continue
            fee = (fee_per_share(price, schedule) if schedule is not None
                   else price * fee_pct / (100 - fee_pct))
            if band and (not math.isfinite(size) or not in_band(ask, price+fee, band)):
                return None
            quantity = min(size, remaining / (price + fee))
            shares += quantity
            cost += quantity * price
            fees += quantity * fee
            remaining -= quantity * (price + fee)
            if remaining <= 1e-9:
                break
        if shares <= 0 or remaining > 1e-6:
            return None
        return {"entry": cost / shares, "shares": shares, "fee": fees, "break_even": stake / shares}
    fee = stake * fee_pct / 100.0
    fill = vwap_fill(asks, stake - fee)
    if not fill:
        return None
    avg, _ = fill
    entry = avg + slippage
    if not 0 < entry < 1:
        return None
    shares = (stake - fee) / entry
    return {"entry": entry, "shares": shares, "fee": fee, "break_even": stake / shares}


def settle_pnl(shares: float, stake: float, won: bool) -> float:
    return (shares if won else 0.0) - stake
