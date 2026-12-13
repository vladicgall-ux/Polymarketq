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


def simulate_buy(asks, stake: float, fee_pct: float, slippage: float, schedule=None, *, band=None):
    """Возвращает dict(entry, shares, fee, break_even) либо None."""
    if band is not None:
        if not (math.isfinite(stake) and stake > 0 and math.isfinite(slippage)
                and slippage >= 0 and (schedule is not None or 0 <= fee_pct < 100)):
            return None
    if schedule is not None or band is not None:
        remaining, shares, cost, fees = stake, 0.0, 0.0, 0.0
        for ask, size in sorted(asks):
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
    shares = (stake - fee) / entry
    return {"entry": entry, "shares": shares, "fee": fee, "break_even": stake / shares}


def settle_pnl(shares: float, stake: float, won: bool) -> float:
    return (shares if won else 0.0) - stake
