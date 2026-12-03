"""Симуляция исполнения (paper): проход по стакану, комиссия, проскальзывание, расчёт P/L."""
from __future__ import annotations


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


def simulate_buy(asks, stake: float, fee_pct: float, slippage: float):
    """Возвращает dict(entry, shares, fee, break_even) либо None."""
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
