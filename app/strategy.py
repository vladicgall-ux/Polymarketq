"""Вероятностная модель «Up/Down за 5 минут» + адаптивные фильтры.

Идея: рынок разрешается в Up, если цена в конце окна >= цене в начале окна (оракул Chainlink).
Зная текущий сдвиг цены от открытия окна, волатильность и оставшееся время, оцениваем
вероятность Up как P(N(0,1) < d / (σ·√T)) (броуновское движение без дрейфа), затем сжимаем
к 50% коэффициентом model_confidence (защита от хвостов и расхождения Binance ↔ Chainlink).
Сделка — только если вероятность выше цены входа (с учётом комиссии и проскальзывания) на min_edge.

Это НЕ доказанное преимущество: модель нужно проверить на /calibration до любых реальных денег.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from .execution import fee_per_share, valid_fee_schedule
from .price_math import closed_log_returns

REGIME_RU = {"volatile": "волатильный", "trending": "трендовый", "calm": "спокойный",
             "insufficient_data": "мало данных"}


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def prob_up(open_price: float, price: float, sigma_sec: float, left: float, confidence: float = 1.0) -> float:
    if not all(math.isfinite(x) for x in (open_price,price,sigma_sec,left,confidence)):
        return math.nan
    if open_price <= 0 or price <= 0:
        return 0.5
    if left <= 0 or sigma_sec <= 0:
        p = 1.0 if price >= open_price else 0.0
    else:
        z = math.log(price / open_price) / (sigma_sec * math.sqrt(left))
        p = norm_cdf(z)
    p = 0.5 + (p - 0.5) * confidence
    return min(max(p, 0.01), 0.99)


def side_edge(p: float, ask: float, fee: float, slippage: float) -> float:
    """Преимущество = вероятность − безубыточная цена (с учётом комиссии и проскальзывания)."""
    return p - (ask + slippage) / (1.0 - fee)


def _rms(x):
    return math.sqrt(sum(v * v for v in x) / len(x))


def classify(closes: list[float]) -> str:
    # The current close is never cached. Every update re-evaluates it, while
    # the exact immutable prefix can share log returns with sigma_per_sec.
    r = closed_log_returns(tuple(closes[:-1]))
    if len(closes) >= 2 and closes[-2] > 0 and closes[-1] > 0:
        r = (*r, math.log(closes[-1] / closes[-2]))
    if len(r) < 11:
        return "insufficient_data"
    short, long_ = _rms(r[-5:]), _rms(r)
    if long_ > 0 and short > 1.8 * long_:
        return "volatile"
    if long_ > 0 and abs(sum(r[-10:])) > 2.5 * long_ * math.sqrt(10):
        return "trending"
    return "calm"


@dataclass(frozen=True)
class Snapshot:
    asset: str
    slug: str
    p_up: float
    elapsed: float
    left: float
    regime: str
    up_label: str
    up_token: str
    up_ask: float | None
    dn_label: str
    dn_token: str
    dn_ask: float | None


@dataclass(frozen=True)
class Decision:
    action: str  # BUY | SKIP
    reason: str = ""
    side: str = ""
    token: str = ""
    ask: float = 0.0
    p: float = 0.0
    edge: float = 0.0
    need: float = 0.0
    regime: str = ""


class AdaptiveStrategy:
    def prob_up(self, open_price, price, sigma_sec, left, confidence):
        return prob_up(open_price, price, sigma_sec, left, confidence)

    def evaluate(self, s: Snapshot, cfg: dict) -> Decision:
        if (not all(math.isfinite(x) for x in (s.p_up,s.elapsed,s.left))
                or not 0 <= s.p_up <= 1):
            return Decision("SKIP", "некорректная вероятность или время", regime=s.regime)
        schedule = cfg.get("fee_schedule")
        if schedule is not None and not valid_fee_schedule(schedule):
            return Decision("SKIP", "некорректная комиссия", regime=s.regime)
        if s.regime == "insufficient_data":
            return Decision("SKIP", "мало данных для оценки волатильности", regime=s.regime)
        if s.elapsed < cfg["min_elapsed"]:
            return Decision("SKIP", "ранняя фаза окна", regime=s.regime)
        if s.left < cfg["min_seconds_left"]:
            return Decision("SKIP", "слишком мало времени до конца", regime=s.regime)
        need = cfg["min_edge"] + (0.02 if s.regime == "volatile" else 0.0)
        fee = cfg["fee_pct"] / 100.0
        best = None
        minimum_probability = cfg.get("min_model_probability", 0.55)
        priced = False
        for label, token, p, ask in ((s.up_label, s.up_token, s.p_up, s.up_ask),
                                      (s.dn_label, s.dn_token, 1.0 - s.p_up, s.dn_ask)):
            if ask is None or not cfg["min_price"] <= ask <= cfg["max_price"]:
                continue
            priced = True
            if p < minimum_probability:
                continue
            price = ask + cfg["slippage"]
            if price >= 1:
                continue
            schedule = cfg.get("fee_schedule")
            e = (p - price - fee_per_share(price, schedule) if schedule is not None
                 else side_edge(p, ask, fee, cfg["slippage"]))
            if best is None or e > best.edge:
                best = Decision("BUY", "", label, token, ask, p, e, need, s.regime)
        if best is None:
            reason = (f"вероятность модели ниже {minimum_probability:.0%}" if priced
                      else "нет цены в допустимом диапазоне")
            return Decision("SKIP", reason, regime=s.regime)
        if best.edge < need:
            return Decision("SKIP", f"edge {best.edge:+.1%} < порога {need:.1%}", best.side, best.token,
                            best.ask, best.p, best.edge, need, s.regime)
        return best
