"""Настраиваемые параметры. Приоритет: команда /set (БД) > переменная окружения > значение по умолчанию."""
from __future__ import annotations

import math
import os
from dataclasses import dataclass

ALLOWED_ASSETS = ("BTC", "ETH", "SOL", "XRP", "DOGE")


@dataclass(frozen=True)
class Spec:
    kind: str  # int | float | assets
    default: object
    lo: float = 0.0
    hi: float = 0.0
    help: str = ""


SPECS: dict[str, Spec] = {
    "stake_percent": Spec("float", 3.0, 0.1, 100, "доля свободного баланса на сделку, %"),
    "min_stake_usd": Spec("float", 5.0, 0.5, 100000, "минимальная ставка, $ (меньше — пропуск)"),
    "max_open_trades": Spec("int", 1, 1, 4, "одновременно открытых сделок"),
    "max_trades_per_day": Spec("int", 30, 1, 1000, "жёсткий лимит сделок в сутки"),
    "min_edge": Spec("float", 0.06, 0.0, 0.5, "мин. преимущество модели над ценой (доля)"),
    "min_model_probability": Spec("float", 0.55, 0.0, 0.99, "мин. вероятность исхода по модели (0 = выкл)"),
    "model_confidence": Spec("float", 0.8, 0.1, 1.0, "доверие модели (меньше = сильнее сжатие к 50%)"),
    "fee_pct": Spec("float", 1.0, 0.0, 10.0, "комиссия, % от ставки (сверьте с Polymarket)"),
    "slippage": Spec("float", 0.01, 0.0, 0.1, "запас на проскальзывание в цене (0.01 = 1¢)"),
    "spot_deadband_bps": Spec("float", 2.0, 0.0, 100.0, "пропуск около цены открытия без Chainlink, б.п."),
    "early_entry_seconds": Spec("int", 15, 0, 280, "ранний порог для сравнения PAPER, сек"),
    "min_elapsed": Spec("int", 60, 0, 280, "не входить первые N сек окна"),
    "min_seconds_left": Spec("int", 40, 5, 290, "не входить за N сек до конца окна"),
    "min_price": Spec("float", 0.10, 0.01, 0.50, "мин. цена входа"),
    "max_price": Spec("float", 0.90, 0.50, 0.99, "макс. цена входа"),
    "daily_loss_limit_pct": Spec("float", 15.0, 0.0, 100, "стоп на день при убытке, % (0 = выкл)"),
    "max_loss_streak": Spec("int", 5, 0, 50, "авто-пауза после N убытков подряд (0 = выкл)"),
    "assets": Spec("assets", "BTC,ETH", help="активы: BTC,ETH,SOL,XRP,DOGE"),
}


def parse(key: str, raw):
    spec = SPECS.get(key)
    if spec is None:
        raise ValueError(f"неизвестный параметр «{key}»")
    if spec.kind == "assets":
        items = [x.strip().upper() for x in str(raw).replace(";", ",").replace(" ", ",").split(",") if x.strip()]
        out: list[str] = []
        for x in items:
            if x not in ALLOWED_ASSETS:
                raise ValueError(f"актив {x} не поддерживается ({', '.join(ALLOWED_ASSETS)})")
            if x not in out:
                out.append(x)
        if not out:
            raise ValueError("укажите хотя бы один актив")
        return ",".join(out)
    try:
        num = float(str(raw).strip().replace(",", "."))
    except ValueError:
        raise ValueError("нужно число") from None
    if not math.isfinite(num):
        raise ValueError("нужно конечное число")
    if spec.kind == "int":
        if not float(num).is_integer():
            raise ValueError("нужно целое число")
        num = int(num)
    if not spec.lo <= num <= spec.hi:
        raise ValueError(f"допустимый диапазон: {spec.lo:g} … {spec.hi:g}")
    return num


class Settings:
    def __init__(self, db):
        self.db = db

    def all(self) -> dict:
        stored = self.db.all_settings()
        out = {}
        for key, spec in SPECS.items():
            raw = stored.get(key)
            if raw in (None, ""):
                raw = os.getenv(key.upper())
            try:
                out[key] = parse(key, raw) if raw not in (None, "") else spec.default
            except ValueError:
                out[key] = spec.default
        return out

    def get(self, key):
        return self.all()[key]

    def set(self, key: str, raw):
        value = parse(key, raw)
        cur = self.all()
        if key == "min_price" and value >= cur["max_price"]:
            raise ValueError("min_price должен быть меньше max_price")
        if key == "max_price" and value <= cur["min_price"]:
            raise ValueError("max_price должен быть больше min_price")
        self.db.put_setting(key, str(value))
        return value
