"""Риск-контроль: дневные лимиты и серия убытков."""
from __future__ import annotations

from . import config


def day_start_ts(now: float, offset_hours: int = None) -> int:
    off = config.DAY_UTC_OFFSET if offset_hours is None else offset_hours
    local = int(now) + off * 3600
    return local // 86400 * 86400 - off * 3600


def check(db, cfg: dict, now: float) -> str | None:
    """Возвращает причину блокировки новых входов или None."""
    start = day_start_ts(now)
    if db.count_opened_since(start) >= cfg["max_trades_per_day"]:
        return "достигнут дневной лимит сделок"
    if len(db.open_trades()) >= cfg["max_open_trades"]:
        return "достигнут лимит открытых сделок"
    limit = cfg["daily_loss_limit_pct"]
    if limit > 0:
        realized = db.realized_since(start)
        day_start_equity = db.equity() - realized
        if day_start_equity > 0 and realized <= -limit / 100.0 * day_start_equity:
            return f"дневной стоп: убыток {realized:+.2f}$ ≥ {limit:g}%"
    return None


def loss_streak_hit(db, cfg: dict) -> bool:
    n = cfg["max_loss_streak"]
    if n <= 0:
        return False
    after = int(db.get_setting("_streak_reset") or 0)
    last = db.recent_closed_pnls(n, after)
    return len(last) == n and all(p <= 0 for p in last)
