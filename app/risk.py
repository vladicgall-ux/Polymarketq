"""Риск-контроль: дневные лимиты и серия убытков."""
from __future__ import annotations

import math

from . import config, loss_guard5


def day_start_ts(now: float, offset_hours: int = None) -> int:
    off = config.DAY_UTC_OFFSET if offset_hours is None else offset_hours
    local = int(now) + off * 3600
    return local // 86400 * 86400 - off * 3600


def check(db, cfg: dict, now: float, *, next_stake: float | None = None) -> str | None:
    """Возвращает причину блокировки новых входов или None."""
    start = day_start_ts(now)
    opened = db.open_trades()
    if len(opened) >= cfg["max_open_trades"]:
        return "достигнут лимит открытых сделок"
    limit = cfg["daily_loss_limit_pct"]
    if limit > 0:
        realized = db.realized_since(start)
        day_start_equity = db.equity() - realized
        if day_start_equity > 0 and realized <= -limit / 100.0 * day_start_equity:
            return f"дневной стоп: убыток {realized:+.2f}$ ≥ {limit:g}%"
        if next_stake is not None:
            # Reserve the full worst-case loss from existing open positions
            # plus the proposed stake. This changes neither the configured daily
            # limit nor its existing inferred day-opening equity semantics.
            if not math.isfinite(next_stake) or next_stake <= 0 or day_start_equity <= 0:
                return "дневной стоп: невозможно подтвердить риск"
            worst = realized - sum(t["stake"] for t in opened) - next_stake
            if worst < -limit / 100.0 * day_start_equity - 1e-8:
                return f"дневной стоп: с риском ставки {worst:+.2f}$ превысит {limit:g}%"
    if next_stake is not None and now >= loss_guard5.START and not main_loss_guard(db,now).permits(int(now*1000)):
        return loss_guard5.REASON
    return None


def main_loss_guard(db, now):
    if now < loss_guard5.START:
        return loss_guard5.LossGuard()
    with db._ro() as c:
        rows = c.execute("SELECT closed_ts*1000,pnl FROM trades WHERE status='CLOSED' AND closed_ts>=? AND closed_ts<=? ORDER BY closed_ts,id", (loss_guard5.START, int(now))).fetchall()
    return loss_guard5.from_closed(rows, int(now*1000))


def loss_streak_hit(db, cfg: dict) -> bool:
    n = cfg["max_loss_streak"]
    if n <= 0:
        return False
    after = int(db.get_setting("_streak_reset") or 0)
    last = db.recent_closed_pnls(n, after)
    return len(last) == n and all(p <= 0 for p in last)
