"""Prospective owner-approved guard for independent PAPER portfolios.

Only actual negative P/L from known, closed positions at/after the fixed
cutover counts. A zero or positive result breaks an untriggered streak. Once
triggered, the pause persists for the rest of the Chelyabinsk calendar day;
a stop clears on the next local day. Untriggered streaks carry across midnight
as in the existing five-loss experiment. No historical position is removed.
"""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import math

LOCAL = timezone(timedelta(hours=5))
START = int(datetime(2026, 12, 27, 20, 30, tzinfo=LOCAL).timestamp())
STAMP = '27.12 20:30 Челябинск'
REASON = 'пауза после 5 убытков подряд'


@dataclass
class LossGuard:
    losses: int = 0
    max_losses: int = 0
    stopped_day: str | None = None
    triggered_at: int | None = None

    @staticmethod
    def day(stamp):
        return datetime.fromtimestamp(stamp/1000, LOCAL).date().isoformat()

    def observe(self, stamp):
        if self.stopped_day is not None and self.day(stamp) > self.stopped_day:
            self.stopped_day = None
            self.triggered_at = None
            self.losses = 0

    def settle(self, stamp, pnl):
        if stamp < START*1000 or not math.isfinite(pnl):
            return
        self.observe(stamp)
        self.losses = self.losses+1 if pnl < 0 else 0
        self.max_losses = max(self.max_losses,self.losses)
        if self.losses >= 5 and self.stopped_day is None:
            self.stopped_day = self.day(stamp)
            self.triggered_at = stamp

    def permits(self, stamp):
        if stamp < START*1000:
            return True
        self.observe(stamp)
        return self.stopped_day is None


def from_closed(rows, stamp):
    """Rows are (known_ms, settled_pnl) in chronological stable order.

    Pending/void rows and unknown future outcomes must not participate.
    Caller selects only closed records and may use a persisted journal after restart.
    """
    guard = LossGuard()
    if stamp < START*1000:
        return guard
    for known,pnl in rows:
        if known is not None and pnl is not None and START*1000 <= known <= stamp:
            guard.settle(known,pnl)
    guard.observe(stamp)
    return guard
