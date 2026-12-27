"""Isolated PAPER replay: session diagnostics, 3% sizing and a fixed protection rule."""
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from . import reverse5, vol5

START = int(datetime(2026, 12, 17, 19, 30, tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2026, 12, 22, 14, tzinfo=vol5.LOCAL).timestamp())  # user ended experiment
NY = ZoneInfo("America/New_York")
SH = ZoneInfo("Asia/Shanghai")
HK = ZoneInfo("Asia/Hong_Kong")
LONDON = ZoneInfo("Europe/London")
SESSIONS = ("До 09:30 NY", "Первый час NY", "Остальная сессия NY", "После 16:00 NY", "Выходные")


def session(stamp_ms):
    dt = datetime.fromtimestamp(stamp_ms / 1000, NY)
    if dt.weekday() >= 5:
        return SESSIONS[4]
    minute = dt.hour * 60 + dt.minute
    # The experiment ends at 09:30 NY on Dec 24, before its scheduled early close.
    return SESSIONS[0 if minute < 570 else 1 if minute < 630 else 2 if minute < 960 else 3]


def venues(stamp_ms):
    """Continuous equity sessions as reference clocks, not BTC exchange hours."""
    def local(zone):
        dt = datetime.fromtimestamp(stamp_ms / 1000, zone)
        return dt, dt.hour * 60 + dt.minute

    sh, a = local(SH)
    hk, b = local(HK)
    uk, c = local(LONDON)
    ny, d = local(NY)
    # This fixed window ends before Christmas and before the Dec 24 NYSE early close.
    sh_open = sh.weekday() < 5 and (570 <= a < 690 or 780 <= a < 897)
    hk_open = hk.weekday() < 5 and (570 <= b < 720 or (
        hk.date().isoformat() != "2026-12-24" and 780 <= b < 960))
    uk_close = 750 if uk.date().isoformat() == "2026-12-24" else 990
    uk_open = uk.weekday() < 5 and 480 <= c < uk_close
    ny_open = ny.weekday() < 5 and 570 <= d < 960
    return sh_open, hk_open, uk_open, ny_open


def regime_for(samples):
    pair = vol5.select(sorted(samples))
    if pair:
        try:
            return decode_snapshot(samples[pair[0]])["vol5"][0]
        except (ValueError, KeyError, TypeError, IndexError):
            pass
    return None


def protection(samples, side):
    """Only already-observed inputs: existing high-vol regime or 1¢ ask deterioration."""
    t, u = vol5.select(sorted(samples))
    first, second = decode_snapshot(samples[t]), decode_snapshot(samples[u])
    if first["vol5"][0] == "high":
        return "высокая волатильность"
    asks = side + "_asks"
    if second[asks][0][0] - first[asks][0][0] >= .01 - 1e-9:
        return "цена ухудшилась на ≥1¢"
    return None


@dataclass(frozen=True)
class Event:
    kind: str
    stamp: int
    start: int
    entered: int
    side: str
    stake: float
    cost: float
    balance: float
    total: float
    pnl: float | None = None

    @property
    def key(self):
        return f"{self.start}:{self.kind}"


def replay(rows, now, *, dynamic=False, protected=False,
           start_at=START, end_at=END, calm_only=False):
    balance = peak = reverse5.BANK
    total = dd = 0.
    opened = None
    events, skips = [], Counter()

    def settle(through):
        nonlocal opened, balance, peak, dd, total
        if opened is None:
            return
        start, stamp, side, stake, shares, winner, known = opened
        if winner not in vol5.SIDES or known is None or known * 1000 > through:
            return
        payout = shares if side == winner else 0.
        pnl = payout - stake
        balance += payout
        total += pnl
        peak = max(peak, balance)
        dd = max(dd, peak - balance)
        events.append(Event("close", known * 1000, start, stamp, side, stake,
                            stake / shares, balance, total, pnl))
        opened = None

    for asset, start, samples, winner, known in rows:
        if asset != "BTC" or not start_at * 1000 <= start < end_at * 1000:
            continue
        pair = vol5.select(sorted(samples))
        if pair is None:
            skips["нет пары снимков"] += 1
            continue
        stamp = start + pair[1]
        if stamp > now * 1000:
            continue
        settle(stamp)
        stake = math.floor(balance * 3 + 1e-9) / 100 if dynamic else reverse5.STAKE
        if not 0 < stake <= balance:
            skips["не хватает виртуального баланса"] += 1
            continue
        trade, reason = reverse5.entry(start, samples, stake=stake)
        if trade is None:
            skips[reason] += 1
            continue
        if opened is not None:
            skips["предыдущая позиция не рассчитана"] += 1
            continue
        if calm_only and regime_for(samples) != "calm":
            skips["не низкая волатильность"] += 1
            continue
        side, shares, _ = trade
        reason = protection(samples, side) if protected else None
        if reason:
            skips[reason] += 1
            continue
        balance -= stake
        opened = start, stamp, side, stake, shares, winner, known
        events.append(Event("open", stamp, start, stamp, side, stake, stake / shares, balance, total))
    settle(now * 1000)
    return events, balance, opened, dd, skips


def rows_for(path, now):
    if not START <= now < START + 13 * 86400:
        return []
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
        return list(vol5._windows(db, now, since=START + 300, until=END + 1, include_known=True))


def _summary(closed):
    pnl = sum(e.pnl for e in closed)
    volume = sum(e.stake for e in closed)
    roi = f" · ROI {pnl / volume:+.2%}" if volume else ""
    return f"{sum(e.pnl > 0 for e in closed)}/{len(closed)} побед · P/L ${pnl:+.2f}{roi}"


def fmt_event(e):
    hh = datetime.fromtimestamp(e.stamp / 1000, vol5.LOCAL).strftime("%d.%m %H:%M:%S")
    direction = "⬆️ UP" if e.side == "up" else "⬇️ DOWN"
    status = "Вход" if e.pnl is None else ("Победа" if e.pnl > 0 else "Убыток")
    result = f" · сделка ${e.pnl:+.2f}" if e.pnl is not None else ""
    return (f"{status} · {hh} Челябинск · {direction}\n"
            f"Ставка ${e.stake:.2f} · цена с расходами {100 * e.cost:.2f}¢{result}\n"
            f"Свободно ${e.balance:.2f} · закрытый итог ${e.total:+.2f}")


def report(path, now):
    lines = ["BTC 5m · сессии и защита · PAPER",
             "17.12 19:30 – 22.12 14:00 Челябинск. По $300 на вариант, одна позиция.",
             "Текущий тест по $9 не меняется. Здесь варианты начинаются с одной новой отсечки."]
    if now < START:
        return "\n".join(lines + ["Новые окна ещё не начались."])
    if now >= START + 13 * 86400:
        return "\n".join(lines + ["Исходный журнал уже может быть очищен."])
    if now >= END:
        lines.append("Завершён по решению пользователя; новые входы запрещены, прежние рассчитываются.")
    rows = rows_for(path, now)
    outputs = {}
    for name, dyn, protect in (("Контроль $9", False, False), ("3% без защиты", True, False),
                               ("3% с защитой", True, True)):
        events, cash, opened, dd, skips = replay(rows, now, dynamic=dyn, protected=protect)
        closed = [e for e in events if e.kind == "close"]
        outputs[name] = events, closed
        lines.append(f"{name}: {_summary(closed)} · свободно ${cash:.2f} · открыто {int(bool(opened))} · просадка ${dd:.2f}")
        if len(closed) > 1:
            lines.append(f"  Без лучшей ${sum(e.pnl for e in closed) - max(e.pnl for e in closed):+.2f}")
        if protect:
            lines.append(f"  Отсечено по волатильности: {skips['высокая волатильность']}; по ухудшению цены: {skips['цена ухудшилась на ≥1¢']}.")
    events, control = outputs["3% без защиты"]
    safe_events, safe = outputs["3% с защитой"]
    chosen = {e.start for e in safe_events if e.kind == "open"}
    no_guard = {e.start for e in events if e.kind == "open"}
    lost = [e for e in control if e.start not in chosen]
    extra = [e for e in safe if e.start not in no_guard]
    lines += [f"Только без защиты: {_summary(lost)}; только с защитой: {_summary(extra)}.",
              "Отличия включают занятость позиции и размер ставки, не только прямые отказы.",
              "3% без защиты · Нью-Йорк по времени входа:"]
    for label in SESSIONS:
        lines.append(f"  {label}: {_summary([e for e in control if session(e.entered) == label])}")
    lines.append("Часы фондовых площадок (группы могут пересекаться):")
    clocks = {e.start: venues(e.entered) for e in control}
    for i, label in enumerate(("Шанхай", "Гонконг", "Лондон", "Нью-Йорк")):
        lines.append(f"  {label}: {_summary([e for e in control if clocks[e.start][i]])}")
    lines.append(f"  Вне всех четырёх: {_summary([e for e in control if not any(clocks[e.start])])}")
    for label, a, b in (("Шанхай/Гонконг + Лондон", (0, 1), 2), ("Лондон + Нью-Йорк", (2,), 3)):
        overlap = [e for e in control if any(clocks[e.start][i] for i in a) and clocks[e.start][b]]
        lines.append(f"  {label}: {_summary(overlap)}")
    regimes = {start: regime_for(samples) for asset, start, samples, *_ in rows if asset == "BTC"}
    lines.append("По волатильности перед входом:")
    for key, label in (("calm", "Низкая"), ("normal", "Обычная"), ("high", "Высокая")):
        lines.append(f"  {label}: {_summary([e for e in control if regimes.get(e.start) == key])}")
    for side in vol5.SIDES:
        lines.append(f"  {side.upper()}: {_summary([e for e in control if e.side == side])}")
    lines += ["Последние события 3% без защиты:", *[fmt_event(e) for e in events[-3:]]] if events else []
    lines.append("Защита: высокая волатильность по текущему индикатору или ухудшение ask ≥1¢. Только журнал; реальных ордеров нет.")
    return "\n".join(lines)
