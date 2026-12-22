"""Forward-only comparison of one low-volatility gate, on a read-only journal."""
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3

from . import reverse5_sessions as sessions, vol5

START = int(datetime(2026, 12, 21, 14, tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2026, 12, 22, 14, tzinfo=vol5.LOCAL).timestamp())  # user ended experiment
TITLE = (
    "BTC 5m · защита и низкая волатильность · PAPER\n"
    "21.12 14:00 – 22.12 14:00 Челябинск, только новые окна.\n"
    "Два независимых счёта по $300, ставка 3%, одна позиция. "
    "Одинаковые комиссия, +2¢, 5–12 с, лимит 70¢ и защита. "
    "Единственное отличие: кандидат допускает только calm (отношение ≤0,8)."
)


def report(path, now):
    if now < START:
        return TITLE + "\nПроверочные окна ещё не начались."
    if now >= START + 13 * 86400:
        return TITLE + "\nЖурнал мог быть очищен; итоги недоступны."
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
        rows = [r for r in vol5._windows(db, now, since=START+300,
                                         until=min(END+300, now+301), include_known=True)
                if r[0] == "BTC"]
    valid = sum(vol5.select(sorted(r[2])) is not None for r in rows)
    state = "Новые окна принимаются." if now < END else "Приём новых окон завершён."
    lines = [TITLE, f"Зафиксировано окон: {len(rows)} · с парой снимков: {valid}. {state}"]
    for label, calm_only in (("Защита: контроль", False), ("Защита + только calm", True)):
        events, balance, opened, dd, skips = sessions.replay(
            rows, now, dynamic=True, protected=True, start_at=START, end_at=END,
            calm_only=calm_only)
        closed = [e for e in events if e.kind == "close"]
        lines.append(f"{label}: {sessions._summary(closed)} · открыто {int(opened is not None)}"
                     f" · свободно ${balance:.2f} · просадка по закрытым ${dd:.2f}")
        if closed:
            pnls = [e.pnl for e in closed]
            best = max(pnls)
            rest = sum(pnls) - max(best, 0)
            lines.append(f"  Без лучшей прибыльной ${rest:+.2f}")
        if calm_only:
            lines.append(f"  Пропущено по новому фильтру: {skips['не низкая волатильность']}.")
    lines.append("Расчёт по журналу: реальные ордера, счета, пауза и прежние правила не меняются.")
    return "\n".join(lines)
