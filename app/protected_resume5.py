"""Independent forward-only repeat of the original /bounce5 protected reversal.

Do not reopen the expired period, alter its results or backfill the gap.
The exact original entry function, common-window gate and risk limits are reused.
"""
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3

from . import adaptive5, bounce5, paper_retirement, vol5

START = int(datetime(2026, 12, 26, 21, 0, tzinfo=vol5.LOCAL).timestamp())
END = START + 48 * 3600


def enrolled(epoch):
    return START <= epoch < END


def rows_for(path, now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        return [r for r in vol5._windows(db, now, since=START+300, until=min(END+301, now+301), include_known=True)
                if r[0] == 'BTC' and enrolled(r[1]//1000)]


def replay(rows, now, audit=None):
    common = [r for r in rows if r[0] == 'BTC' and enrolled(r[1]//1000)
              and bounce5.feature_for(r[2], r[1], now) is not None]
    return len(common), adaptive5.replay(common, now, adaptive=True, dynamic=True, protected=True,
                                        start_at=START, end_at=END, adaptive_entry=bounce5.protected_reverse,
                                        audit=audit)


def report(path, now):
    lines = ['BTC 5m · Защищённый разворот — повтор PAPER',
             '26.12 21:00 – 28.12 21:00 Челябинск. Новый независимый $300, ставка 3%, одна позиция, дневная защита 6%.',
             'Те же сигнал/стакан/комиссия и +2¢, защита ухудшения ≥1¢ и высокой волатильности. Исторический /bounce5 до 26.12 12:00 не изменяется.']
    if now < START:
        return '\n'.join(lines + ['Новые окна ещё не начались.'])
    if now >= START+13*86400:
        return '\n'.join(lines + ['Журнал мог быть очищен.'])
    rows = rows_for(path, now)
    audit = {}
    common, r = replay(rows, now, audit=audit)
    lines += [f'Новых окон BTC: {len(rows)}, общих пар {common}.',
              'Новые входы завершены.' if now >= END else 'Принимаются новые окна.',
              f'Защищённый разворот (повтор): {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
              paper_retirement.recent(audit, now),
              'Только чтение журнала; виртуальный портфель. Реальных ордеров нет.']
    return '\n'.join(lines)
