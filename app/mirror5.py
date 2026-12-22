"""Forward PAPER comparison of the old BTC reversal signal and its opposite."""
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from . import adaptive5, reverse5, vol5
from .execution import PAPER_BAND, simulate_buy

START = int(datetime(2026, 12, 22, 8, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400


def entry(start, samples, stake, *, mirror=False):
    if not mirror:
        trade, reason = reverse5.entry(start, samples, stake=stake)
        return ((*trade, 'контроль'), None) if trade else (None, reason)
    pair = vol5.select(sorted(samples))
    if not pair:
        return None, 'нет пары снимков'
    t, u = pair
    try:
        first, second = json.loads(samples[t]), json.loads(samples[u])
        feat = first.get('vol5')
        if not feat:
            return None, 'нет сигнала первой минуты'
        a = vol5._frame(first, start+t)
        b = vol5._frame(second, start+u, start+t+5000)
        fee = first.get('fee_schedule')
        if not a or not b or not fee or fee != second.get('fee_schedule'):
            return None, 'стаканы или комиссия'
        signal = vol5.entries(feat, a, b, fee).get(vol5.RULES[2])
        if signal is None:
            return None, 'разворот не прошёл условия'
        side = 'down' if signal[0] == 'up' else 'up'
        i = 0 if side == 'up' else 2
        if b[i] > a[i] + .020000001:
            return None, 'ухудшилась цена противоположной стороны'
        fills = [simulate_buy([frame[i:i+2]], stake, 0., .02, fee, band=PAPER_BAND)
                 for frame in (a, b)]
        if not all(fills):
            return None, 'цена или глубина противоположной стороны'
        return (side, fills[1]['shares'], start+u, 'зеркало'), None
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        return None, 'некорректный снимок'


def report(path, now):
    lines = [
        'BTC 5m · старый разворот: контроль и зеркало · PAPER',
        '22.12 08:00 – 29.12 08:00 Челябинск · $300 на вариант · 3% · одна позиция.',
        'Единый исходный сигнал; у зеркала свой ask и глубина. Проверка 5–12 с, комиссия, +2¢, предел 70¢.',
    ]
    if now < START:
        return '\n'.join(lines + ['Новые окна ещё не начались.'])
    if now >= START + 13*86400:
        return '\n'.join(lines + ['Исходный журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        rows = [r for r in vol5._windows(db, now, since=START+300,
                                         until=min(END+1, now+301), include_known=True)
                if r[0] == 'BTC']
    lines += [f'Наблюдалось окон BTC: {len(rows)}.',
              'Окна принимаются.' if now < END else 'Новые входы завершены.']
    opened_windows = []
    for label, fn in [
        ('Контроль', entry),
        ('Зеркало', lambda s,w,k: entry(s,w,k,mirror=True)),
    ]:
        r = adaptive5.replay(rows, now, adaptive=True, dynamic=True, start_at=START,
                             end_at=END, adaptive_entry=fn, collect_events=True)
        opened_windows.append({e.start for e in r.events if e.kind == 'open'})
        lines.append(f'{label}: {adaptive5.summary(r.closed)} · свободно ${r.balance:.2f} · '
                     f'открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
        if r.skips:
            lines.append('  Пропуски: '+', '.join(f'{why}: {n}' for why,n in r.skips.most_common(5)))
    c,m = opened_windows
    lines += [f'Окна с входом: оба {len(c&m)}, только контроль {len(c-m)}, только зеркало {len(m-c)}.',
              'Раздельный виртуальный пересчёт, основной счёт и остальные тесты не меняются.']
    return '\n'.join(lines)
