"""Forward-only PAPER test of mirror price deterioration; frozen separate books."""
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3

from . import adaptive5, mirror5, vol5
from . import paper_retirement as retirement

START = int(datetime(2026, 12, 22, 10, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400
MIN_COST = .27
DEPTH_START = int(datetime(2026, 12, 23, 0, 25, tzinfo=vol5.LOCAL).timestamp())


def entry(start, samples, stake, *, relaxed=False):
    return mirror5.entry(start, samples, stake, mirror=True, min_fill_cost=MIN_COST,
                         max_move=None if relaxed else .020000001)


def report(path, now):
    lines = [
        'BTC 5m · зеркальная цена 27–70¢ · отдельный PAPER',
        '22.12 10:00 – 29.12 10:00 Челябинск · $300 на вариант · 3% · одна позиция.',
        'Тот же исходный сигнал и свежие снимки 5–12 с, только лучший ask и его объём, комиссия и +2¢. '
        '27–70¢ — итоговая цена за контракт со всеми расходами.',
        'Вариант без отсечения роста: конечная цена может вырасти более чем на 2¢, '
        'но максимальная цена и прочие проверки не меняются.',
    ]
    if now < START:
        return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now >= START+13*86400:
        return '\n'.join(lines+['Исходный журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        rows = [r for r in vol5._windows(db, now, since=START+300,
                                         until=min(END+1, now+301), include_known=True)
                if r[0] == 'BTC']
    lines += [f'Наблюдалось окон BTC: {len(rows)}.',
              'Окна принимаются.' if now < END else 'Новые входы завершены.']
    opened = []
    results = []
    for label, fn in [
        ('Старое зеркало 20–70¢, рост ≤2¢', lambda s,w,k: mirror5.entry(s,w,k,mirror=True)),
        ('Контроль 27–70¢, рост ≤2¢', entry),
        ('Кандидат 27–70¢, без отсечения роста', lambda s,w,k: entry(s,w,k,relaxed=True)),
    ]:
        r = adaptive5.replay(rows, now, adaptive=True, dynamic=True, start_at=START,
                             end_at=retirement.end_at('mirror5wide',label,END), adaptive_entry=fn, collect_events=True)
        results.append(r)
        opened.append({e.start for e in r.events if e.kind == 'open'})
        lines.append(f'{retirement.label("mirror5wide",label,now)}: {adaptive5.summary(r.closed)} · свободно ${r.balance:.2f} · '
                     f'открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
        if r.skips:
            lines.append('  Пропуски: '+', '.join(f'{why}: {n}' for why,n in r.skips.most_common(5)))
    _, c, m = opened
    lines += [f'27–70¢: оба {len(c&m)}, только с ограничением {len(c-m)}, только без ограничения {len(m-c)}.',
              'Разница включает занятость позиции и размер ставки; общий журнал только для чтения.',
              'Основной счёт, исходная стратегия и предыдущие тесты не изменены. Реальных ордеров нет.']
    lines += depth_lines(rows, now)
    return '\n'.join(lines)


def depth_lines(rows, now):
    lines = ['Отдельный forward-аудит глубины: 23.12 00:25 – 29.12 10:00 Челябинск.',
             'Новые независимые $300 / 3%, одна позиция, дневная защита 6%, 27–70¢ после расходов, без отсечения роста; '
             'тот же сигнал, два снимка, +2¢ и комиссия.']
    if now < DEPTH_START:
        return lines + ['Новые окна аудита ещё не начались.']
    rows = [r for r in rows if DEPTH_START*1000 <= r[1] < END*1000]
    lines.append(f'Наблюдалось новых окон BTC: {len(rows)}.')
    opened = []
    for label, full in [('Лучший уровень', False), ('До 10 записанных уровней', True)]:
        def fn(s, w, k):
            return mirror5.entry(s, w, k, mirror=True, min_fill_cost=MIN_COST,
                                 max_move=None, full_depth=full)
        r = adaptive5.replay(rows, now, adaptive=True, dynamic=True, protected=True, start_at=DEPTH_START,
                             end_at=retirement.end_at('mirror5wide',label,END), adaptive_entry=fn, collect_events=True)
        opened.append({e.start for e in r.events if e.kind == 'open'})
        lines.append(f'{retirement.label("mirror5wide",label,now)}: {adaptive5.summary(r.closed)} · свободно ${r.balance:.2f} · '
                     f'открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
        if r.skips:
            lines.append('  Пропуски: '+', '.join(f'{why}: {n}' for why,n in r.skips.most_common(3)))
    c, m = opened
    lines.append(f'Входы аудита: оба {len(c&m)}, только лучший {len(c-m)}, только 10 уровней {len(m-c)}.')
    return lines
