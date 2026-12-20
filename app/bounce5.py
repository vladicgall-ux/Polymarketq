"""Forward-only BTC PAPER comparison on the existing v1 journal."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json

from pathlib import Path
import sqlite3

from . import adaptive5 as v1, vol5

START = int(datetime(2026, 12, 20, tzinfo=vol5.LOCAL).timestamp())
END = v1.END
STRENGTH_START = int(datetime(2026, 12, 20, 12, tzinfo=vol5.LOCAL).timestamp())


def classify(feat, *, require_strength=True):
    # Reuse v1 validation and high-volatility rejection, not its trend decision.
    _, reason = v1.classify(feat)
    if reason in ('нет новых признаков', 'некорректные признаки',
                  'защита высокой волатильности'):
        return None, reason
    z15, e15, body = (feat[k] for k in ('z15', 'e15', 'body'))
    if (require_strength and abs(z15) < 1) or e15 < .30:
        return None, 'нет выраженного движения за 15 минут'
    if abs(body) < .5:
        return None, 'слабая первая минута'
    if body*z15 >= 0:
        return None, 'первая минута не против движения'
    return ('up' if body > 0 else 'down'), 'отскок'


def entry(start, samples, stake):
    return v1.entry(start, samples, stake, classifier=classify)


def classify_without_strength(feat):
    return classify(feat, require_strength=False)


def entry_without_strength(start, samples, stake):
    return v1.entry(start, samples, stake, classifier=classify_without_strength)


def strength_report(common, now):
    title = ('Проверка порога силы 15m · PAPER · с 20.12 12:00 Челябинск. '
             'Одинаковые окна, расходы и дневная защита 6%.')
    if now < STRENGTH_START:
        return [title, 'Новые окна сравнения ещё не начались.']
    windows = [r for r in common if STRENGTH_START*1000 <= r[1] < END*1000]
    lines = [title, f'Общих окон: {len(windows)}.']
    for label, fn in [
        ('Контроль: с порогом силы 15m', entry),
        ('Кандидат: без порога силы 15m', entry_without_strength),
    ]:
        r = v1.replay(windows, now, adaptive=True, dynamic=True, protected=True,
                      start_at=STRENGTH_START, end_at=END, adaptive_entry=fn)
        lines.append(f'{label}: {v1.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
        if r.skips:
            lines.append('  Пропуски: '+', '.join(f'{k}: {n}' for k,n in r.skips.most_common(3)))
    return lines


def feature_for(samples, start, now):
    pair = vol5.select(sorted(samples))
    if not pair or start+pair[1] > now*1000:
        return None
    try:
        f = json.loads(samples[pair[0]]).get('adaptive5')
        return f if isinstance(f, dict) and f.get('v') == v1.VERSION else None
    except (ValueError, KeyError, AttributeError, TypeError):
        return None


def trend_diagnostics(features):
    eligible = 0
    gate_failures = Counter()
    overlaps = Counter()
    for f in features:
        _, reason = v1.classify(f)
        if reason in ('нет новых признаков', 'некорректные признаки',
                      'защита высокой волатильности'):
            continue
        eligible += 1
        z5, z15, e5, e15 = (f[k] for k in ('z5','z15','e5','e15'))
        failures = tuple(k for k, passes in (
            ('сила 5m', abs(z5) >= 1), ('сила 15m', abs(z15) >= 1),
            ('согласие сторон', z5*z15 > 0), ('ровность 5m', e5 >= .45),
            ('ровность 15m', e15 >= .30),
        ) if not passes)
        gate_failures.update(failures)
        overlaps[len(failures)] += 1
    return eligible, gate_failures, overlaps


def report(path, now):
    title = ('BTC 5m · отдельный отскок · PAPER\n'
             '20.12 00:00 – 26.12 12:00 Челябинск, только новые окна.\n'
             '$300 на вариант, ставка 3%, одна позиция. Те же комиссия, +2¢, 5–12 с и лимит 70¢.\n'
             'Предыдущее движение за 15 мин, первая минута против него, затем подтверждение стаканом. '
             'Высокая волатильность: пропуск.')
    if now < START:
        return title+'\nНовые окна ещё не начались.'
    if now >= v1.START+13*86400:
        return title+'\nЖурнал мог быть очищен; итоги недоступны.'
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        raw = list(vol5._windows(db, now, since=START+300, until=min(END+1, now+301), include_known=True))
    btc = [r for r in raw if r[0]=='BTC' and START*1000<=r[1]<END*1000]
    pairs = [(r, feature_for(r[2],r[1],now)) for r in btc]
    common = [r for r,f in pairs if f is not None]
    eligible, failures, overlaps = trend_diagnostics(f for _,f in pairs if f is not None)
    lines = [title, f'Наблюдалось {len(btc)}; общих пар {len(common)}. '
             + ('Окна принимаются.' if now<END else 'Новые входы завершены.')]
    if eligible:
        lines += [f'Пороги v1 без высокой волатильности (на {eligible} окнах, причины пересекаются): '
                  + (', '.join(f'{k}: {v}' for k,v in failures.most_common()) or 'все пройдены'),
                  f'Не пройден 1 порог: {overlaps[1]}; два или больше: '
                  + str(sum(n for k,n in overlaps.items() if k>=2))+'.']
    for label, fn, adaptive, protected in [
        ('Старый разворот',v1.entry,False,False),
        ('Адаптивный v1',v1.entry,True,False),
        ('Новый отскок',entry,True,False),
        ('Новый отскок + дневная защита 6%',entry,True,True)
    ]:
        r = v1.replay(common, now, adaptive=adaptive, dynamic=True, protected=protected,
                      start_at=START,end_at=END,adaptive_entry=fn)
        lines += [f'{label}: {v1.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}']
        if r.skips and adaptive and fn is entry:
            lines += ['  Пропуски: '+', '.join(f'{k}: {n}' for k,n in r.skips.most_common(5))]
    lines += strength_report(common, now)
    lines += ['Только чтение журнала. Основная стратегия, счета и прежние тесты не изменены.']
    return '\n'.join(lines)


if __name__ == '__main__':
    import argparse
    import time
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('journal', help='SQLite journal (opened read-only)')
    print(report(cli.parse_args().journal, int(time.time())))
