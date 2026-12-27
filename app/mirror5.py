"""Forward PAPER comparison of the old BTC reversal signal and its opposite."""
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from . import adaptive5, reverse5, vol5
from . import paper_retirement as retirement
from .execution import PAPER_BAND, fee_per_share, in_band, simulate_buy

START = int(datetime(2026, 12, 22, 8, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400


def entry(start, samples, stake, *, mirror=False, details=None, max_move=.020000001, min_fill_cost=None, full_depth=False):
    if not mirror:
        trade, reason = reverse5.entry(start, samples, stake=stake)
        return ((*trade, 'контроль'), None) if trade else (None, reason)
    pair = vol5.select(sorted(samples))
    if not pair:
        return None, 'нет пары снимков'
    t, u = pair
    try:
        first, second = decode_snapshot(samples[t]), decode_snapshot(samples[u])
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
        if details is not None:
            # Informational only: inspect the same two quotes used for the decision.
            details[start] = (side, a[i], b[i], a[i+1], b[i+1], stake, fee)
        if max_move is not None and b[i] > a[i] + max_move:
            return None, 'ухудшилась цена противоположной стороны'
        # Keep the signal and all legacy defaults frozen. Only the execution
        # book of the opposite side changes in the independent depth audit.
        if full_depth:
            books = [_depth(payload, side, frame[i:i+2])
                     for payload, frame in ((first, a), (second, b))]
            if not all(books):
                return None, 'некорректная глубина противоположной стороны'
        else:
            books = [[frame[i:i+2]] for frame in (a, b)]
        fills = [simulate_buy(book, stake, 0., .02, fee, band=PAPER_BAND)
                 for book in books]
        if not all(fills):
            return None, 'цена или глубина противоположной стороны'
        if min_fill_cost is not None and fills[1]['break_even'] < min_fill_cost-1e-12:
            return None, 'итоговая цена ниже 27¢'
        return (side, fills[1]['shares'], start+u, 'зеркало'), None
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        return None, 'некорректный снимок'


def _depth(payload, side, best):
    """Use exactly the recorded (up to 10) ordered levels; never invent fills."""
    levels = payload.get(side + '_asks')
    if not isinstance(levels, (list, tuple)) or not 1 <= len(levels) <= 10:
        return None
    result = []
    for level in levels:
        if not isinstance(level, (list, tuple)) or len(level) != 2:
            return None
        ask, size = level
        if (type(ask) not in (int, float) or type(size) not in (int, float)
                or not math.isfinite(ask) or not math.isfinite(size)
                or not 0 < ask < 1 or size <= 0
                or (result and ask <= result[-1][0])):
            return None
        result.append((ask, size))
    return result if tuple(best) == result[0] else None


def _detail(reason, quote):
    if quote is None:
        return reason
    side, ask0, ask1, size0, size1, stake, fee = quote
    prices = f'{side.upper()} ask {100*ask0:.1f}→{100*ask1:.1f}¢'
    if reason == 'ухудшилась цена противоположной стороны':
        return f'{prices} (рост {100*(ask1-ask0):.1f}¢ > 2¢)'
    if reason == 'цена или глубина противоположной стороны':
        notes = []
        for n, ask, size in [(1, ask0, size0), (2, ask1, size1)]:
            price = ask + .02
            if not 0 < price < 1 or size <= 0:
                notes.append(f'снимок {n}: недопустимая котировка/объём')
                continue
            cost = price + fee_per_share(price, fee)
            if not in_band(ask, cost, PAPER_BAND):
                notes.append(f'снимок {n}: вне 20–70¢ (с расходами {100*cost:.1f}¢)')
            elif size*cost < stake-1e-6:
                notes.append(f'снимок {n}: доступно ${size*cost:.2f} из ${stake:.2f}')
        if notes:
            return f'{prices}; ' + '; '.join(notes)
    return f'{prices}; {reason}'


def _window_lines(rows, audits, results, quote_details):
    events = [{e.start: e for e in r.events} for r in results]
    lines = ['Окна · индивидуальные решения (Челябинск, К — контроль, З — зеркало):']
    # Preserve chronological order and bound the Telegram report even at week end.
    for _, start, *_ in rows[-8:]:
        date = datetime.fromtimestamp(start/1000, vol5.LOCAL).strftime('%d.%m %H:%M')
        lines.append(date)
        for label, audit, by_start in zip(('К', 'З'), audits, events):
            e = by_start.get(start)
            if e is not None:
                outcome = f' · ${e.pnl:+.2f}' if e.pnl is not None else ' · открыта'
                lines.append(f'  {label}: {e.side.upper()} {e.cost*100:.1f}¢{outcome}')
            elif start in audit:
                reason = audit[start] or 'неизвестное состояние'
                if label == 'З':
                    reason = _detail(reason, quote_details.get(start))
                lines.append(f'  {label}: пропуск — {reason}')
            else:
                lines.append(f'  {label}: архив — новые входы отключены' if start>=retirement.CUTOFF*1000 else f'  {label}: ещё не оценено')
    return lines

def report(path, now, selected=""):
    target = None
    if selected:
        try:
            dt = datetime.strptime(selected, '%d.%m %H:%M').replace(
                year=datetime.fromtimestamp(START, vol5.LOCAL).year, tzinfo=vol5.LOCAL)
            dt = dt.replace(minute=dt.minute//5*5)
            target = int(dt.timestamp()*1000)
        except ValueError:
            return 'Формат: /mirror5 22.12 09:26 (время Челябинска).'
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
              'Окна принимаются.' if now < min(END,retirement.CUTOFF) else 'Новые входы завершены; журнал сохранён.']
    opened_windows, audits, results, quotes = [], [], [], {}
    for label, fn in [
        ('Контроль', entry),
        ('Зеркало', lambda s,w,k: entry(s,w,k,mirror=True,details=quotes)),
    ]:
        audit = {}
        r = adaptive5.replay(rows, now, adaptive=True, dynamic=True, start_at=START,
                             end_at=retirement.end_at('mirror5',label,END), adaptive_entry=fn, collect_events=True, audit=audit)
        audits.append(audit)
        results.append(r)
        opened_windows.append({e.start for e in r.events if e.kind == 'open'})
        lines.append(f'{retirement.label("mirror5",label,now)}: {adaptive5.summary(r.closed)} · свободно ${r.balance:.2f} · '
                     f'открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
        if r.skips:
            lines.append('  Пропуски: '+', '.join(f'{why}: {n}' for why,n in r.skips.most_common(5)))
    c,m = opened_windows
    lines += [f'Окна с входом: оба {len(c&m)}, только контроль {len(c-m)}, только зеркало {len(m-c)}.',
              'Раздельный виртуальный пересчёт, основной счёт и остальные тесты не меняются.']
    shown = rows if target is None else [row for row in rows if row[1] == target]
    if shown:
        lines += _window_lines(shown, audits, results, quotes)
    elif target is not None:
        lines.append('Запись выбранного окна отсутствует в журнале.')
    if target is None:
        lines.append('Для конкретной сделки: /mirror5 22.12 09:26 (Челябинск).')
    return '\n'.join(lines)
