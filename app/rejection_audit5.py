"""Read-only PAPER rejection audit, independent of order execution and outcomes.

Uses the same predefined pair, not a search for a favourable price. Reports
all observable failed checks, and unknown checks when evidence is unavailable.
The existing strategy itself remains authoritative for the fixed-stake A/B
verdicts. No portfolio, risk limit, order, or journal is mutated.
"""
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
import math

from . import chart5, vol5
from .execution import PAPER_BAND, fee_per_share, in_band, valid_fee_schedule
from .report_decode import decode

CHECKS = ('PAIR', 'SIGNAL', 'VOL', 'FRESH1', 'FRESH2', 'BOOK1', 'BOOK2',
          'FEE_MISSING', 'FEE_INVALID', 'FEE_CHANGED', 'SUM1', 'SUM2',
          'ASK_GROWTH', 'PRICE1', 'PRICE2', 'TOP1', 'TOP2', 'CONFIRM',
          'DEPTH1', 'DEPTH2', 'MIN_COST')


def number(x):
    return type(x) in (int, float) and math.isfinite(x)


def payload(raw):
    try:
        x = decode(raw)
        return x if isinstance(x, dict) else None
    except (TypeError, ValueError, AttributeError, OverflowError):
        return None


def book(frame):
    try:
        up, uq = frame['up_asks'][0]
        dn, dq = frame['down_asks'][0]
        if all(number(x) for x in (up, uq, dn, dq)) and 0 < up < 1 and 0 < dn < 1 and uq > 0 and dq > 0:
            return (up, uq, dn, dq)
    except (KeyError, TypeError, IndexError, ValueError):
        pass
    return None


def fresh(frame, stamp, earliest):
    try:
        seen = frame['book_seen_ms']
        return all(number(seen[s]) and earliest <= seen[s] <= stamp and stamp-seen[s] <= 2000 for s in vol5.SIDES)
    except (KeyError, TypeError):
        return False


@dataclass(frozen=True)
class Audit:
    failed: tuple
    unknown: tuple
    baseline: bool
    comparison: bool
    first_reason: str | None


def inspect(start, samples, now, stake=9.):
    states = dict.fromkeys(CHECKS, None)
    def put(key, passed):
        states[key] = bool(passed)
    samples = {t: v for t, v in samples.items() if start+t <= now*1000}
    selected = vol5.select(sorted(samples))
    put('PAIR', selected is not None)
    # The canonical original code, not our diagnostic, decides both verdicts.
    a, reason = chart5.control(start, samples, stake, max_ask_growth=.02)
    b, _ = chart5.control(start, samples, stake, max_ask_growth=.06)
    if selected:
        t, u = selected
        first, second = payload(samples[t]), payload(samples[u])
        f = first.get('chart5') if first else None
        side = None
        if isinstance(f, dict) and f.get('v') == chart5.VERSION:
            c = f.get('body1')
            put('SIGNAL', number(c) and c != 0)
            if f.get('state') in vol5.STATES:
                put('VOL', f['state'] != 'high')
            if number(c) and c != 0:
                side = 2 if c > 0 else 0
        else:
            put('SIGNAL', False)
        frames = (first, second)
        books = tuple(book(x) for x in frames)
        for idx, (x, v, stamp, earliest) in enumerate(zip(frames, books, (start+t, start+u), (0, start+t+5000)), 1):
            put(f'FRESH{idx}', fresh(x, stamp, earliest))
            put(f'BOOK{idx}', v is not None)
            if v is not None:
                put(f'SUM{idx}', 1-1e-9 <= v[0]+v[2] <= 1.03+1e-9)
                if side is not None:
                    put(f'TOP{idx}', vol5.SIZE <= v[side+1])
        fs = tuple(x.get('fee_schedule') if x else None for x in frames)
        missing = tuple(x is None or x == [] or x == () for x in fs)
        put('FEE_MISSING', not any(missing))
        if not all(missing):
            put('FEE_INVALID', all(valid_fee_schedule(x) for x, absent in zip(fs, missing) if not absent))
        if not any(missing):
            put('FEE_CHANGED', fs[0] == fs[1])
        fee = fs[0] if not any(missing) and all(valid_fee_schedule(x) for x in fs) and fs[0] == fs[1] else None
        # Do not infer valid executable quotes from stale frames. Their recorded
        # prices can still reveal distinct observed defects; verdicts stay canonical.
        if side is not None:
            if all(books):
                x, y = books
                put('ASK_GROWTH', y[side] <= x[side]+.020000001)
                put('CONFIRM', y[side]/(y[0]+y[2]) >= x[side]/(x[0]+x[2])-1e-9)
            for idx, v in enumerate(books,1):
                if v is None:
                    continue
                ask, size = v[side:side+2]
                # Band floor is assessable even when the fee is missing.
                if ask < PAPER_BAND[0]-1e-12:
                    put(f'PRICE{idx}', False)
                if fee is None:
                    continue
                price = ask+.02
                if not 0 < price < 1:
                    put(f'PRICE{idx}', False)
                    continue
                cost = price+fee_per_share(price,fee)
                put(f'PRICE{idx}', in_band(ask,cost,PAPER_BAND))
                # Depth is evaluated separately from the price band; an
                # unfillable $9 is distinguishable from a prohibited price.
                if number(cost) and cost > 0:
                    put(f'DEPTH{idx}', size*cost + 1e-6 >= stake)
                    if idx == 2:
                        put('MIN_COST', cost >= chart5.MIN_COST-1e-12)
    return Audit(tuple(k for k in CHECKS if states[k] is False),
                 tuple(k for k in CHECKS if states[k] is None), a is not None,
                 b is not None, reason)


def report(rows, now):
    """Rows contain only existing snapshots; bounded two-hour observation."""
    lines = ['PAPER · независимый аудит всех наблюдаемых отказов за 2ч (фикс. $9)',
             'Коды причин пересекаются; ? — проверка недоступна. Снимки не подбираются. Сравнение 2¢/6¢ — исходные функции, без портфельных ограничений и исходов; допуск не сделка.',
             'PAIR пара; SIGNAL направление; VOL волатильность; FRESH свежесть; BOOK котировки/объём; FEE комиссия; SUM сумма ask; PRICE диапазон; TOP лучший уровень; CONFIRM подтверждение; DEPTH полная ставка; MIN_COST минимум; ASK_GROWTH рост ask; 1/2 кадр.']
    for asset in ('BTC','ETH'):
        counts, unknown = Counter(), Counter()
        pair_counts = Counter()
        details = []
        for a,start,w,*_ in sorted(rows,key=lambda r:r[1]):
            if a != asset or not (now-7200)*1000 <= start <= now*1000:
                continue
            x = inspect(start,w,now)
            counts.update(x.failed)
            unknown.update(x.unknown)
            pair_counts[(x.baseline,x.comparison)] += 1
            minute = datetime.fromtimestamp(start/1000,vol5.LOCAL).strftime('%H:%M')
            flags = ','.join(x.failed) or '—'
            unknown_flags = ','.join(x.unknown) or '—'
            details.append(f'{minute} {int(x.baseline)}/{int(x.comparison)}: {flags}; ?: {unknown_flags}')
        totals = sum(pair_counts.values())
        both = pair_counts[(True,True)]
        only2 = pair_counts[(True,False)]
        only6 = pair_counts[(False,True)]
        neither = pair_counts[(False,False)]
        lines += [f'{asset}: {totals} окон; 2¢ {both+only2}, 6¢ {both+only6}, оба {both}, только 2¢ {only2}, только 6¢ {only6}, ни один {neither}.',
                  'Все наблюдаемые отказы: '+(', '.join(f'{k} {v}' for k,v in counts.most_common()) or 'нет'),
                  'Недоступные проверки: '+(', '.join(f'{k} {v}' for k,v in unknown.most_common()) or 'нет'),
                  'По окнам, 2¢/6¢ (1=допуск, 0=отказ):', *details]
    return '\n'.join(lines+['Лимиты/занятость проверяются отдельно в действующих портфелях. История и реальные ордера не изменяются.'])
