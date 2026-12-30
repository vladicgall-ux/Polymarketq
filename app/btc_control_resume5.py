"""Forward-only continuation of the historical BTC chart5 control.

Every entry uses the exact archived chart5.control and sparse journal.
Two independent virtual balances isolate original financial controls from the
current 1% unprotected research cohort; no trading or journal writes.
"""
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3

from . import adaptive5, chart5, vol5

START = int(datetime(2026, 12, 30, 10, 30, tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2027, 1, 10, 12, 0, tzinfo=vol5.LOCAL).timestamp())
LABEL = 'BTC 5m · контроль разворота — новый независимый PAPER'


def enrolled(epoch, asset):
    return asset == 'BTC' and START <= epoch < END


def compare(rows, now):
    raw = [r for r in rows if enrolled(r[1]//1000, r[0]) and r[1] <= now*1000]
    common = [r for r in raw if chart5.feature_for(r[2], r[1], now) is not None]
    options = [('BTC контроль 3% + защита (исходные правила)', 3, True),
               ('BTC контроль 1% (новая когорта)', 1, False)]
    variants = []
    for label, stake, protected in options:
        result = adaptive5._replay(common, now, adaptive=True, dynamic=True,
            protected=protected, start_at=START, end_at=END,
            adaptive_entry=chart5.control, market_asset='BTC', collect_events=True,
            paper_stake_percent=stake, disable_loss_streak=not protected)
        variants.append((label, result))
    return len(raw), len(common), variants


def report(path, now):
    stamp = lambda t: datetime.fromtimestamp(t, vol5.LOCAL).strftime('%d.%m %H:%M')
    lines = [LABEL,
        f'{stamp(START)} – {stamp(END)} UTC+5. Отдельные $300, одна позиция на портфель. История не переносится.',
        'Исходный фильтр chart5.control: противоположно закрытой первой минуте, без высокой волатильности; редкие снимки 5–12с, рост ASK ≤2¢, свежесть, полная глубина, комиссия, +2¢, итоговая цена 27–70¢.',
        'Контроль 3%: дневная защита 6% и пауза после 5 подряд убытков. Когорта 1%: без финансовой паузы; технические фильтры идентичны.']
    if now < START:
        return '\n'.join(lines+['До начала теста.'])
    if now >= START+13*86400:
        return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        rows = list(vol5._windows(db, now, since=START+300,
                until=min(END+1,now+301), include_known=True))
    raw, common, variants = compare(rows, now)
    elapsed = max(0,(min(now,END)-START)//300)
    lines.append(f'Полных календарных окон {elapsed}; записано {raw}; общих с признаками {common}.')
    for name,r in variants:
        lines.extend([f'  Новый PAPER · {name}: {adaptive5.summary(r.closed)} · входов {len(r.closed)+int(r.opened is not None)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
            '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common()) or 'нет')])
    return '\n'.join(lines+['Новые окна принимаются.' if now<END else 'Новые окна завершены; ожидание официальных исходов.',
        'Раздельные портфели, не складывать; реальные ордера отсутствуют.'])
