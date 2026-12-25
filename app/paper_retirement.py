"""Owner-requested retirement of losing PAPER variants, based on the 17:28 report.

This is a fixed forward decision, never a hindsight filter of individual losses.
Existing entries remain in the replay and can settle with late official outcomes.
No database changes, account access, order paths, risk or signal parameters.
"""
from datetime import datetime, timezone, timedelta
from collections import Counter

CUTOFF = int(datetime(2026, 12, 25, 17, 35, tzinfo=timezone(timedelta(hours=5))).timestamp())
STAMP = '25.12 17:35 Челябинск'
# Owner explicitly resumed just the two stress variants; do not backfill paused windows.
RESUME = int(datetime(2026, 12, 25, 19, 15, tzinfo=timezone(timedelta(hours=5))).timestamp())
RESUME_STAMP = '25.12 19:15 Челябинск'
RESUMED_PRICE = frozenset(('10–70¢ / +6¢', '10–70¢ / +8¢'))
# Stable report variant names, scoped by report AND asset where necessary.
RETIRED = {
    'adaptive5': frozenset(('Контроль разворот $9','Контроль разворот 3%','Контроль 3% на общих окнах v1')),
    'bounce5': frozenset(('Старый разворот','Кандидат: без порога силы 15m','Адаптивные режимы')),
    'combined5': frozenset(('Адаптивный v1','BTC отскок','Защищённый разворот','Адаптивные режимы',
        'Общий: строгий порог','Общий: относительный порог','Общий: относительный + свежая пара','Кандидат качества: подтверждённый')),
    'quality5:BTC': frozenset(('Рост ≤2¢','Исполнение','Исполнение + расчёт')),
    'quality5:ETH': frozenset(('Контроль',)),
    'chart5:BTC': frozenset(('График 5m',)),
    'mirror5': frozenset(('Контроль','Зеркало')),
    'mirror5wide': frozenset(('Старое зеркало 20–70¢, рост ≤2¢','Контроль 27–70¢, рост ≤2¢','Кандидат 27–70¢, без отсечения роста')),
    'chart5price': frozenset(('10–70¢ / +2¢','10–70¢ / +6¢','10–70¢ / +8¢')),
    'fill5audit:BTC:bounce': frozenset(('Лучший уровень','10 уровней','10 уровней + свежая пара')),
    'fill5audit:BTC:v1': frozenset(('Лучший уровень','10 уровней','10 уровней + свежая пара')),
    'fill5audit:BTC:chart': frozenset(('Лучший уровень','10 уровней','10 уровней + свежая пара')),
    'fill5audit:ETH:bounce': frozenset(('10 уровней + свежая пара',)),
    'triple5': frozenset(('График контроль','Разворот свежая пара','Защищённый разворот','Три контроля · общий','Контроль 6%','Защита 5 убытков подряд')),
}


def retired(group, variant):
    return variant in RETIRED.get(group, ())


def end_at(group, variant, normal_end):
    return min(CUTOFF, normal_end) if retired(group, variant) else normal_end


def label(group, variant, now):
    return f'{variant} [архив · входы остановлены {STAMP}]' if retired(group, variant) and now >= CUTOFF else variant


def chart_price_end(name, normal_end, now):
    if name in RESUMED_PRICE and now >= RESUME:
        return normal_end
    return end_at('chart5price', name, normal_end)


def chart_price_rows(name, rows):
    if name not in RESUMED_PRICE:
        return rows
    return [row for row in rows if not CUTOFF*1000 <= row[1] < RESUME*1000]


def chart_price_label(name, now):
    if name in RESUMED_PRICE and now >= CUTOFF:
        if now < RESUME:
            return f'{name} [пауза до {RESUME_STAMP}]'
        return f'{name} [возобновлён {RESUME_STAMP}; пауза 17:35–19:15 исключена]'
    return label('chart5price', name, now)


def recent(audit, now):
    """Existing replay decisions only. First reason per recorded window."""
    sample = [reason for start,reason in audit.items() if (now-7200)*1000<=start<=now*1000]
    counts = Counter(reason for reason in sample if reason is not None)
    return ('Последние 2ч: окон %d, входов %d; %s' % (len(sample),sample.count(None),
            ', '.join(f'{reason}: {n}' for reason,n in counts.most_common()) or 'нет отказов'))
