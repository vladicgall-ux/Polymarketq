"""Forward-only PAPER comparison: one parameter, no account/order access."""
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3
from . import adaptive5, chart5, vol5, paper_epoch5

START = int(datetime(2026,12,28,14,20,tzinfo=vol5.LOCAL).timestamp())
END = START + 48*3600
LIMITS = (.02,.06)


def compare(rows, now, asset):
    common = [r for r in rows if r[0]==asset and START*1000<=r[1]<END*1000
              and chart5.feature_for(r[2],r[1],now) is not None]
    result = []
    for growth in LIMITS:
        audit = {}
        r = adaptive5.replay(common,now,adaptive=True,dynamic=True,protected=True,
            start_at=START,end_at=END,paper_epoch=True,market_asset=asset,collect_events=True,audit=audit,
            adaptive_entry=lambda s,w,k:chart5.control(s,w,k,max_ask_growth=growth))
        result.append((growth,r,audit))
    return common,result


def portfolio_audit_lines(common, variants, now):
    """Explain observed fixed-stake admissions using existing replay verdicts.

    This is only report rendering. Do not retry quotes, mutate a portfolio,
    select outcomes, or recompute any of the historical trade decisions.
    """
    recent = [(start, samples) for _, start, samples, *_ in common
              if (now-7200)*1000 <= start <= now*1000]
    recent.sort(key=lambda row: row[0])
    lines = ['  Сверка допусков с PAPER-портфелем за 2ч (по началу окна):']
    for growth, _, audit in variants:
        checked = {start: audit[start] for start, _ in recent if start in audit}
        reasons = Counter(r for r in checked.values() if r is not None)
        details = []
        admissions = Counter()
        for start, samples in recent:
            # Same canonical function, same pair and cutoff, fixed $9 only.
            samples = {t: v for t, v in samples.items() if start+t <= now*1000}
            fixed, _ = chart5.control(start, samples, 9., max_ask_growth=growth)
            if fixed is None:
                continue
            if start not in audit:
                status = 'нет вердикта портфеля'
            elif audit[start] is None:
                status = 'виртуальный вход'
            else:
                status = audit[start]
            admissions[status] += 1
            minute = datetime.fromtimestamp(start/1000, vol5.LOCAL).strftime('%H:%M')
            details.append(f'{minute}: {status}')
        entered = sum(r is None for r in checked.values())
        entries_after_fixed = admissions['виртуальный вход']
        lines.append(f'    ≤{growth*100:.0f}¢: проверено {len(checked)}/{len(recent)}, входов {entered}; фикс. $9 допусков {sum(admissions.values())}, из них входов {entries_after_fixed}, без вердикта {admissions["нет вердикта портфеля"]}.')
        lines.append('    Причины портфеля: '+(', '.join(f'{reason}: {count}' for reason, count in reasons.most_common()) or 'нет'))
        if details:
            lines.append('    Допущенные фикс. $9 → факт PAPER: '+'; '.join(details))
    return lines


def report(path,now):
    lines = ['Рост ask 2¢ vs 6¢ · отдельный PAPER BTC / ETH',
        f'{datetime.fromtimestamp(START,vol5.LOCAL):%d.%m %H:%M} – {datetime.fromtimestamp(END,vol5.LOCAL):%d.%m %H:%M} Челябинск; новые окна, 4 независимых виртуальных $300, ставка 3%, одна позиция на портфель, 6% и 5 убытков.',
        'Меняется исключительно допуск роста ask между двумя снимками; запас исполнения +2¢, комиссия, глубина, диапазон 27–70¢ (сырой ask ≥20¢), сигнал, подтверждение и защита неизменны.']
    if now<START:return '\n'.join(lines+['До начала теста.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows=list(vol5._windows(db,now,since=START+300,until=min(END+301,now+301),include_known=True))
    for asset in ('BTC','ETH'):
        common, variants = compare(rows,now,asset)
        lines.append(f'{asset}: общих пригодных окон {len(common)}.')
        for growth,r,audit in variants:
            entries=sum(v is None for v in audit.values())
            lines.append(f'  {asset} рост ≤{growth*100:.0f}¢: {adaptive5.summary(r.closed)} · входов {entries} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            lines.extend(paper_epoch5.row(r,f'{asset} рост ≤{growth*100:.0f}¢',adaptive5.summary))
        a,b=[{k for k,v in audit.items() if v is None} for _,_,audit in variants]
        lines.append(f'  Общих входов {len(a & b)}, только 2¢ {len(a-b)}, только 6¢ {len(b-a)}. Разница включает занятость позиции и защиту.')
        lines.extend(portfolio_audit_lines([r for r in common if r[1]<paper_epoch5.START*1000] if now>=paper_epoch5.START else common,variants,now))
    return '\n'.join(lines+['Будущие окна принимаются.' if now<END else 'Новые окна завершены; ожидание официальных исходов.','Реальных ордеров нет; прежние портфели не меняются.'])
