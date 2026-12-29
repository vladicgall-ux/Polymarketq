"""Forward-only paired ETH PAPER study of a single-candle signal.

Only the requirement for a second preceding directed candle changes.
Same causal sparse snapshots, first-minute move, execution, price and risk.
No historical fills, account access, live orders or settlement changes.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
import math
from pathlib import Path
import sqlite3

from . import paper_epoch5, adaptive5, chart5, vol5

START = int(datetime(2026, 12, 27, 18, 20, tzinfo=vol5.LOCAL).timestamp())
END = START + 48*3600

def enrolled(epoch,asset):
    return asset == "ETH" and START <= epoch < END


def single_candle(feat):
    """Same last closed 5m/body1 thresholds; previous candle need not agree."""
    try:
        if feat['v'] != chart5.VERSION or feat['state'] not in vol5.STATES:
            return None, 'нет признаков графика 5m'
        a,b,c = (feat[k] for k in ('prev5','last5','body1'))
        if not all(math.isfinite(x) for x in (a,b,c)):
            return None,'некорректные признаки'
        if feat['state'] == 'high':
            return None,'высокая волатильность'
        if abs(b) < 1:
            return None,'нет сильной закрытой свечи 5m'
        if abs(c) < .5:
            return None,'слабая первая минута'
        return ('up' if c>0 else 'down'), ('продолжение 5m' if c*b>0 else 'отскок 5m')
    except (KeyError, TypeError, ValueError):
        return None,'нет признаков графика 5m'


def entry(start,samples,stake):
    f=chart5.feature_for(samples,start,(start+300000)//1000)
    return chart5.fill(start,samples,stake,lambda _:single_candle(f))


def rows_for(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        return [r for r in vol5._windows(db,now,since=START+300,
                    until=min(END+1,now+301),include_known=True)
                if r[0]=='ETH' and START*1000 <= r[1] < END*1000]


def compare(rows,now):
    raw=[(a,s,{t:v for t,v in w.items() if s+t<=now*1000},o,k)
         for a,s,w,o,k in rows if a=='ETH' and START*1000<=s<END*1000]
    common=[r for r in raw if chart5.feature_for(r[2],r[1],now) is not None]
    variants=[]
    for label, fn in (('ETH: две свечи (контроль)',chart5.entry),
                      ('ETH: одна сильная свеча',entry)):
        r=adaptive5.replay(common,now,adaptive=True,dynamic=True,protected=True,
            start_at=START,end_at=END,paper_epoch=True,market_asset='ETH',adaptive_entry=fn,
            collect_events=True)
        variants.append((label,r))
    # Eligibility only: count the incremental signal before execution/risk,
    # independent of outcomes and portfolio state.
    eligible=Counter()
    for _,start,samples,*_ in common:
        f=chart5.feature_for(samples,start,now)
        old,_=chart5.classify(f); new,_=single_candle(f)
        eligible['both' if old and new else 'new' if new else 'old' if old else 'neither']+=1
    return len(raw),len(common),eligible,variants


def report(path,now):
    lines=['ETH 5m · частота входов · отдельный PAPER',
           '27.12 18:20 – 29.12 18:20 Челябинск; 2 независимых $300, ставка 3%, одна позиция, дневная защита 6%.',
           'Контроль: две направленные свечи. Кандидат: одна последняя сильная закрытая 5m (≥1 RMS), первая минута ≥0.5 RMS; прежний запрет высокой волатильности, стакан, 5–12с, комиссия, +2¢, цена 27–70¢. Без подгонки к исходам.']
    if now<START:
        return '\n'.join(lines+['Ожидает начала.'])
    if now>=END+12*86400:
        return '\n'.join(lines+['Журнал мог быть очищен.'])
    n,common,elig,variants=compare(rows_for(path,now),now)
    lines += [f'Новых ETH окон {n}; с общими признаками {common}.',
              'Допуск сигнала без стакана/риска (не сделки): '
              f'оба {elig["both"]}, только одна свеча {elig["new"]}, только две {elig["old"]}, ни один {elig["neither"]}.']
    for label,r in variants:
        lines += [f'  {label}: {adaptive5.summary(r.closed)} · входов {sum(r.modes.values())} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
                  '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common()) or 'нет')]
        lines.extend(paper_epoch5.row(r,label,adaptive5.summary))
    lines += ['Новые окна завершены.' if now>=END else 'Принимаются новые окна.',
              'Только виртуальные результаты; увеличение сигналов не доказывает рост ROI. Реальных ордеров нет.']
    return '\n'.join(lines)
