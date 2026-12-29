"""Bounded read-only entry diagnostics. No outcome, position or order access."""
from collections import Counter
from contextlib import closing
from itertools import groupby
from pathlib import Path
import sqlite3

from . import (bid_quality5, bounce5, btc_fresh_reversal5, chart5,
               eth_chart_relax5, fast_chart5, fill5audit, mirror5, mirror5wide,
               protected_resume5, protection_fix5, rejection_audit5, stress5, vol5)

STAKE=9.
SPAN=7200


def first_reason(fn,start,samples):
    trade,reason=fn(start,samples,STAKE)
    return 'допуск' if trade is not None else reason or 'неизвестный отказ'


def compare_pairs(sparse,dense,now):
    """Same BTC market window; fixed stake; compare sparse and actual causal dense pairs."""
    old={s:w for a,s,w,*_ in sparse if a=='BTC'}
    new={s:w for a,s,w,*_ in dense if a=='BTC'}
    c=Counter();reasons=Counter()
    for s in sorted(old.keys() & new.keys()):
        x={t:v for t,v in old[s].items() if s+t<=now*1000}
        y={t:v for t,v in new[s].items() if s+t<=now*1000}
        if not (vol5.select(sorted(x)) and fast_chart5.pair(s,y,5000,12000)):
            c['missing']+=1;continue
        a,ar=chart5.control(s,x,STAKE)
        b,br=fast_chart5.enter(s,y,STAKE,5000,12000)
        c['both' if a and b else 'dense' if b else 'sparse' if a else 'neither']+=1
        if b and not a:reasons[ar or 'неизвестный отказ']+=1
    return c,reasons


def data(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        sparse=list(vol5._windows(db,now,since=max(0,now-SPAN),until=now+301,include_known=False))
        raw=db.execute("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot
          FROM market_log_fresh5 f WHERE f.asset='BTC' AND f.end_ts>=? AND f.end_ts<=?
          AND f.observed_ms<=? ORDER BY f.end_ts,f.slug,f.observed_ms""",(now-SPAN,now+300,now*1000)).fetchall()
    dense=[]
    for _,g in groupby(raw,key=lambda row:row[1]):
        group=list(g);a,slug,end,_,_=group[0];s=(end-300)*1000
        if slug==f'btc-updown-5m-{end-300}':
            dense.append((a,s,{row[3]-s:row[4] for row in group},None))
    return ([r[:3] for r in sparse if r[1]>=(now-SPAN)*1000],
            [r[:3] for r in dense if r[1]>=(now-SPAN)*1000])


def report(path,now):
    sparse,dense=data(path,now)
    lines=['PAPER · воронка последних 2ч, фиксированные $9 до портфеля',
           'Ни исходы, ни лимиты/занятые позиции не используются. Допуски — не сделки; риск-отказы остаются в таблицах портфелей. Обычная волатильность включает calm и normal.']
    def line(label,rows,asset,start,end,fn):
        if not start<=now<end:return
        counts=Counter(first_reason(fn,s,{t:v for t,v in w.items() if s+t<=now*1000})
            for a,s,w in rows if a==asset and start*1000<=s<end*1000)
        n=sum(counts.values());passed=counts.pop('допуск',0)
        detail=', '.join(f'{k} {v}' for k,v in counts.most_common(3))
        lines.append(f'{label}: {passed}/{n} допусков'+(f'; {detail}' if detail else ''))
    for a in ('BTC','ETH'):
        line(a+' контроль',sparse,a,chart5.START,chart5.END,chart5.control)
    line('ETH две свечи',sparse,'ETH',chart5.START,chart5.END,chart5.entry)
    line('BTC повтор защиты',sparse,'BTC',protected_resume5.START,protected_resume5.END,bounce5.protected_reverse)
    for name,depth in (('Зеркало 1 уровень',False),('Зеркало 10 уровней',True)):
        line(name,sparse,'BTC',mirror5wide.DEPTH_START,mirror5wide.END,
            lambda s,w,k:mirror5.entry(s,w,k,mirror=True,min_fill_cost=mirror5wide.MIN_COST,max_move=None,full_depth=depth))
    for title,lo,hi in fast_chart5.DELAYS:
        line(title,dense,'BTC',fast_chart5.START,fast_chart5.END,lambda s,w,k:fast_chart5.enter(s,w,k,lo,hi))
    for title,quality in (('Контроль ask',False),('Качество bid+spread',True)):
        line(title,dense,'BTC',bid_quality5.START,bid_quality5.END,lambda s,w,k:bid_quality5.entry(s,w,k,quality=quality))
    for title,high,band in stress5.VARIANTS:
        line(title,sparse,'BTC',stress5.START,stress5.END,lambda s,w,k:stress5.entry(s,w,k,high=high,band=band))
    for kind in ('protected','route'):
        for fix in (False,True):
            line(('Свежая защита' if kind=='protected' else 'Режимы')+(' исправленная' if fix else ' старая'),
                sparse,'BTC',protection_fix5.START,protection_fix5.END,
                lambda s,w,k:fill5audit.entry(s,w,k,kind=kind,depth=True,retry_fresh=True,protect_on_pair=fix))
    line('ETH новый контроль',sparse,'ETH',eth_chart_relax5.START,eth_chart_relax5.END,chart5.entry)
    line('ETH одна свеча',sparse,'ETH',eth_chart_relax5.START,eth_chart_relax5.END,eth_chart_relax5.entry)
    line('BTC новая защита: редкая',sparse,'BTC',btc_fresh_reversal5.START,btc_fresh_reversal5.END,bounce5.protected_reverse)
    line('BTC новая защита: свежая',dense,'BTC',btc_fresh_reversal5.START,btc_fresh_reversal5.END,
         lambda s,w,k:bounce5.protected_reverse(s,btc_fresh_reversal5.cut(w,btc_fresh_reversal5.dense_pair(s,w)),k))
    c,rs=compare_pairs(sparse,dense,now)
    lines.append(f'BTC контроль: общие пары; оба {c["both"]}, только плотная {c["dense"]}, только обычная {c["sparse"]}, ни один {c["neither"]}, нет пары {c["missing"]}.')
    if rs:lines.append('  Из-за чего обычная пара отказала при допуске свежей: '+', '.join(f'{k} {v}' for k,v in rs.most_common()))
    return '\n'.join(lines+['Только наблюдение. Реальных ордеров нет.', '', rejection_audit5.report(sparse, now)])
