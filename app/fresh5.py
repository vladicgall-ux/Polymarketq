"""Forward-only research snapshots and causal execution comparison, no live trading."""
from contextlib import closing
from datetime import datetime
import json
from itertools import groupby
from pathlib import Path
import sqlite3
import statistics

from . import adaptive5, fill5audit, vol5
from . import paper_retirement as retirement
START=int(datetime(2026,12,23,0,25,tzinfo=vol5.LOCAL).timestamp())
END=adaptive5.END

def pair(start,samples,after=0):
    """First chronologically fresh reference at 75–79s, then first fresh
    second observation 5–12s later, optionally after known prior result.
    Never selects by price, direction, outcome, or later profitability."""
    def is_fresh(t, earliest=0):
        try:return bool(vol5._frame(json.loads(samples[t]),start+t,earliest))
        except (ValueError,TypeError,KeyError,IndexError):return False
    times=sorted(samples)
    t=next((x for x in times if 75_000<=x<80_000 and is_fresh(x)),None)
    if t is None:return None
    return next(((t,u) for u in times if 5_000<=u-t<=12_000 and start+u>=after
                 and is_fresh(u,start+t+5_000)),None)

def rows(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        records=db.execute("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
          FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o ON o.slug=f.slug AND o.end_ts=f.end_ts
          WHERE f.end_ts>=? AND f.end_ts<=? AND f.observed_ms<=?
          ORDER BY f.end_ts,f.slug,f.observed_ms""",(START+300,min(END,now+300),now*1000)).fetchall()
    result=[]
    for _,g in groupby(records,key=lambda x:x[1]):
        group=list(g);asset,slug,end,_,_,winner,known=group[0]
        if slug!=f'{asset.lower()}-updown-5m-{end-300}':continue
        start=(end-300)*1000
        winner=winner.lower() if winner and known and end<=known<=now else None
        result.append((asset,start,{x[3]-start:x[4] for x in group},winner,known if winner else None))
    return result

def entry(start,samples,stake,*,execution=False,growth=False):
    from . import combined5
    return fill5audit.entry(start,samples,stake,depth=True,retry_fresh=True,
        signal=lambda first:combined5.choice(first,1.,'quality'),min_cost=.27,
        protect_on_pair=True,reference_only=execution,strict_depth=True,
        protect_growth=None if execution or growth else .01)

def replay(data,now,asset,*,execution=False,wait=False,growth=False,end_at=END):
    return adaptive5.replay(data,now,adaptive=True,dynamic=True,protected=True,
        start_at=START,end_at=end_at,market_asset=asset,
        adaptive_entry=lambda s,w,k:entry(s,w,k,execution=execution,growth=growth),
        pair_selector=pair,wait_pair=pair if wait else None,exact_pair=True,collect_events=True)

def report(path,now):
    lines=['PAPER · проверка качества и исполнимости (новый журнал)',
           '23.12 00:25 – 26.12 12:00 Челябинск; BTC/ETH раздельные $300, ставка 3%, одна позиция, дневная защита 6%.',
           'Первый свежий кадр 75–79с, второй через 5–12с; подтверждение стаканом. Фиксированный порог силы 15m = 1. Входы только 27–70¢ с комиссией и +2¢, 10 уровней.',
           'Контроль: оба снимка проходят цену и глубину, рост <1¢. По шагам: рост ≤2¢; первый только опорный, исполнение на втором; ожидание официального исхода до допустимого второго кадра.']
    if now<START:return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>END+14*86400:return '\n'.join(lines+['Журнал мог быть очищен.'])
    try:
        data=rows(path,now)
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
            raw=list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    except sqlite3.Error:return '\n'.join(lines+['Новый журнал недоступен.'])
    from . import combined5
    for asset in ('BTC','ETH'):
        subset=[r for r in data if r[0]==asset]
        observed=[r for r in raw if r[0]==asset]
        paired=[(r,pair(r[1],r[2])) for r in subset]
        signal_count=sum(p is not None and combined5.choice(json.loads(r[2][p[0]]),1.,'quality')[0] is not None for r,p in paired)
        lines.append(f'{asset}: {len(observed)} окон общего журнала, {len(subset)} с новыми свежими кадрами, пригодных пар {sum(p is not None for _,p in paired)}, сигналов после маршрута {signal_count}.')
        delay=[r[4]-r[1]/1000-300 for r in observed if r[4] is not None and r[4]>=r[1]/1000+300]
        if delay:lines.append(f'  Официальный итог записан {len(delay)}/{len(observed)}; медиана после конца окна {statistics.median(delay):.0f}с (время получения, не задержка заявки).')
        lines.append('  Воронка отдельных сигналов (фиксированные $9, без портфеля): сигнал / исполнимо по двум кадрам → по второму.')
        for name,kind in (("v1","v1"),("Отскок","bounce"),("Разворот","protected"),("Режимы","route"),("График 5m","chart")):
            count=strict=actual=0
            for r,p in paired:
                if p is None:continue
                first=json.loads(r[2][p[0]])
                selector=(lambda f:fill5audit._side(f,'chart')) if kind=='chart' else (lambda f:combined5.choice(f,1.,kind))
                if selector(first)[0] is None:continue
                count+=1
                exact={t:r[2][t] for t in p}
                args=dict(depth=True,retry_fresh=True,signal=selector,min_cost=.27,protect_on_pair=True,strict_depth=True)
                strict+=int(fill5audit.entry(r[1],exact,9,**args)[0] is not None)
                actual+=int(fill5audit.entry(r[1],exact,9,**args,reference_only=True,protect_growth=None)[0] is not None)
            lines.append(f'    {name}: {count} / {strict} → {actual}')


        for name,growth,execute,wait in [('Контроль',False,False,False),('Рост ≤2¢',True,False,False),('Исполнение',True,True,False),('Исполнение + расчёт',True,True,True)]:
            r=replay(subset,now,asset,execution=execute,wait=wait,growth=growth,
                     end_at=retirement.end_at('quality5:'+asset,name,END))
            lines.append(f'{retirement.label("quality5:"+asset,name,now)}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            if r.skips:lines.append('  Отказы: '+', '.join(f'{k} {v}' for k,v in r.skips.most_common()))
            for e in r.events[-2:]:
                tm=datetime.fromtimestamp(e.stamp/1000,vol5.LOCAL).strftime('%d.%m %H:%M:%S')
                result='вход' if e.kind=='open' else f'${e.pnl:+.2f}'
                lines.append(f'  {tm} {e.side.upper()} {result}, ставка ${e.stake:.2f}, цена {e.cost*100:.2f}¢')
    lines.append('Раздельные портфели, не складывать; реальные ордера отсутствуют.')
    return '\n'.join(lines)
