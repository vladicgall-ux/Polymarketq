"""Forward-only PAPER price-band / slippage sensitivity of BTC chart control.
No orders, account access, changes to original strategies, or outcome-based
quote selection. The extra slippage is charged in full as a stress cost.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from . import adaptive5, chart5, vol5
from . import paper_retirement as retirement
from .execution import fee_per_share

START = int(datetime(2026,12,25,12,30,tzinfo=vol5.LOCAL).timestamp())
END = START + 2*86400
VARIANTS = (("Контроль 27–70¢ / +2¢",.20,.27,.02),
            ("10–70¢ / +2¢",.10,.10,.02),
            ("10–70¢ / +6¢",.10,.10,.06),
            ("10–70¢ / +8¢",.10,.10,.08))


def entry(start,samples,stake,*,raw_min,final_min,slip):
    # Frozen baseline uses the original implementation verbatim.
    if (raw_min,final_min,slip)==(.20,.27,.02):
        return chart5.control(start,samples,stake)
    pair=vol5.select(sorted(samples))
    if not pair: return None,'нет пары снимков'
    t,u=pair
    try:
        first,second=decode_snapshot(samples[t]),decode_snapshot(samples[u])
        f=first['chart5']
        if f['state']=='high': return None,'высокая волатильность'
        c=f['body1']
        if not math.isfinite(c) or c==0: return None,'нет направления'
        side='down' if c>0 else 'up'
        i=0 if side=='up' else 2
        a=vol5._frame(first,start+t)
        b=vol5._frame(second,start+u,start+t+5000)
        fee=first.get('fee_schedule')
        if not a or not b or not fee or fee!=second.get('fee_schedule'):
            return None,'стаканы или комиссия'
        rate,exponent=fee
        if not (0<=rate<=1 and 0<exponent<math.inf): return None,'комиссия'
        if not math.isfinite(stake) or stake<=0: return None,'некорректная ставка'
        # Same quote geometry, two observations, first fixed frame and
        # confirmation as chart5.control. Only band and growth/cost vary.
        for up,_,down,_ in (a,b):
            if not (0<up<1 and 0<down<1 and 1-1e-9<=up+down<=1.03+1e-9):
                return None,'сумма UP+DOWN вне 100–103¢'
        if b[i] > a[i] + slip + 1e-9: return None,'рост ask выше допуска'
        costs=[]
        for frame in (a,b):
            ask,size=frame[i:i+2]
            price=ask+slip
            if not (raw_min-1e-12<=ask and 0<price<1): return None,'ask вне диапазона'
            cost=price+fee_per_share(price,fee)
            if not (math.isfinite(cost) and ask<=cost and cost<=.70+1e-12):
                return None,'цена с расходами выше 70¢'
            if not (vol5.SIZE<=size<math.inf): return None,'лучший уровень меньше 9 контрактов'
            costs.append(cost)
        if b[i]/(b[0]+b[2]) < a[i]/(a[0]+a[2])-1e-9:
            return None,'нет подтверждения стаканом'
        # Both best levels must cover the whole hypothetical stake, including
        # the stressed price and actual fee per contract. No partial fills.
        for frame,cost in zip((a,b),costs):
            if frame[i+1]*cost+1e-6<stake: return None,'не хватает глубины на ставку'
        if costs[-1]<final_min-1e-12: return None,'итоговая цена ниже минимума'
        return (side,stake/costs[-1],start+u,'разворот контроль'),None
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return None,'некорректный снимок'


def report(path,now):
    lines=['BTC 5m · диапазон цены и проскальзывание · отдельный PAPER',
           '25.12 12:30 – 27.12 12:30 Челябинск; только новые окна.',
           '$300 на вариант, ставка 3%, одна позиция, дневная защита 6%; одинаковый сигнал/снимки/комиссия, полный объём.',
           'Запас +2/+6/+8¢ одновременно как допуск роста ask и консервативная надбавка к цене каждого контракта; не измеренное биржевое проскальзывание.',
           'Контроль ask ≥20¢, итог ≥27¢; кандидаты ask и итог ≥10¢; итог с расходами всегда ≤70¢.']
    if now<START: return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400: return '\n'.join(lines+['Журнал мог быть очищен.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        raw=list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    rows=[r for r in raw if r[0]=='BTC' and START*1000<=r[1]<END*1000]
    common=[r for r in rows if chart5.feature_for(r[2],r[1],now) is not None]
    lines.append(f'Новых BTC окон {len(rows)}, общих пригодных {len(common)}.')
    for name,raw_min,final_min,slip in VARIANTS:
        audit={}
        r=adaptive5.replay(retirement.chart_price_rows(name,common),now,adaptive=True,dynamic=True,protected=True,start_at=START,end_at=retirement.chart_price_end(name,END,now),
            adaptive_entry=lambda s,w,k:entry(s,w,k,raw_min=raw_min,final_min=final_min,slip=slip),
            market_asset='BTC',collect_events=True,audit=audit)
        lines.append(f'{retirement.chart_price_label(name,now)}: {adaptive5.summary(r.closed)} · входов {sum(v is None for v in audit.values())} · открыто {int(r.opened is not None)} · свободно ${r.balance:.2f} · просадка ${r.dd:.2f}')
        if name in retirement.RESUMED_PRICE and now>=retirement.RESUME:
            lines.append(f'  После возобновления: {sum(v is None for k,v in audit.items() if k>=retirement.RESUME*1000)} входов; предыдущие сделки сохранены.')
        if r.skips: lines.append('  Отказы: '+', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)))
        for e in r.events[-2:]:
            tm=datetime.fromtimestamp(e.stamp/1000,vol5.LOCAL).strftime('%d.%m %H:%M:%S')
            lines.append(f'  {tm} {e.side.upper()} · {"вход" if e.kind=="open" else f"итог ${e.pnl:+.2f}"} · ставка ${e.stake:.2f} · цена {e.cost*100:.2f}¢')
    lines.append('Окна принимаются.' if now<END else 'Новые входы завершены; ожидание официальных исходов.')
    from . import stress5
    lines.append(stress5.report(path,now))
    return '\n'.join(lines+['Только журнал, независимые виртуальные портфели. Реальных ордеров нет.'])
