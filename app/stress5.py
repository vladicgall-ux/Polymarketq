"""Prospective high-volatility / cheap-contract PAPER study.

The same first-minute reversal signal and book confirmation as the previously
reported BTC chart control. Six independent arms (normal vs high volatility,
three price bands), each with 5-loss protection and a separate 6% control. No global price-band or strategy changes. No real orders.
"""
from collections import Counter
import json
import math
import statistics
import sqlite3

from . import adaptive5, chart5, protection_fix5, vol5
from .execution import fee_per_share

START=protection_fix5.START
END=protection_fix5.END
VARIANTS=(
    ("Обычная · исходный диапазон",False,"base"),
    ("Обычная · ask <10¢",False,"cheap"),
    ("Обычная · ask 10–<27¢ и итог <27¢",False,"mid"),
    ("Высокая · исходный диапазон",True,"base"),
    ("Высокая · ask <10¢",True,"cheap"),
    ("Высокая · ask 10–<27¢ и итог <27¢",True,"mid"),
)


def entry(start,samples,stake,*,high,band):
    if band not in ("base","cheap","mid"):raise ValueError("invalid test band")
    pair=vol5.select(sorted(samples))
    if not pair:return None,"нет пары снимков"
    t,u=pair
    try:
        first,second=json.loads(samples[t]),json.loads(samples[u])
        f=first.get("chart5")
        if not isinstance(f,dict) or f.get("v")!=chart5.VERSION or f.get("state") not in vol5.STATES:
            return None,"нет признаков графика 5m"
        if (f["state"]=="high")!=high:return None,"другой режим волатильности"
        c=f["body1"]
        if type(c) not in (int,float) or not math.isfinite(c) or c==0:return None,"нет направления"
        side="down" if c>0 else "up" # identical to the BTC-chart control
        i=0 if side=="up" else 2
        a,b=vol5._frame(first,start+t),vol5._frame(second,start+u,start+t+5000)
        fee=first.get("fee_schedule")
        if not a or not b or not fee or fee!=second.get("fee_schedule"):return None,"стаканы или комиссия"
        rate,expo=fee
        if not (0<=rate<=1 and 0<expo<math.inf and math.isfinite(stake) and stake>0):
            return None,"комиссия или ставка"
        for up,_,dn,_ in (a,b):
            if not (0<up<1 and 0<dn<1 and 1-1e-9<=up+dn<=1.03+1e-9):
                return None,"сумма UP+DOWN вне 100–103¢"
        if b[i] > a[i] + .02 + 1e-9:return None,"рост ask больше 2¢"
        costs=[]
        raw_floor=.20 if band=="base" else .01
        for frame in (a,b):
            ask,qty=frame[i:i+2]
            price=ask+.02
            if not raw_floor-1e-12<=ask and band=="base":return None,"ask ниже 20¢"
            if not (raw_floor-1e-12<=ask and 0<price<1):return None,"ask ниже 1¢ или недопустима цена"
            cost=price+fee_per_share(price,fee)
            if not (math.isfinite(cost) and ask<=cost<=.70+1e-12):return None,"итог выше 70¢"
            if not vol5.SIZE<=qty<math.inf:return None,"лучший уровень меньше 9 контрактов"
            costs.append(cost)
        ask=b[i];cost=costs[-1]
        # Classify by actual second frame, never scan later for a cheaper quote.
        if band=="base" and cost<.27-1e-12:return None,"итог ниже 27¢"
        if band=="cheap" and not .01-1e-12<=ask<.10-1e-12:return None,"ask не ниже 10¢"
        if band=="mid" and not (.10-1e-12<=ask<.27-1e-12 and cost<.27-1e-12):
            return None,"ask или итог вне 10–27¢"
        if b[i]/(b[0]+b[2]) < a[i]/(a[0]+a[2])-1e-9:return None,"нет подтверждения стаканом"
        # Require the full stake at the actual best quoted level in both
        # frames, after stress allowance and actual market fee. No hypothetical
        # liquidity, no partial fill, no global PAPER_BAND relaxation.
        for frame,unit_cost in zip((a,b),costs):
            if frame[i+1]*unit_cost+1e-6<stake:return None,"не хватает глубины на полную ставку"
        return (side,stake/cost,start+u,"разворот контроль"),None
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return None,"некорректный снимок"


def report(path,now):
    lines=['PAPER · высокая волатильность и дешёвые контракты BTC · 6 сочетаний × 2 защиты',
           '26.12 09:45 – 28.12 09:45 Челябинск; новые окна. $300 каждый, 3%, одна позиция. Основная защита: 5 официально закрытых убытков подряд — до следующего местного дня, серия сбрасывается победой; до срабатывания переносится через полночь. Отдельно контроль дневной 6%; новая защита допускает больший риск.',
           'Сигнал лидера BTC 5m: разворот первой закрытой минуты, подтверждение двумя стаканами через 5–12с; рост ask ≤2¢, надбавка +2¢ к цене каждого контракта, фактическая комиссия, полная ставка на лучшем уровне. Изменяем только режим и диапазон.',
           'Исходный диапазон: ask обоих кадров ≥20¢, итог 27–70¢. Дешёвый ask 1–<10¢: итог может быть >10¢ из-за расходов. Средний ask 10–<27¢: итог <27¢. Пересекающиеся исходные варианты не суммировать.']
    if now<START:return '\n'.join(lines+['Ожидаем первое новое окно.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен.'])
    try:rows=protection_fix5.rows_for(path,now)
    except sqlite3.Error:
        return '\n'.join(lines+['Журнал недоступен.'])
    counts=Counter()
    for _,start,samples,*_ in rows:
        try:
            t,u=vol5.select(sorted(samples))
            if start+u>now*1000:continue
            state=json.loads(samples[t])["chart5"]["state"]
            if state in vol5.STATES:counts[state]+=1
        except (ValueError,KeyError,TypeError,IndexError):continue
    lines.append(f'Новых окон {len(rows)}; режимы: '+(', '.join(f'{k} {v}' for k,v in counts.items()) or 'нет признаков')+'.')
    for label,high,band in VARIANTS:
        for guard_label,streak in (("5 убытков",True),("контроль 6%",False)):
            audit={}
            r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=not streak,loss_streak=streak,start_at=START,end_at=END,
                adaptive_entry=lambda s,w,k:entry(s,w,k,high=high,band=band),
                collect_events=True,audit=audit)
            trades=[e for e in r.events if e.kind=="open"];closed=[e for e in r.events if e.kind=="close"]
            lines.append(f'{label} · {guard_label}: {adaptive5.summary(r.closed)} · входов {len(trades)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            if trades:
                lines.append(f'  Итоговая цена после расходов: <10¢ {sum(e.cost<.10 for e in trades)}, 10–<27¢ {sum(.10<=e.cost<.27 for e in trades)}; медиана {statistics.median(e.cost for e in trades)*100:.2f}¢.')
            if closed:
                total=sum(e.stake for e in closed);shares=sum(e.stake/e.cost for e in closed)
                lines.append(f'  Частота побед {sum(e.pnl>0 for e in closed)/len(closed):.1%}; усреднённое пороговое p по контрактам {total/shares:.1%} (не прогноз вероятности).')
            if streak:
                g=r.loss_streak
                lines.append(f'  Серия убытков {g.losses}, максимум {g.max_losses}; пауза {"да" if g.stopped_day else "нет"}; отказов защитой {r.skips["пауза после 5 убытков подряд"]}.')
            if r.skips:lines.append('  Отказы: '+', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)))
    lines.append('Раздельные PAPER-портфели; доходность не гарантируется. Реальных ордеров нет.')
    return '\n'.join(lines)
