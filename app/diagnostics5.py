"""Read-only descriptive PAPER diagnostics; never used by decision code."""
from collections import Counter
from contextlib import closing
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3
import statistics

from . import adaptive5, bounce5, chart5, eth_bounce5, fill5audit, fresh5, vol5
from . import paper_retirement as retirement

START = fill5audit.START
END = min(fill5audit.END, chart5.END)
SIDES = ('up', 'down')


def number(value):
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    except (OverflowError, TypeError):
        return False


def timestamp_status(seen, stamp):
    if seen is None:
        return 'нет метки'
    if not number(seen) or seen <= 0 or seen > stamp:
        return 'ошибка метки'
    if stamp-seen > 2000:
        return 'устарел'
    return 'свежий'


def best(levels, *, bid=False):
    if levels is None:
        return 'нет данных', None
    if not isinstance(levels, (list, tuple)):
        return 'некорректный', None
    if not levels:
        return 'пустой', None
    # Validate and select in one pass; no second traversal or per-level map.
    best_price = None
    for level in levels:
        if not isinstance(level,(list,tuple)) or len(level)!=2:
            return 'некорректный',None
        price,qty=level
        if not number(price) or not number(qty) or not 0<price<1 or qty<=0:
            return 'некорректный',None
        if best_price is None or (price>best_price if bid else price<best_price):
            best_price=price
    return 'уровни',best_price


def quote(payload, stamp, side):
    """Classify each book independently and only compare two known fresh halves."""
    asks = payload.get('book_seen_ms')
    bids = payload.get('bid_snapshot')
    ask_seen = asks.get(side) if isinstance(asks,dict) else None
    bid_frame = bids.get(side) if isinstance(bids,dict) else None
    bid_seen, bid_levels = bid_frame if isinstance(bid_frame,(list,tuple)) and len(bid_frame)==2 else (None,None)
    at,bt=timestamp_status(ask_seen,stamp),timestamp_status(bid_seen,stamp)
    al,ask=best(payload.get(side+'_asks'))
    bl,bid=best(bid_levels,bid=True)
    if at!='свежий' or bt!='свежий' or al!='уровни' or bl!='уровни':
        return at,bt,al,bl,'не сопоставимы',None,None
    market='пересечён' if bid > ask+1e-9 else 'заперт' if abs(bid-ask)<=1e-9 else 'чистый'
    return at,bt,al,bl,market,abs(ask_seen-bid_seen),(ask+bid)/2


def describe_quotes(rows, asset, source):
    counts=Counter(); skews=[]; calibration=[]; n=0
    for a,start,samples,winner,known in rows:
        if a!=asset or not START*1000 <= start < END*1000:continue
        fresh_keys=sorted(t for t in samples if 75_000<=t<80_000)
        calibration_frame=fresh_keys[0] if fresh_keys else None
        for t,raw in samples.items():
            if not 75_000<=t<=91_999:continue
            n+=1
            try:
                payload=decode_snapshot(raw)
                if not isinstance(payload,dict):raise ValueError('not an object')
            except (TypeError,ValueError):
                counts['повреждённые записи']+=1;continue
            mids=[]
            for side in SIDES:
                at,bt,al,bl,state,skew,mid=quote(payload,start+t,side)
                counts['ask '+at]+=1;counts['bid '+bt]+=1
                counts['ask уровни '+al]+=1;counts['bid уровни '+bl]+=1
                counts[state]+=1
                if skew is not None:skews.append(skew)
                if state=='чистый':mids.append(mid)
            if len(mids)==2:
                counts['оба чистые']+=1
                if t==calibration_frame and winner in SIDES and known is not None and known*1000>=start+300_000 and sum(mids)>0:
                    p=mids[0]/sum(mids)
                    calibration.append((p,float(winner=='up')))
    lines=[f'{asset} · {source}: кадров {n}; обе стороны чистые {counts["оба чистые"]}; половин рынка ×2.',
           f'  Ask: свежих {counts["ask свежий"]}, старых {counts["ask устарел"]}, без/ошибка метки {counts["ask нет метки"]+counts["ask ошибка метки"]}, пустых {counts["ask уровни пустой"]}, нет/ошибка уровней {counts["ask уровни нет данных"]+counts["ask уровни некорректный"]}.',
           f'  Bid: свежих {counts["bid свежий"]}, старых {counts["bid устарел"]}, без/ошибка метки {counts["bid нет метки"]+counts["bid ошибка метки"]}, пустых {counts["bid уровни пустой"]}, нет/ошибка уровней {counts["bid уровни нет данных"]+counts["bid уровни некорректный"]}.',
           f'  Сопоставимые пары одной стороны: обычных {counts["чистый"]}, crossed {counts["пересечён"]}, locked {counts["заперт"]}; не сопоставимы {counts["не сопоставимы"]}; битых кадров {counts["повреждённые записи"]}.']
    if skews:lines.append(f'  Разница меток bid/ask: медиана {statistics.median(skews):.0f}мс; >500мс {sum(x>500 for x in skews)}/{len(skews)}.')
    if calibration:
        brier=statistics.mean((p-y)**2 for p,y in calibration)
        lines.append(f'  Описательная проверка mid UP/(UP+DOWN), только первый кадр 75–79с и известный исход: N={len(calibration)}, Brier={brier:.3f}. Не оценка торговли/доходности.')
    return lines


def replay_variant(data, now, asset, *, fn, start, end, pair=None, protected=True, audit=None):
    cohort={r[1]:r for r in data if r[0]==asset and start*1000<=r[1]<end*1000}
    result=adaptive5.replay(data,now,adaptive=True,dynamic=True,protected=protected,
        start_at=start,end_at=end,adaptive_entry=fn,market_asset=asset,collect_events=True,pair_selector=pair,audit=audit)
    opening={e.start:e for e in result.events if e.kind=='open'}
    closed={e.start:e for e in result.events if e.kind=='close'}
    return cohort,opening,closed


def blocked_windows(cohort, audit, fn):
    """Explain a recorded first-stage rejection without releasing any balance.
    The existing entry check is called for a hypothetical fixed $9 solely to
    classify its pre-portfolio conditions, with no outcome input and no new P/L.
    The result does not imply a fill or a valid portfolio action.
    """
    occupied = eligible = 0
    other = Counter()
    for start, reason in audit.items():
        if reason != 'предыдущая позиция не рассчитана' or not START*1000 <= start < END*1000:
            continue
        occupied += 1
        row = cohort.get(start)
        if row is None:
            other['нет журнала'] += 1
            continue
        trade, rejection = fn(start, row[2], 9.)
        if trade is not None:
            eligible += 1
        else:
            other[rejection or 'не прошли условия'] += 1
    return occupied, eligible, other


def recorded_ask(row, event):
    """Best ask recorded at actual entry frame, not the fill price."""
    try:
        raw=row[2][event.entered-event.start]
        state,px=best(decode_snapshot(raw)[event.side+'_asks'])
        return px if state=='уровни' else None
    except (ValueError,TypeError,KeyError,AttributeError):return None


def overlap(a,b):
    ac,ao,ak=a;bc,bo,bk=b
    common={s for s in ac.keys() & bc.keys() if START*1000<=s<END*1000}
    ma,mb=ao.keys()&common,bo.keys()&common
    both=ma&mb; same={s for s in both if ao[s].side==bo[s].side}
    exact=0
    for s in same:
        ea,eb=ao[s],bo[s]; xa,xb=recorded_ask(ac[s],ea),recorded_ask(bc[s],eb)
        exact+=int(ea.entered==eb.entered and xa is not None and xb is not None and math.isclose(xa,xb,abs_tol=1e-9,rel_tol=0.) and math.isclose(ea.cost,eb.cost,abs_tol=1e-9,rel_tol=0.))
    ca,cb=ak.keys()&common,bk.keys()&common
    return (len(common),len(ma),len(mb),len(ma-mb),len(mb-ma),len(same),len(both-same),exact,len(ca),sum(ak[s].pnl for s in ca),len(cb),sum(bk[s].pnl for s in cb))


def compare(raw, now, asset):
    # Reconstruct each existing PAPER account from its original cohort and start
    # date, then compare event sets only on common observed windows.
    chart=[r for r in raw if r[0]==asset and chart5.START*1000<=r[1]<chart5.END*1000 and chart5.feature_for(r[2],r[1],now) is not None]
    bounce=[r for r in raw if r[0]==asset and bounce5.feature_for(r[2],r[1],now) is not None]
    v={}; blocked={}
    def variant(name, data, **kw):
        audit={}
        v[name]=replay_variant(data,now,asset,audit=audit,**kw)
        blocked[name]=blocked_windows(v[name][0],audit,kw['fn'])
    variant('График контроль',chart,fn=chart5.control,start=chart5.START,end=chart5.END)
    variant('График',chart,fn=chart5.entry,start=chart5.START,end=retirement.end_at('chart5:'+asset,'График 5m',chart5.END))
    if asset=='BTC':
        variant('Разворот',bounce,fn=bounce5.protected_reverse,start=bounce5.ROUTE_START,end=bounce5.END)
        variant('Разворот свежая пара',bounce,fn=lambda s,w,k:fill5audit.entry(s,w,k,kind='protected',depth=True,retry_fresh=True),start=fill5audit.START,end=fill5audit.END,pair=fill5audit.fresh_pair)
        variant('Отскок',bounce,fn=bounce5.entry,start=bounce5.START,end=bounce5.END)
        variant('Режимы',bounce,fn=bounce5.routed_entry,start=bounce5.ROUTE_START,end=retirement.end_at('bounce5','Адаптивные режимы',bounce5.END))
        variant('v1 (/bounce5)',bounce,fn=adaptive5.entry,start=bounce5.START,end=bounce5.END,protected=False)
        pairs=[('График контроль','Разворот'),('График контроль','Разворот свежая пара'),('Разворот','Разворот свежая пара'),('Отскок','Разворот'),('Режимы','Разворот'),('v1 (/bounce5)','Отскок')]
    else:
        variant('Отскок',bounce,fn=bounce5.entry,start=eth_bounce5.START,end=eth_bounce5.END)
        pairs=[('График контроль','График'),('График контроль','Отскок')]
    lines=[f'{asset} · входы на общих окнах (с 22.12 18:00; исходные портфели):']
    for x,y in pairs:
        n,ma,mb,ua,ub,same,opp,exact,ca,pa,cb,pb=overlap(v[x],v[y])
        lines.append(f'  {x} / {y}: окон {n}; входов {ma}/{mb}, уникальных {ua}/{ub}; одинаковая сторона {same}, противоположная {opp}, совпало время+ask+полная цена за контракт {exact}. Закрыто {ca}/{cb}, P/L ${pa:+.2f}/${pb:+.2f}.')
    lines.append(f'{asset} · занятые предыдущей позицией окна с 22.12 18:00 (заявок нет):')
    lines.append('  Занято / из них прошли только проверку сигнала и цены при фиксированных $9. Без проверки баланса/дневного лимита; не считаем упущенные сделки или P/L.')
    for name,(occupied,eligible,other) in blocked.items():
        suffix=', '.join(f'{reason}: {n}' for reason,n in other.most_common())
        lines.append(f'  {name}: {occupied}/{eligible}'+(f'; остальные: {suffix}' if suffix else '')+'.')
    return lines


def report(path, now):
    lines=['PAPER · качество котировок и совпадение входов',
           'Диагностика, не новый тест/стратегия. С 22.12 18:00 до 26.12 12:00 Челябинск; свежий журнал начинается 23.12 00:25.',
           'Bid и ask проверены по независимым меткам ≤2с. Только записанные кадры 75–91с; отсутствующий bid может быть отфильтрован при записи, а не отсутствовать на бирже.']
    if now<START:return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>END+6*86400:return '\n'.join(lines+['Журнал может быть частично очищен; сравнение исходных портфелей недоступно.'])
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
            raw=list(vol5._windows(db,now,since=bounce5.START+300,until=min(max(chart5.END,bounce5.END)+300,now+301),include_known=True))
        fresh=fresh5.rows(path,now)
    except sqlite3.Error:return '\n'.join(lines+['Журнал недоступен.'])
    for asset in ('BTC','ETH'):
        lines+=describe_quotes(raw,asset,'обычный журнал')
        lines+=describe_quotes(fresh,asset,'журнал свежих ask (отобранные кадры)')
        delays=[r[4]-r[1]/1000-300 for r in raw if r[0]==asset and fresh5.START*1000<=r[1]<END*1000 and r[4] is not None]
        if delays:
            delays.sort();p90=delays[math.ceil(.9*len(delays))-1]
            lines.append(f'{asset} · официальные исходы Gamma, N={len(delays)}: медиана получения {statistics.median(delays):.0f}с после конца, P90 {p90:.0f}с, >75с {sum(x>75 for x in delays)}.')
        else:lines.append(f'{asset} · официальные исходы Gamma: новых меток пока нет.')
        lines+=compare(raw,now,asset)
    lines+=['Задержка Gamma — от конца окна до записи ответа, не время биржи; WS market_resolved пока не измеряется (поток предыдущего рынка закрывается при переходе). Независимые REST /v2/resolutions и /v2/tokens не подключены: при отдельной проверке 23.12 получен HTTP 403.',
            'P/L указан отдельно по закрытым сделкам каждого исходного портфеля, после расходов модели. Не суммировать эти пересекающиеся тесты. Реальных ордеров нет.']
    return '\n'.join(lines)
