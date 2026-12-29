"""Frozen, independent BTC/ETH PAPER study of completed five-minute candle bodies.
Uses contiguous existing Binance 1m bars; no extra feed requests or live orders.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from . import adaptive5, vol5, paper_epoch5
from . import paper_retirement as retirement
from .execution import PAPER_BAND, fee_per_share, in_band

START = int(datetime(2026, 12, 22, 15, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400
VERSION = 1
MIN_COST = .27


def features(bars, start):
    base = adaptive5.features(bars, start)
    if base is None or start % 300:
        return None
    # 11 complete 5m bodies, strictly before the current contract opens.
    # The closed first minute is a separate confirmation; never the live tail.
    try:
        prior = bars[-57:-2]
        if len(prior) != 55 or any(r['t'] != start-3300+i*60 for i,r in enumerate(prior)):
            return None
        bodies = [math.log(prior[i+4]['c']/prior[i]['o']) for i in range(0,55,5)]
        scale = math.sqrt(sum(x*x for x in bodies[:-2])/9)
        if not math.isfinite(scale) or scale <= 0 or not all(math.isfinite(x) for x in bodies):
            return None
        return {'v':VERSION,'state':base['state'],'prev5':bodies[-2]/scale,
                'last5':bodies[-1]/scale,'body1':base['body']}
    except (KeyError, ValueError, TypeError, OverflowError, ZeroDivisionError):
        return None


def classify(feat):
    try:
        if feat['v'] != VERSION or feat['state'] not in vol5.STATES:
            return None,'нет признаков графика 5m'
        a,b,c = (feat[k] for k in ('prev5','last5','body1'))
        if not all(math.isfinite(x) for x in (a,b,c)):
            return None,'некорректные признаки'
        if feat['state'] == 'high':
            return None,'высокая волатильность'
        if a*b <= 0 or min(abs(a),abs(b)) < .5 or abs(b) < 1:
            return None,'нет двух направленных свечей 5m'
        if abs(c) < .5:
            return None,'слабая первая минута'
        return ('up' if c>0 else 'down'), ('продолжение 5m' if c*b>0 else 'отскок 5m')
    except (KeyError, TypeError, ValueError):
        return None,'нет признаков графика 5m'


def feature_for(samples, start, now):
    pair = vol5.select(sorted(samples))
    if not pair or start+pair[1] > now*1000:
        return None
    try:
        f = decode_snapshot(samples[pair[0]]).get('chart5')
        return f if isinstance(f,dict) and f.get('v')==VERSION else None
    except (ValueError,TypeError,AttributeError):
        return None


def entry(start,samples,stake):
    f = feature_for(samples,start,(start+300000)//1000)
    return fill(start,samples,stake,lambda _:classify(f))


def control_signal(f):
    try:
        if f['state']=='high': return None,'высокая волатильность'
        c=f['body1']
        if not math.isfinite(c) or c==0: return None,'нет направления'
        return ('down' if c>0 else 'up'),'разворот контроль'
    except (KeyError,TypeError,ValueError):
        return None,'нет признаков графика 5m'


def control(start,samples,stake,*,max_ask_growth=.02):
    # Existing reversal signal, with the same book checks, confirmation and cost.
    return fill(start,samples,stake,lambda _:control_signal(feature_for(samples,start,(start+300000)//1000)),max_ask_growth=max_ask_growth)


def fill(start,samples,stake,classifier,*,max_ask_growth=.02):
    trade,reason=adaptive5.entry(start,samples,stake,classifier=classifier,max_ask_growth=max_ask_growth)
    if trade and stake/trade[1] < MIN_COST-1e-12:
        return None,"итоговая цена ниже 27¢"
    return trade,reason


def price_depth_detail(start, samples):
    """Explain an existing price/depth rejection; never select a new quote.

    This mirrors the gate applied by vol5.entries to the original side and
    two selected frames. It is called only after control actually rejects on
    that gate. No outcomes, portfolio changes or relaxed eligibility.
    """
    try:
        t,u=vol5.select(sorted(samples))
        first,second=decode_snapshot(samples[t]),decode_snapshot(samples[u])
        f=first['chart5']
        i=2 if f['body1']>0 else 0
        a=vol5._frame(first,start+t)
        b=vol5._frame(second,start+u,start+t+5000)
        fee=first['fee_schedule']
        rate,exponent=fee
        if not (a and b and fee==second.get('fee_schedule') and 0<=rate<=1 and 0<exponent<math.inf):
            return 'некорректная комиссия/кадр'
        for no,frame in enumerate((a,b),1):
            up,_,down,_=frame
            if not (0<up<1 and 0<down<1 and 1-1e-9<=up+down<=1.03+1e-9):
                return f'кадр {no}: сумма UP+DOWN вне 100–103¢'
        if b[i] > a[i]+.020000001:
            return 'рост ask больше 2¢'
        for no,frame in enumerate((a,b),1):
            ask,size=frame[i:i+2]
            price=ask+.02
            cost=price+fee_per_share(price,fee)
            if not vol5.SIZE<=size<math.inf:
                return f'кадр {no}: лучший уровень менее 9 или некорректный объём'
            if not in_band(ask,cost,PAPER_BAND):
                reason='ask ниже 20¢' if ask<PAPER_BAND[0]-1e-12 else 'цена с расходами выше 70¢' if cost>PAPER_BAND[1]+1e-12 else 'некорректная цена с расходами'
                return f'кадр {no}: {reason}'
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return 'некорректные данные'
    return 'не классифицировано — проверка кода'


def control_audit_lines(raw, common, audit, now, details=None):
    """Describe first recorded replay verdicts without simulating extra entries."""
    reasons = Counter(reason for reason in audit.values() if reason is not None)
    missing = len(raw) - len(common)
    pending = len(common) - len(audit)
    opened = sum(reason is None for reason in audit.values())
    def counts(values):
        return ', '.join(f'{reason}: {n}' for reason,n in values.most_common()) or 'нет'
    recent = [(stamp, reason) for stamp,reason in audit.items()
              if (now-7200)*1000 <= stamp <= now*1000]
    recent_excluded = sum((now-7200)*1000 <= row[1] <= now*1000 for row in raw) - sum((now-7200)*1000 <= row[1] <= now*1000 for row in common)
    lines = [f'    Аудит контроля BTC (первая причина на окно): входов {opened}, пропусков {sum(reasons.values())}, исключено без пары/признаков {missing}, ещё не проверено {pending}.',
            '    Причины за весь тест: '+counts(reasons),
            f'    Последние 2ч (по началу окна): проверено {len(recent)}, входов {sum(r is None for _,r in recent)}, исключено без пары/признаков {recent_excluded}; '+counts(Counter(r for _,r in recent if r is not None)),
            '    Последние 5 решений: '+('; '.join(f'{datetime.fromtimestamp(t/1000,vol5.LOCAL):%d.%m %H:%M} {r or "вход"}' for t,r in sorted(audit.items())[-5:]) or 'нет')]
    if details is not None:
        recent_details=Counter(reason for stamp,reason in details.items() if (now-7200)*1000<=stamp<=now*1000)
        lines.append('    Расшифровка цена/глубина за 2ч (подмножество отказов): '+counts(recent_details))
        lines.append('    Расшифровка цена/глубина за весь тест: '+counts(Counter(details.values())))
    return lines


def report(path,now):
    lines=['BTC и ETH · тела закрытых свечей 5m · PAPER',
           '22.12 15:00 – 29.12 15:00 Челябинск. $300 на вариант и актив, 3%, одна позиция.',
           'Две направленные закрытые свечи 5m; первая закрытая минута подтверждает продолжение/отскок. Без порога 15m.',
           'Те же снимки 5–12 с, комиссия, +2¢, итоговая цена 27–70¢, защита 6%. Сравнение на общих новых окнах.']
    if now<START: return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400: return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows=list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    for asset in ('BTC','ETH'):
        raw=[r for r in rows if r[0]==asset and START*1000<=r[1]<END*1000]
        common=[r for r in raw if feature_for(r[2],r[1],now) is not None]
        lines.append(f'{asset}: {len(raw)} окон, общих с признаками {len(common)}.')
        for label, fn in [('Контроль',control),('График 5m',entry)]:
            audit = {} if asset=='BTC' and label=='Контроль' else None
            details={} if audit is not None else None
            evaluate=fn
            if details is not None:
                def evaluate(start,samples,stake):
                    result=control(start,samples,stake)
                    if result[1]=='условия цены/глубины':
                        details[start]=price_depth_detail(start,samples)
                    return result
            r=adaptive5.replay(common,now,adaptive=True,dynamic=True,protected=True,start_at=START,end_at=retirement.end_at('chart5:'+asset,label,END),
                                adaptive_entry=evaluate,market_asset=asset,collect_events=True,audit=audit,paper_epoch=True,epoch_entry=fn)
            lines.append(f'  {retirement.label("chart5:"+asset,label,now)}: {adaptive5.summary(r.closed)} · свободно ${r.balance:.2f} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
            lines.extend(paper_epoch5.row(r,f'{asset} {label}',adaptive5.summary))
            if r.modes: lines.append('    Режимы: '+', '.join(f'{k}: {v}' for k,v in r.modes.items()))
            if audit is not None:
                before=lambda data: [row for row in data if row[1]<paper_epoch5.START*1000] if getattr(r,'epoch_split',False) else data
                lines.extend(control_audit_lines(before(raw),before(common),audit,now,details))
            if label=='График 5m' and r.skips: lines.append('    Пропуски: '+', '.join(f'{k}: {v}' for k,v in r.skips.most_common(4)))
    return '\n'.join(lines+['Окна принимаются.' if now<END else 'Новые окна завершены.','Только журнал; реальные ордера отсутствуют.'])
