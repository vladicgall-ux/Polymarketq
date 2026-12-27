"""Forward-only paired BTC PAPER study: ask confirmation vs bid quality.
No orders; no older windows; fixed signal, costs, timing and risk rules.
"""
from contextlib import closing
from datetime import datetime
from itertools import groupby
import math
from pathlib import Path
import sqlite3

from . import adaptive5, fast_chart5, vol5
from .report_decode import decode as decode_snapshot

START = int(datetime(2026, 12, 27, 16, 40, tzinfo=vol5.LOCAL).timestamp())
END = START + 48*3600
MAX_SPREAD = .02


def enrolled(epoch, asset="BTC"):
    return asset == "BTC" and START <= epoch < END


def pair(start, samples):
    return fast_chart5.pair(start,samples,5000,12000)


def bid(payload, side, stamp, earliest=0):
    """Only recorded, fresh, non-crossed and positive displayed liquidity."""
    try:
        seen, levels = payload["bid_snapshot"][side]
        if (type(seen) not in (int,float) or not math.isfinite(seen)
                or not earliest <= seen <= stamp or stamp-seen>2000):
            return None
        if not levels or len(levels)>10:
            return None
        if any(type(p) not in (int,float) or type(q) not in (int,float)
               or not (0<p<1 and 0<q<math.inf) for p,q in levels):
            return None
        if any(a[0]<=b[0] for a,b in zip(levels,levels[1:])):
            return None
        ask = payload[side+"_asks"][0][0]
        if not math.isfinite(ask) or not 0<ask<1 or levels[0][0]>ask+1e-12:
            return None
        return float(levels[0][0]),float(ask-levels[0][0])
    except (TypeError,KeyError,IndexError,ValueError,AttributeError):
        return None


def entry(start,samples,stake,*,quality=False):
    base,reason=fast_chart5.enter(start,samples,stake,5000,12000)
    if base is None or not quality:
        return base,reason
    t,u=pair(start,samples)
    first,second=(decode_snapshot(samples[x]) for x in (t,u))
    side=base[0]
    a=bid(first,side,start+t)
    b=bid(second,side,start+u,start+t+5000)
    if a is None or b is None:
        return None,"нет свежего непротиворечивого bid"
    if max(a[1],b[1])>MAX_SPREAD+1e-12:
        return None,"спред выше 2¢"
    if b[0]<a[0]-1e-12:
        return None,"bid снизился"
    return base,None


def rows_for(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        raw = db.execute("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
          FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o ON f.slug=o.slug AND f.end_ts=o.end_ts
          WHERE f.asset='BTC' AND f.end_ts>=? AND f.end_ts<=? AND f.observed_ms<=?
          ORDER BY f.end_ts,f.slug,f.observed_ms""",(START+300,min(END,now+300),now*1000)).fetchall()
    result=[]
    for _,g in groupby(raw,key=lambda row:row[1]):
        group=list(g); asset,slug,end,_,_,winner,known=group[0]
        if not enrolled(end-300,asset) or slug!=f'btc-updown-5m-{end-300}':
            continue
        winner=winner.lower() if winner and known and end<=known<=now else None
        start=(end-300)*1000
        result.append((asset,start,{row[3]-start:row[4] for row in group},winner,known if winner else None))
    return result


def compare(rows,now):
    visible=[(a,s,{t:v for t,v in w.items() if s+t<=now*1000},o,k)
             for a,s,w,o,k in rows if enrolled(s//1000,a)]
    variants=[]
    for label,flag in (("Контроль ask",False),("Качество bid+spread",True)):
        r=adaptive5.replay(visible,now,adaptive=True,dynamic=True,protected=True,
            start_at=START,end_at=END,market_asset="BTC",
            adaptive_entry=lambda s,w,k:entry(s,w,k,quality=flag),
            pair_selector=pair,exact_pair=True,collect_events=True)
        variants.append((label,r))
    return len(visible),sum(pair(s,w) is not None for _,s,w,*_ in visible),variants


def report(path,now):
    lines=['BTC 5m · качество подтверждения · новый PAPER',
           '27.12 16:40 – 29.12 16:40 Челябинск; 2 независимых $300, ставка 3%, одна позиция, дневная защита 6%.',
           'Одна свежая пара 5–12с, прежний разворот/27–70¢/комиссия/+2¢. Кандидат требует свежий bid, спред ≤2¢ и отсутствие снижения bid; цены/исходы не используются для выбора пары.']
    if now<START:
        return '\n'.join(lines+['Ожидает начала.'])
    if now>=END+12*86400:
        return '\n'.join(lines+['Журнал мог быть очищен.'])
    n,paired,variants=compare(rows_for(path,now),now)
    lines += [f'Новых окон {n}; пар {paired}.']
    for label,r in variants:
        lines += [f'  {label}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
                  '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)) or 'нет')]
    lines.append('Только виртуальные результаты; не доказательство улучшения ROI.')
    return '\n'.join(lines)
