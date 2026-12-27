"""Frozen forward-only BTC PAPER confirmation timing study.

Two independent virtual portfolios on the dense, causal snapshot journal.
No changes to live execution, previously recorded entries, or settlement.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
from itertools import groupby
import json
from .report_decode import decode as decode_snapshot
from pathlib import Path
import sqlite3
import statistics

from . import adaptive5, chart5, vol5

START = int(datetime(2026, 12, 27, 1, 30, tzinfo=vol5.LOCAL).timestamp())
END = START + 48 * 3600
DELAYS = (("Контроль 5–12с", 5000, 12000), ("Быстрое 2–4с", 2000, 4000))


def enrolled(epoch, asset="BTC"):
    return asset == "BTC" and START <= epoch < END


def payload(samples, t):
    try:
        obj = decode_snapshot(samples[t])
        return obj if isinstance(obj,dict) else {}
    except (KeyError, TypeError, ValueError):
        return {}


def pair(start, samples, minimum, maximum):
    """Same first chronological fresh chart frame; no price/outcome selection."""
    times = sorted(samples)
    first = next((t for t in times if 75000 <= t < 80000
                  and isinstance(payload(samples,t).get("chart5"), dict)
                  and payload(samples,t)["chart5"].get("v") == chart5.VERSION
                  and vol5._frame(payload(samples,t),start+t)), None)
    if first is None:
        return None
    return next(((first,t) for t in times if minimum <= t-first <= maximum
                 and vol5._frame(payload(samples,t),start+t,start+first+minimum)),None)


def enter(start, samples, stake, minimum, maximum):
    chosen = pair(start,samples,minimum,maximum)
    if chosen is None:
        return None,"нет пары снимков"
    f = payload(samples,chosen[0])["chart5"]
    trade,reason = adaptive5.entry(start,samples,stake,
        classifier=lambda _:chart5.control_signal(f),
        selected_pair=chosen,confirmation_ms=minimum)
    if trade and stake/trade[1] < chart5.MIN_COST-1e-12:
        return None,"итоговая цена ниже 27¢"
    return trade,reason


def rows_for(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        raw = db.execute("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
         FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o ON f.slug=o.slug AND f.end_ts=o.end_ts
         WHERE f.asset='BTC' AND f.end_ts>=? AND f.end_ts<=? AND f.observed_ms<=?
         ORDER BY f.end_ts,f.slug,f.observed_ms""", (START+300,min(END,now+300),now*1000)).fetchall()
    result=[]
    for _,g in groupby(raw,key=lambda row:row[1]):
        group=list(g); asset,slug,end,_,_,winner,known=group[0]
        if not enrolled(end-300,asset) or slug!=f'btc-updown-5m-{end-300}':
            continue
        start=(end-300)*1000
        winner=winner.lower() if winner and known and end<=known<=now else None
        result.append((asset,start,{row[3]-start:row[4] for row in group},winner,known if winner else None))
    return result


def compare(rows,now):
    rows=[(a,s,{t:v for t,v in w.items() if s+t<=now*1000},o,k)
          for a,s,w,o,k in rows if enrolled(s//1000,a)]
    variants=[]
    for title,minimum,maximum in DELAYS:
        selector=lambda s,w:pair(s,w,minimum,maximum)
        usable=sum(selector(s,w) is not None for _,s,w,*_ in rows)
        audit={}
        r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=True,
            start_at=START,end_at=END,market_asset="BTC",
            adaptive_entry=lambda s,w,k:enter(s,w,k,minimum,maximum),
            pair_selector=selector,exact_pair=True,collect_events=True,audit=audit)
        variants.append((title,usable,r,audit))
    common=sum(all(pair(s,w,lo,hi) for _,lo,hi in DELAYS) for _,s,w,*_ in rows)
    return len(rows),common,variants


def report(path,now):
    lines=['BTC 5m · ускоренное подтверждение · отдельный PAPER',
           '27.12 01:30 – 29.12 01:30 Челябинск; два независимых $300, ставка 3%, одна позиция, дневная защита 6%.',
           'Тот же разворот /chart5, цена 27–70¢ после комиссии и +2¢, та же глубина и подтверждение. Только интервал 5–12с против 2–4с; свежие независимые кадры, без подбора по цене или исходу. История не меняется.']
    if now<START:
        return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400:
        return '\n'.join(lines+['Журнал мог быть очищен.'])
    rows=rows_for(path,now)
    n,common,variants=compare(rows,now)
    lines += [f'Новых записанных окон {n}; пары есть у обоих {common}.']
    for title,usable,r,_ in variants:
        delays=[(e.entered-e.start)/1000 for e in r.events if e.kind=='open']
        timing=f' · медиана входа {statistics.median(delays):.2f}с от начала окна' if delays else ''
        lines += [f'  {title}: {adaptive5.summary(r.closed)} · входов {sum(r.modes.values())} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
                  f'    Пригодных пар {usable}/{n}{timing}. Пропуски: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)) or 'нет')]
    lines += ['Новые окна завершены.' if now>=END else 'Принимаются новые окна.',
              'Виртуальные портфели; скорость реального исполнения не измеряется. Реальных ордеров нет.']
    return '\n'.join(lines)
