"""Prospective independent PAPER test of a known frame-selection mismatch.

Original portfolios remain frozen. New arms differ ONLY in frame selection
inside the protection check; no higher slippage, no looser risk, no live
orders. Same original market_log snapshots and official outcome timestamps.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3

from . import adaptive5, fill5audit, vol5

START=int(datetime(2026,12,26,9,45,tzinfo=vol5.LOCAL).timestamp())
END=START+48*3600


def enrolled(start):
    return START <= start < END


def rows_for(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        return [r for r in vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True)
                if r[0]=='BTC' and enrolled(r[1]//1000)]


def compare(rows,now,kind):
    # Pre-portfolio diagnostic is on causal frames only. Both arms may decline.
    changes=Counter()
    # Protect callers beyond the DB iterator too: future samples cannot be
    # used even in the counterfactual or change window selection.
    rows=[(asset,start,{t:raw for t,raw in samples.items() if start+t<=now*1000},winner,known)
          for asset,start,samples,winner,known in rows if asset=="BTC" and enrolled(start//1000)]
    for _,start,available,*_ in rows:
        pair=fill5audit.fresh_pair(start,available)
        ordinary=vol5.select(sorted(available))
        if not pair or not ordinary or pair==ordinary:continue
        changes['different']+=1
        old,_=fill5audit.entry(start,available,9.,kind=kind,depth=True,retry_fresh=True)
        fixed,_=fill5audit.entry(start,available,9.,kind=kind,depth=True,retry_fresh=True,protect_on_pair=True)
        changes['reject_pass' if old is None and fixed is not None else 'pass_reject' if old is not None and fixed is None else 'same']+=1
    portfolios=[]
    for consistent in (False,True):
        audit={}
        r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=True,start_at=START,end_at=END,
            adaptive_entry=lambda s,w,k:fill5audit.entry(s,w,k,kind=kind,depth=True,retry_fresh=True,protect_on_pair=consistent),
            pair_selector=fill5audit.fresh_pair,collect_events=True,audit=audit)
        portfolios.append((r,audit))
    return changes,portfolios


def state_coverage(rows,now):
    strict=valid=seen=0
    for _,start,samples,*_ in rows:
        # Count only a fixed chronological first observation; not best of window.
        pair=fill5audit.fresh_pair(start,{t:v for t,v in samples.items() if start+t<=now*1000})
        if not pair:continue
        try:
            b=json.loads(samples[pair[0]]).get("kraken_bbo")
            if not isinstance(b,dict) or b.get("proxy_only") is not True:continue
            if b.get("state_method")!="receive_clock_bbo_state_max_age_3s":continue
            seen+=1
            seconds=b.get("state_coverage_s");price=b.get("state_twap60_usd")
            p=b.get("proxy_twap60_usd")
            strict+=int(b.get("coverage_seconds")==60 and type(p) in (float,int) and math.isfinite(p) and p>0)
            valid+=int(seconds==60 and type(price) in (float,int) and math.isfinite(price) and price>0)
        except (ValueError,TypeError,KeyError,AttributeError):continue
    return seen,strict,valid


def report(path,now):
    lines=['PAPER · новое исправление защиты свежей пары · отдельный forward BTC',
           '26.12 09:45 – 28.12 09:45 Челябинск. $300 на вариант, ставка 3%, одна позиция, дневная защита 6%; одинаковые цены, комиссии, +2¢, глубина. Ничего не меняет в старых портфелях.']
    if now<START:return '\n'.join(lines+['Ожидаем первое новое окно.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен.'])
    try:rows=rows_for(path,now)
    except sqlite3.Error:return '\n'.join(lines+['Журнал недоступен.'])
    lines.append(f'Новых окон BTC: {len(rows)}.')
    for label,kind in (("Защищённый разворот","protected"),("Адаптивные режимы","route")):
        changes,variants=compare(rows,now,kind)
        lines.append(f'{label} · разные пары {changes["different"]}, прежний отказ → допуск {changes["reject_pass"]}, прежний допуск → отказ {changes["pass_reject"]}, совпало {changes["same"]} (фикс. $9, не сделки).')
        for title,(r,audit) in zip(("Старое несогласованное правило","Защита по фактической паре"),variants):
            lines.append(f'  {title}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            if r.skips:lines.append('    Пропуски: '+', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)))
    n,strict,weighted=state_coverage(rows,now)
    lines.append(f'Kraken BBO независимое наблюдение (первые фиксированные кадры, новый код): окон {n}; строго 60/60 обновлений {strict}; условный proxy состояния по времени получения ≤3с {weighted}. Не официальный исход, не сигнал.')
    lines.append('Не складывать портфели. Реальных ордеров нет.')
    return '\n'.join(lines)
