"""Forward PAPER comparison of the protected reversal on sparse vs fresh frames.

Both portfolios use the exact legacy protected reversal, full stake and daily
risk guard. The candidate substitutes the first chronological fresh dense
pair, never scans for favourable prices or outcomes.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
from itertools import groupby
from pathlib import Path
import sqlite3

from . import adaptive5, bounce5, fast_chart5, vol5

START=int(datetime(2026,12,27,18,20,tzinfo=vol5.LOCAL).timestamp())
END=START+48*3600


def enrolled(epoch,asset):
    return asset=="BTC" and START<=epoch<END


def dense_pair(start,samples):
    return fast_chart5.pair(start,samples,5000,12000)


def cut(samples,pair):
    return {t:samples[t] for t in pair} if pair else {}


def rows_for(path,now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        sparse=[r for r in vol5._windows(db,now,since=START+300,
                 until=min(END+1,now+301),include_known=True) if enrolled(r[1]//1000,r[0])]
        raw=db.execute("""SELECT f.asset,f.slug,f.end_ts,f.observed_ms,f.snapshot,o.winner,o.known_ts
          FROM market_log_fresh5 f LEFT JOIN market_log_outcomes o
          ON f.slug=o.slug AND f.end_ts=o.end_ts WHERE f.asset='BTC'
          AND f.end_ts>=? AND f.end_ts<=? AND f.observed_ms<=?
          ORDER BY f.end_ts,f.slug,f.observed_ms""",(START+300,min(END,now+300),now*1000)).fetchall()
    dense=[]
    for _,g in groupby(raw,key=lambda row:row[1]):
        group=list(g);asset,slug,end,_,_,winner,known=group[0]
        if not enrolled(end-300,asset) or slug!=f'btc-updown-5m-{end-300}':
            continue
        start=(end-300)*1000
        winner=winner.lower() if winner and known and end<=known<=now else None
        dense.append((asset,start,{row[3]-start:row[4] for row in group},winner,known if winner else None))
    return sparse,dense


def compare(sparse,dense,now):
    def keyed(rows):
        return {s:(a,s,{t:v for t,v in w.items() if s+t<=now*1000},o,k)
                for a,s,w,o,k in rows if enrolled(s//1000,a)}
    old,new=keyed(sparse),keyed(dense)
    pairs=[]
    for start in sorted(old.keys() & new.keys()):
        a,s,w,o,k=old[start]; _,_,v,_,_=new[start]
        p=vol5.select(sorted(w));q=dense_pair(start,v)
        x,y=cut(w,p),cut(v,q)
        if not (p and q and bounce5.feature_for(x,s,now) is not None
                and bounce5.feature_for(y,s,now) is not None):
            continue
        # Identical settlement metadata for both variants comes from the
        # sparse authoritative outcome join. Never use outcome to select pairs.
        pairs.append(((a,s,x,o,k),(a,s,y,o,k)))
    # Fixed $9 pre-portfolio comparison; these are opportunities, not trades.
    counts=Counter()
    for x,y in pairs:
        ax,ar=bounce5.protected_reverse(x[1],x[2],9.)
        by,br=bounce5.protected_reverse(y[1],y[2],9.)
        counts['both' if ax and by else 'fresh' if by else 'sparse' if ax else 'neither']+=1
        if by and not ax:counts['fresh_reason:'+str(ar)]+=1
    variants=[]
    for name,i in (('BTC защищённый: редкие снимки',0),('BTC защищённый: свежая пара',1)):
        rows=[p[i] for p in pairs]
        r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=True,
            start_at=START,end_at=END,market_asset='BTC',
            adaptive_entry=bounce5.protected_reverse,collect_events=True)
        variants.append((name,r))
    return len(old),len(new),len(pairs),counts,variants


def report(path,now):
    lines=['BTC 5m · защищённый разворот: свежая пара · отдельный PAPER',
           '27.12 18:20 – 29.12 18:20 Челябинск; 2 независимых $300, ставка 3%, одна позиция, дневная защита 6%.',
           'Оригинальный защищённый разворот; сравниваем первую обычную пару и первую свежую пару 5–12с. Данные не выбираются по цене или исходу. +2¢, комиссия, исходное ограничение роста на 1¢, высокая волатильность запрещена.']
    if now<START:return '\n'.join(lines+['Ожидает начала.'])
    if now>=END+12*86400:return '\n'.join(lines+['Журнал мог быть очищен.'])
    a,b,p,c,variants=compare(*rows_for(path,now),now)
    lines += [f'Окон: обычные {a}, плотные {b}, общих пар {p}.',
              f'Фикс. $9 до портфеля (не сделки): оба {c["both"]}, только свежая {c["fresh"]}, только редкая {c["sparse"]}, ни один {c["neither"]}.']
    if c['fresh']:
        lines.append('  Старые причины у дополнительных допусков: '+', '.join(f'{k[13:]}: {v}' for k,v in c.items() if k.startswith('fresh_reason:')))
    for name,r in variants:
        lines += [f'  {name}: {adaptive5.summary(r.closed)} · входов {sum(r.modes.values())} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
                  '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common()) or 'нет')]
    lines += ['Новые окна завершены.' if now>=END else 'Принимаются новые окна.',
              'Виртуальные результаты; реально исполненные сделки не измерены. Реальных ордеров нет.']
    return '\n'.join(lines)
