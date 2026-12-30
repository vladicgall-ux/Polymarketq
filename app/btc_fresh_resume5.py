"""Independent forward extension of the two historical BTC PAPER 1% arms.

The original report and cutoff remain untouched. Both variants use the exact
legacy matched-window gate and chronological pair selection; only the new
calendar and independent virtual balance differ. No orders or state writes.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
from itertools import groupby
from pathlib import Path
import sqlite3

from . import paper_roi_audit, adaptive5, bounce5, btc_fresh_reversal5 as original, dense5read, vol5

# Candidate only: move START forward if activation cannot be verified before it.
START = int(datetime(2026,12,30,8,0,tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2027,1,10,12,0,tzinfo=vol5.LOCAL).timestamp())
LABEL = 'BTC 5m · продолжение редких снимков и свежей пары · независимый PAPER'


def enrolled(epoch, asset):
    return asset == 'BTC' and START <= epoch < END


def rows_for(path, now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        sparse=[r for r in vol5._windows(db,now,since=START+300,
                until=min(END+1,now+301),include_known=True) if enrolled(r[1]//1000,r[0])]
        raw=list(dense5read.records(db,START+300,min(END,now+300),now,asset='BTC'))
    dense=[]
    for _,g in groupby(raw,key=lambda row:row[1]):
        group=list(g); asset,slug,end,_,_,winner,known=group[0]
        if not enrolled(end-300,asset) or slug!=f'btc-updown-5m-{end-300}':
            continue
        start=(end-300)*1000
        winner=winner.lower() if winner and known and end<=known<=now else None
        dense.append((asset,start,{row[3]-start:row[4] for row in group},winner,known if winner else None))
    return sparse,dense


def compare(sparse,dense,now):
    def keyed(rows):
        return {s:(a,s,{t:v for t,v in w.items() if s+t<=now*1000},
                    o if o in vol5.SIDES and k is not None and s//1000+300<=k<=now else None,
                    k if o in vol5.SIDES and k is not None and s//1000+300<=k<=now else None)
                for a,s,w,o,k in rows if enrolled(s//1000,a) and s<=now*1000}
    old,new=keyed(sparse),keyed(dense)
    pairs=[]; counts=Counter()
    for start in sorted(old.keys() & new.keys()):
        a,s,w,o,k=old[start]; _,_,v,_,_=new[start]
        p=vol5.select(sorted(w)); q=original.dense_pair(start,v)
        x,y=original.cut(w,p),original.cut(v,q)
        counts['sparse_pairs']+=bool(p); counts['fresh_pairs']+=bool(q)
        # Same common-window gate as the prior profitable 1% arms.
        if not (p and q and bounce5.feature_for(x,s,now) is not None
                and bounce5.feature_for(y,s,now) is not None):
            continue
        pairs.append(((a,s,x,o,k),(a,s,y,o,k)))
        ax,ar=bounce5.protected_reverse(s,x,3.)
        by,br=bounce5.protected_reverse(s,y,3.)
        counts['both' if ax and by else 'fresh' if by else 'sparse' if ax else 'neither']+=1
        if by and not ax:counts['fresh_reason:'+str(ar)]+=1
    variants=[]
    for label,i in (('BTC редкие снимки — продолжение',0),('BTC свежая пара — продолжение',1)):
        r=adaptive5._replay([p[i] for p in pairs],now,adaptive=True,dynamic=True,
                protected=False,start_at=START,end_at=END,market_asset='BTC',
                adaptive_entry=bounce5.protected_reverse,paper_stake_percent=1,
                disable_loss_streak=True,collect_events=True)
        variants.append((label,r))
    return len(old),len(new),len(pairs),counts,variants


def report(path,now):
    stamp=lambda t:datetime.fromtimestamp(t,vol5.LOCAL).strftime('%d.%m %H:%M')
    lines=[LABEL,
        f'{stamp(START)} – {stamp(END)} UTC+5; два новых виртуальных $300, ставка 1%, одна позиция, без финансовой паузы. Прежняя статистика отдельно.',
        'Те же условия: общие окна обеих пар, хронологическая первая пара, защищённый разворот, свежие стаканы, комиссия, глубина, +2¢, рост ask <1¢, высокая волатильность исключена. Пропущенные окна не восстанавливаются задним числом.']
    if now<START:return '\n'.join(lines+['До начала теста.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    a,b,p,c,variants=compare(*rows_for(path,now),now)
    elapsed=max(0,(min(now,END)-START)//300)
    lines += [f'Прошло полных календарных окон {elapsed}; записано редких {a}, плотных {b}, общих с признаками {p}.',
              f'Фикс. $3 на общих окнах (не сделки): оба {c["both"]}, только свежая {c["fresh"]}, только редкая {c["sparse"]}, ни один {c["neither"]}.']
    if c['fresh']:
        lines.append('  Причины отказов редкой пары: '+', '.join(f'{k[13:]}: {v}' for k,v in c.items() if k.startswith('fresh_reason:')))
    for name,r in variants:
        lines.extend([f'  Новый BTC PAPER 1% · {name}: {adaptive5.summary(r.closed)} · входов {len(r.closed)+int(r.opened is not None)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
            '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common()) or 'нет')])
        lines.append(paper_roi_audit.summarize_result(r))
    return '\n'.join(lines+['Новые окна принимаются.' if now<END else 'Новые окна завершены; ожидание официальных исходов.',
        'Раздельные портфели, не складывать; реальные ордера отсутствуют.'])
