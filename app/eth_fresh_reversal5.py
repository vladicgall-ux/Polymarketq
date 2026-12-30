"""Forward ETH-only PAPER trial: sparse observations vs first fresh pair.

The reversal is identical to the BTC baseline. Its volatility is the ratio
of ETH's previous 15 one-minute log-return RMS to the prior-window RMS,
calculated by vol5.signal using ETH's consecutive bars and the completed
first minute; no outcome calibration, price targeting or historical rewrites.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
from itertools import groupby
from pathlib import Path
import sqlite3

from . import paper_roi_audit, adaptive5, bounce5, btc_fresh_reversal5 as btc, dense5read, vol5

START = int(datetime(2026,12,30,8,0,tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2027,1,10,12,0,tzinfo=vol5.LOCAL).timestamp())
LABEL = 'ETH 5m · редкие снимки / свежий поток · независимый PAPER'


def enrolled(epoch, asset):
    return asset == 'ETH' and START <= epoch < END


def rows_for(path, now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        sparse = [r for r in vol5._windows(db, now, since=START+300,
                    until=min(END+1,now+301),include_known=True) if enrolled(r[1]//1000,r[0])]
        raw = list(dense5read.records(db,START+300,min(END,now+300),now,asset='ETH'))
    dense = []
    for _,g in groupby(raw,key=lambda row:row[1]):
        group = list(g); asset,slug,end,_,_,winner,known = group[0]
        if not enrolled(end-300,asset) or slug != f'eth-updown-5m-{end-300}':
            continue
        start = (end-300)*1000
        winner = winner.lower() if winner and known and end<=known<=now else None
        dense.append((asset,start,{row[3]-start:row[4] for row in group},winner,known if winner else None))
    return sparse,dense


def _entry(start, samples, stake):
    # Same feature version and execution guard as legacy BTC comparison.
    if bounce5.feature_for(samples,start,(start+max(samples)+999)//1000) is None:
        return None,'нет соответствующих признаков'
    return bounce5.protected_reverse(start,samples,stake)


def compare(sparse,dense,now):
    def keyed(rows):
        return {s:({t:v for t,v in w.items() if s+t<=now*1000},
                    o if o in vol5.SIDES and k is not None and s//1000+300<=k<=now else None,
                    k if o in vol5.SIDES and k is not None and s//1000+300<=k<=now else None)
                for a,s,w,o,k in rows if enrolled(s//1000,a) and s<=now*1000}
    old,new = keyed(sparse),keyed(dense)
    rows = ([],[])
    counts = Counter()
    # Both portfolios use the same enrolled window calendar. A missing sparse
    # pair or dense pair must not suppress the other arm's observed entry.
    # No missing frame or settlement ever gets synthesized to create a trade.
    for s in sorted(old.keys() | new.keys()):
        w,o,k = old.get(s,({},None,None))
        v,x,y = new.get(s,({},None,None))
        if s not in old:
            o,k = x,y
        p,q = vol5.select(sorted(w)),btc.dense_pair(s,v)
        pairs = (btc.cut(w,p),btc.cut(v,q))
        counts['windows'] += 1
        counts['sparse_pairs'] += bool(p)
        counts['fresh_pairs'] += bool(q)
        valid = [bool(pair and bounce5.feature_for(pair,s,now) is not None) for pair in pairs]
        counts['sparse_features'] += valid[0]
        counts['fresh_features'] += valid[1]
        if all(valid):
            counts['common'] += 1
            a,ar = _entry(s,pairs[0],3.)
            b,br = _entry(s,pairs[1],3.)
            counts['both' if a and b else 'fresh' if b else 'sparse' if a else 'neither'] += 1
            if b and not a: counts['fresh_reason:'+str(ar)] += 1
        for arm,pair in zip(rows,pairs):
            arm.append(('ETH',s,pair,o,k))
    variants = []
    for name,lane in zip(('ETH редкие снимки','ETH свежий поток'),rows):
        # No portfolio risk pause in this new PAPER cohort. Technical and
        # price/volatility protection remains in _entry, same for both arms.
        r = adaptive5._replay(lane,now,adaptive=True,dynamic=True,protected=False,
            start_at=START,end_at=END,market_asset='ETH',
            adaptive_entry=_entry,paper_stake_percent=1,disable_loss_streak=True,
            collect_events=True)
        variants.append((name,r))
    return len(old),len(new),counts,variants


def report(path,now):
    stamp=lambda t:datetime.fromtimestamp(t,vol5.LOCAL).strftime('%d.%m %H:%M')
    lines=[LABEL,
           f'{stamp(START)} – {stamp(END)} UTC+5; 2 отдельных виртуальных $300, ставка 1% от свободного баланса, одна позиция; без финансовой паузы.',
           'Один и тот же защищённый разворот; нормировка волатильности по предшествующим минутам ETH (0,8/1,2), первая завершённая минута, без подбора по результату. Первый кадр 75–79с, второй через 5–12с; оба стакана не старше 2с, +2¢, комиссия, не менее 9 акций и вся ставка на лучшем ask, ask от 20¢ и итоговая цена не выше 70¢, рост ask <1¢, высокая волатильность исключена.',
           'Одинаковый календарь новых наблюдений. Ни одна пара не заменяется при отказе; отсутствие пары у одного варианта не удаляет наблюдение другого.']
    if now<START: return '\n'.join(lines+['До начала теста.'])
    if now>=START+13*86400: return '\n'.join(lines+['Журнал мог быть очищен.'])
    a,b,c,variants=compare(*rows_for(path,now),now)
    lines += [f'Новых записанных окон {c["windows"]}; редкие {a}, плотные {b}. Пары: {c["sparse_pairs"]}/{c["fresh_pairs"]}; с необходимыми признаками: {c["sparse_features"]}/{c["fresh_features"]}; общих {c["common"]}.',
              f'Фикс. $3 на общих окнах (не сделки): оба {c["both"]}, только свежая {c["fresh"]}, только редкая {c["sparse"]}, ни один {c["neither"]}.']
    if c['fresh']:
        lines.append('  Причины отказов редкой пары: '+', '.join(f'{k[13:]}: {v}' for k,v in c.items() if k.startswith('fresh_reason:')))
    for name,r in variants:
        lines += [f'  Новый ETH PAPER 1% · {name}: {adaptive5.summary(r.closed)} · входов {len(r.closed)+int(r.opened is not None)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',
                  '    Отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common()) or 'нет')]
        lines.append(paper_roi_audit.summarize_result(r))
    return '\n'.join(lines+['Новые окна принимаются.' if now<END else 'Новые окна завершены; ожидание официальных исходов.',
                           'Раздельные портфели, не складывать; реальные ордера отсутствуют.'])
