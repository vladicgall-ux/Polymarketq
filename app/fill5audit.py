"""Read-only PAPER execution funnel and isolated forward depth comparison.
Existing decisions remain unchanged. Candidate changes only the top-of-book
quantity requirement to complete execution through the ten archived levels.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3
import statistics

from . import adaptive5, bounce5, chart5, eth_bounce5, reverse5_sessions, vol5
from . import paper_retirement as retirement
from .execution import PAPER_BAND, fee_per_share, in_band, simulate_buy

START = int(datetime(2026, 12, 22, 18, tzinfo=vol5.LOCAL).timestamp())
END = bounce5.END  # same feature logging as existing BTC/ETH trials


def _side(first, kind):
    feat = first.get('adaptive5')
    if kind == 'chart':
        side, reason = chart5.classify(first.get('chart5'))
        return side, reason, True, False
    if kind in ('protected', 'route'):
        # Match protected_reverse and routed_entry.
        if kind == 'route':
            _, reason = adaptive5.classify(feat)
            if reason in ('нет новых признаков','некорректные признаки','защита высокой волатильности'):
                return None, reason, True, True
        vol = first.get('vol5')
        if kind == 'protected' or feat['state'] == 'calm':
            if not vol or vol[1] not in vol5.SIDES:
                return None, 'нет направления первой минуты', False, True
            if vol[0] == 'high':
                return None, 'высокая волатильность', False, True
            side = 'down' if vol[1]=='up' else 'up'
            return side, 'тихий рынок: разворот' if kind=='route' else 'разворот', False, True
        side, reason = bounce5.route_classifier(feat)
        return side, reason, True, True
    classifier = bounce5.classify if kind=='bounce' else adaptive5.classify
    side, reason = classifier(feat)
    return side, reason, True, False


def fresh_pair(start,samples):
    """Retry only stale/missing frame, not a rejected signal or price.
    The second observation must still be inside the original 5–12s delay.
    Chronological first valid frame, no future outcome access.
    """
    times=sorted(samples)
    t=next((x for x in times if 75000<=x<80000),None)
    if t is None:return None
    try:
        if not vol5._frame(decode_snapshot(samples[t]),start+t):return None
        for u in times:
            if 5000<=u-t<=12000 and vol5._frame(decode_snapshot(samples[u]),start+u,start+t+5000):
                return t,u
    except (ValueError,TypeError,KeyError,IndexError):return None
    return None


def entry(start, samples, stake, *, kind='bounce', depth=False, audit=None, retry_fresh=False,
          signal=None, min_cost=None, protect_on_pair=False, reference_only=False,
          protect_growth=.01, strict_depth=False):
    """No outcome is used. Return only fully filled PAPER positions."""
    def fail(reason):
        if audit is not None: audit[reason] += 1
        return None, reason
    pair = fresh_pair(start,samples) if retry_fresh else vol5.select(sorted(samples))
    if not pair: return fail('нет пары снимков')
    t,u=pair
    try:
        first,second = decode_snapshot(samples[t]),decode_snapshot(samples[u])
        side,mode,confirmation,protect = signal(first) if signal is not None else _side(first,kind)
        if side is None: return fail('сигнал: '+mode)
        if audit is not None: audit['сигнал прошёл'] += 1
        a,b = vol5._frame(first,start+t),vol5._frame(second,start+u,start+t+5000)
        if not a or not b: return fail('несвежие стаканы')
        fee = first.get('fee_schedule')
        if not fee or fee != second.get('fee_schedule'): return fail('комиссия')
        rate,expo=fee
        if not (0<=rate<=1 and 0<expo<math.inf): return fail('комиссия')
        for up,_,down,_ in (a,b):
            if not (0 < up < 1 and 0 < down < 1 and 1-1e-9 <= up+down <= 1.03+1e-9):
                return fail('сумма UP+DOWN вне 100–103¢')
        if reference_only and any(not (0<q<math.inf) for q in (a[1],a[3],b[1],b[3])):
            return fail('некорректный объём опорной котировки')
        i=0 if side=='up' else 2
        if b[i] > a[i] + .020000001: return fail('рост ask больше 2¢')
        for frame in ((b,) if reference_only else (a,b)):
            ask,qty=frame[i:i+2]
            price=ask+.02
            cost = price+fee_per_share(price,fee)
            if not in_band(ask,cost,PAPER_BAND) or (min_cost is not None and not reference_only and cost < min_cost-1e-12):
                return fail('цена с расходами вне диапазона')
            if not depth and not (vol5.SIZE<=qty<math.inf):
                return fail('лучший уровень меньше 9 контрактов')
        if confirmation and b[i]/(b[0]+b[2]) < a[i]/(a[0]+a[2])-1e-9:
            return fail('нет подтверждения стаканом')
        if protect:
            if protect_on_pair:
                # The protection must use precisely the frames of this candidate.
                vol = first.get('vol5')
                rejection = ('нет данных для защиты' if not vol or vol[0] not in vol5.STATES
                             else 'высокая волатильность' if vol[0]=='high'
                             else 'цена ухудшилась на ≥1¢' if protect_growth is not None and b[i]-a[i]>=protect_growth-1e-9 else None)
            else:
                rejection = reverse5_sessions.protection(samples,side)
            if rejection: return fail(rejection)
        if depth:
            # Work with at most ten already recorded levels; do not make liquidity up.
            books=[]
            for p in ((second,) if reference_only else (first,second)):
                book=p[side+'_asks'][:10]
                if (not book or any(not(0<px<1 and 0<q<math.inf) for px,q in book)
                        or (strict_depth and any(x[0]>=y[0] for x,y in zip(book,book[1:])))):
                    return fail('некорректные уровни стакана')
                books.append(book)
        else:
            books=[[b[i:i+2]]] if reference_only else [[a[i:i+2]],[b[i:i+2]]]
        fills=[simulate_buy(book,stake,0.,.02,fee,band=PAPER_BAND) for book in books]
        if not all(fills) or not math.isfinite(fills[-1]['shares']):
            return fail('не хватает глубины на полную ставку')
        if min_cost is not None and any(stake/f['shares'] < min_cost-1e-12 for f in fills):
            return fail('итоговая цена ниже 27¢')
        if kind=='chart' and stake/fills[-1]['shares'] < chart5.MIN_COST-1e-12:
            return fail('итоговая цена ниже 27¢')
        if audit is not None: audit['исполнение прошло'] += 1
        return (side,fills[-1]['shares'],start+u,mode),None
    except (ValueError,KeyError,TypeError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return fail('некорректный снимок')


def fresh_protection_audit(rows, now, kind):
    """Fixed $9 diagnostic on the same recorded fresh pair, no outcomes/portfolio.

    Compare only the protection frame selection, without changing replay.
    A snapshot not yet observed at the report cutoff cannot affect either arm.
    """
    counts = Counter()
    for _, start, samples, *_ in rows:
        if not START*1000 <= start < END*1000:
            continue
        available = {t: raw for t, raw in samples.items() if start+t <= now*1000}
        pair = fresh_pair(start, available)
        ordinary = vol5.select(sorted(available))
        if not pair or not ordinary or pair == ordinary:
            continue
        counts['different_pair'] += 1
        original, original_reason = entry(start, available, 9., kind=kind, depth=True, retry_fresh=True)
        consistent, consistent_reason = entry(start, available, 9., kind=kind, depth=True,
                                              retry_fresh=True, protect_on_pair=True)
        if original is None and consistent is not None:
            counts['old_reject_new_pass'] += 1
        elif original is not None and consistent is None:
            counts['old_pass_new_reject'] += 1
        elif original is None and consistent is None and original_reason != consistent_reason:
            counts['both_reject_different_reason'] += 1
        else:
            counts['same_verdict'] += 1
    return counts


KINDS = (
    ('BTC','Отскок','bounce',bounce5.START),
    ('BTC','Адаптивный v1','v1',bounce5.START),
    ('BTC','Защищённый разворот','protected',bounce5.ROUTE_START),
    ('BTC','Адаптивные режимы','route',bounce5.ROUTE_START),
    ('BTC','График 5m','chart',chart5.START),
    ('ETH','Отскок','bounce',eth_bounce5.START),
    ('ETH','График 5m','chart',chart5.START),
)


def report(path,now):
    if now>=START+13*86400:
        return 'Аудит PAPER: журнал мог быть очищен.'
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows=list(vol5._windows(db,now,since=bounce5.START+300,until=min(END+1,now+301),include_known=True))
    lines=['PAPER · воронка исполнения BTC/ETH',
           'История: диагностика фиксированных $9 на каждое окно, без портфельных ограничений. Это возможности, не сделки.',
           'Отдельный forward с 22.12 18:00 до 26.12 12:00 Челябинск: лучший уровень против 10 уровней и ранней свежей пары; $300, ставка 3%, одна позиция, дневная защита 6%. Сигналы и остальные ограничения сохранены.']
    for asset in ('BTC','ETH'):
        subset=[r for r in rows if r[0]==asset]
        known=[r[4]-r[1]/1000-300 for r in subset if r[4] is not None and r[4]>=r[1]/1000+300]
        paired=[vol5.select(sorted(r[2])) for r in subset]
        taken=[p for p in paired if p is not None]
        bids=0
        for r in subset:
            if r[1]<START*1000:continue
            for key,raw in r[2].items():
                try:
                    snap=decode_snapshot(raw)
                    book=snap.get("bid_snapshot") or {}
                    if any(book.get(side) for side in vol5.SIDES):bids+=1
                except (ValueError,TypeError,AttributeError):continue
        if known:
            sorted_known=sorted(known)
            p90=sorted_known[math.ceil(.9*len(sorted_known))-1]
            lines.append(f'{asset}: известен итог {len(known)}/{len(subset)}; задержка журнала от конца окна: медиана {statistics.median(known):.0f}с, p90 {p90:.0f}с; >75с {sum(x>75 for x in known)}.')
        if taken:
            lines.append(f'  Медиана второго снимка {statistics.median(p[1] for p in taken)/1000:.1f}с после открытия.')
        lines.append(f'  Снимки bid для будущей проверки раннего выхода: {bids}.')
        reference_windows = gamma = twap = both = opening_pairs = agreement = 0
        for r in subset:
            ref_rows = []
            for raw in r[2].values():
                try:
                    ref = decode_snapshot(raw).get("reference5")
                    if isinstance(ref, dict):
                        ref_rows.append(ref)
                except (ValueError, TypeError, AttributeError):
                    continue
            if ref_rows:
                reference_windows += 1
                gamma += int(any(ref.get("gamma_opening") for ref in ref_rows))
                twap += int(any(ref.get("twap_decision") for ref in ref_rows))
                both += int(any(ref.get("gamma_opening") and ref.get("twap_decision") for ref in ref_rows))
                for ref in ref_rows:
                    try:
                        a, b = ref["gamma_opening"], ref["twap_opening"]
                        if a and b:
                            opening_pairs += 1
                            agreement += int(math.isclose(float(a[0]),float(b[1]),rel_tol=0,abs_tol=1e-6))
                            break
                    except (KeyError, TypeError, ValueError, IndexError):
                        continue
        lines.append(f"  Отдельный аудит источника: окон {reference_windows}, официальный старт Gamma {gamma}, свежий TWAP {twap}, оба {both}; старт Gamma и TWAP совпал {agreement}/{opening_pairs}.")

    lines.append('Исторические метки known_ts относятся к прежнему сбору; после исправления время записывается по фактическому получению ответа.')
    for asset,label,kind,since in KINDS:
        eligible=[]
        for r in rows:
            if r[0]!=asset or not since*1000 <= r[1]<END*1000:continue
            f = chart5.feature_for(r[2],r[1],now) if kind=='chart' else bounce5.feature_for(r[2],r[1],now)
            if f is not None:eligible.append(r)
        old,new,retry=Counter(),Counter(),Counter()
        for _,s,samples,*_ in eligible:
            entry(s,samples,9.,kind=kind,audit=old)
            entry(s,samples,9.,kind=kind,depth=True,audit=new)
            entry(s,samples,9.,kind=kind,depth=True,audit=retry,retry_fresh=True)
        lines.append(f'\n{asset} · {label} · окон {len(eligible)} · сигналы {old["сигнал прошёл"]} · исполнимо {old["исполнение прошло"]} → {new["исполнение прошло"]} → {retry["исполнение прошло"]}')
        causes=[(k,v) for k,v in old.most_common() if not k.startswith('сигнал') and k!='исполнение прошло']
        if causes:lines.append('  После сигнала: '+', '.join(f'{k} {v}' for k,v in causes))
        if asset=='BTC' and kind in ('protected','route'):
            c=fresh_protection_audit(eligible,now,kind)
            lines.append(f'  Диагностика защиты свежей пары ($9, не портфель): разных пар {c["different_pair"]}; '
                         f'старый отказ → согласованное исполнение {c["old_reject_new_pass"]}; '
                         f'старое исполнение → согласованный отказ {c["old_pass_new_reject"]}; '
                         f'оба отказали, причины различны {c["both_reject_different_reason"]}; одинаковый вердикт {c["same_verdict"]}.')
        if now>=START:
            for tag,depth,retry_fresh in (('Лучший уровень',False,False),('10 уровней',True,False),('10 уровней + свежая пара',True,True)):
                group=f'fill5audit:{asset}:{kind}'
                audit={} if asset=='BTC' and kind=='protected' else None
                r=adaptive5.replay(eligible,now,adaptive=True,dynamic=True,protected=True,start_at=START,end_at=retirement.end_at(group,tag,END),
                    adaptive_entry=lambda s,w,k:entry(s,w,k,kind=kind,depth=depth,retry_fresh=retry_fresh),market_asset=asset,
                    pair_selector=fresh_pair if retry_fresh else None,audit=audit)
                lines.append(f'  {retirement.label(group,tag,now)}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
                if audit is not None: lines.append('    '+retirement.recent(audit,now))
                lines.append(f'    Занято предыдущей: {r.skips["предыдущая позиция не рассчитана"]} · дневной лимит: {r.skips["дневной лимит потери/отдачи пика"]}.')
    if now<START:lines.append('Forward ещё не начался.')
    # New prospective pair-correction is a separate comparison; never rewrite
    # or merge old published portfolio balances.
    from . import protection_fix5
    lines.append(protection_fix5.report(path,now))
    lines.append('Не складывать портфели. Реальных ордеров нет. Доступная глубина не гарантирует реального исполнения.')
    return '\n'.join(lines)
