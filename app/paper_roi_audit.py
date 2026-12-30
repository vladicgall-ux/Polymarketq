"""Read-only PAPER attribution and common-observation accuracy.

No entry/sizing rule changes, no accounts or orders. The cost comes from the
original closed event (stake/shares), not a newly estimated fill.
"""
from collections import Counter
from math import fsum, isfinite, sqrt


def _mean(vals):
    return fsum(vals)/len(vals) if vals else None


def summarize_result(result):
    closed = list(result.closed)
    settled = [e for e in result.events if e.kind == 'close']
    n = len(closed)
    if n == 0:
        return '    Аудит доходности: нет закрытых сделок.'
    positive = [p for _, _, p, _ in closed if p > 0]
    negative = [p for _, _, p, _ in closed if p < 0]
    stake = fsum(x[1] for x in closed)
    net = fsum(x[2] for x in closed)
    def usd(x): return f'${x:+.2f}' if x is not None else 'нет'
    # Event costs include the modeled spread reserve and fee. No fee breakout
    # can be inferred from that event alone. Use settled records only.
    consistent = len(settled)==n and all(
        e.stamp==c[0] and abs(e.stake-c[1])<1e-8 and e.pnl is not None
        and abs(e.pnl-c[2])<1e-8 and isfinite(e.cost) and 0<e.cost<1
        and e.stake>0 for e,c in zip(settled,closed))
    cost = (f'{100*stake/fsum(e.stake/e.cost for e in settled):.2f}¢'
            if consistent else 'нет подтверждённых событий')
    gain = fsum(positive); loss = -fsum(negative)
    pf = f'{gain/loss:.2f}' if loss>0 else ('нет убытков' if gain>0 else 'не измерен')
    return (f'    Аудит доходности: выигрыш {usd(_mean(positive))}, проигрыш {usd(_mean(negative))} в среднем; '
            f'net/закрытие {usd(net/n)}; прибыль/убыток {pf}; '
            f'средняя полная стоимость входа (с расходами, по акциям) {cost}; '
            f'сумма виртуальных ставок ${stake:.2f}; комиссия отдельно не выделена.')


def wilson(k,n):
    if not n:return None
    p=k/n; z=1.959963984540054; den=1+z*z/n
    center=(p+z*z/(2*n))/den
    half=z*sqrt(p*(1-p)/n+z*z/(4*n*n))/den
    return max(0.,center-half),min(1.,center+half)


def direction_observations(windows,now,slot_for,signal,assets,*,since=None):
    """One fixed first snapshot per market, matched on midpoint and reversal.
    Unlike flow2 diagnostic, no completeness restriction on flow; no order
    signal, no trade/cost simulation, no outcome-based selection.
    """
    lines=['PAPER · расширенный аудит направления, без искусственной выборки по flow2 (это наблюдения, не сделки).']
    for asset in assets:
        c=Counter();seen=set();brier=0.
        for w in windows:
            if w.asset!=asset or (since is not None and w.start<since*1000):continue
            if w.start in seen: raise ValueError('duplicate direction observation')
            seen.add(w.start);c['total']+=1
            if 0 not in w.frames:c['missing']+=1;continue
            t,raw=w.frames[0]
            if not (w.start<=t<=now*1000 and slot_for(w.start//1000,t/1000)==0):c['bad_frame']+=1;continue
            if not (w.winner in ('up','down') and type(w.known) is int and w.start+300000<=w.known*1000<=now*1000):c['unknown']+=1;continue
            p=(raw.get('probabilities') or {}).get('book_mid')
            if not isinstance(p,(int,float)) or isinstance(p,bool) or not isfinite(p) or not 0<=p<=1 or p==.5:c['no_mid']+=1;continue
            base,_=signal(raw.get('features') or {})
            if base not in ('up','down'):c['no_base']+=1;continue
            mid='up' if p>.5 else 'down'
            c['matched']+=1;c['mid']+=mid==w.winner;c['base']+=base==w.winner
            c['agree']+=mid==base
            if mid!=base:
                c['disagree']+=1;c['mid_on_disagree']+=mid==w.winner
            brier+=(p-float(w.winner=='up'))**2
        n=c['matched']
        def stat(k):
            if not n:return 'нет'
            lo,hi=wilson(k,n)
            return f'{k}/{n} ({100*k/n:.1f}%; 95% ДИ {lo:.0%}–{hi:.0%})'
        lines.append(f'{asset}: общих известных {n}/{c["total"]}; разворот {stat(c["base"])}; mid {stat(c["mid"])}; Brier mid {brier/n:.4f}' if n else f'{asset}: общих известных 0/{c["total"]}; точность не измерена.')
        lines.append(f'  Исключено: нет кадра {c["missing"]}, неверная фаза {c["bad_frame"]}, исход неизвестен {c["unknown"]}, mid не определён {c["no_mid"]}, разворот не определён {c["no_base"]}; совпали {c["agree"]}, разошлись {c["disagree"]}.')
    return lines
