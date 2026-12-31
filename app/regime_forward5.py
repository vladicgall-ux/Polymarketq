"""Independent, read-only chronological PAPER experiment. No engine/order integration.

Every decision uses the first recorded frame and the first subsequent frame in a
fixed timing window. Regime-specific experts are selected by preceding official
outcomes only. No account data, API keys, real execution or history alteration.
"""
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
import math
from pathlib import Path
import sqlite3

from . import adaptive5, bid_quality5, vol5
from .execution import PAPER_BAND, simulate_buy, valid_fee_schedule
from .report_decode import decode as decode_snapshot

START = int(datetime(2026, 12, 31, 12, 30, tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2027, 1, 10, 12, 0, tzinfo=vol5.LOCAL).timestamp())
TRAIN_FROM = START - 3*86400
MIN_TRAIN = 40
TRAIN_LIMIT = 120
MIN_IMPROVEMENT = .005
MIN_EDGE = .06
EXPERTS = ('market', 'model', 'model_half', 'momentum', 'reversal')
REGIMES = ('calm', 'trend', 'mixed', 'high')
LABEL = 'Адаптивные режимы v2 · отдельный forward PAPER'


def _clamp(p):
    return min(.99, max(.01, p))


def _read(row):
    try:
        f = decode_snapshot(row['snapshot'])
        stamp = row['observed_ms']
        frame = vol5._frame(f, stamp)
        fee = f.get('fee_schedule')
        bids = [bid_quality5.bid(f, side, stamp) for side in vol5.SIDES]
        if (not frame or not valid_fee_schedule(fee) or not all(bids) or f.get('spot_guard') is not False
                or not all(math.isfinite(x) for x in frame)
                or not (1-1e-9 <= frame[0]+frame[2] <= 1.03+1e-9)):
            return None
        mids = [(a+b[0])/2 for a,b in zip((frame[0],frame[2]),bids)]
        return {'stamp':stamp,'f':f,'frame':frame,'fee':fee,'mid':mids[0]/sum(mids),'bids':bids}
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return None


def _forecast(row):
    q = _read(row)
    if q is None:
        return None
    try:
        f=q['f']['adaptive5']; state=f['state']; z5,z15,e5,e15,body=(f[k] for k in ('z5','z15','e5','e15','body'))
        p=row['p_up']
        if (f['v']!=adaptive5.VERSION or state not in vol5.STATES or not all(math.isfinite(x) for x in (z5,z15,e5,e15,body,p))
                or not 0<=e5<=1.000001 or not 0<=e15<=1.000001 or not 0<=p<=1):
            return None
        trend=abs(z5)>=1 and abs(z15)>=1 and z5*z15>0 and e5>=.45 and e15>=.30
        regime='high' if state=='high' else 'trend' if trend else 'calm' if state=='calm' else 'mixed'
        d=1 if body>=.5 else -1 if body<=-.5 else 0
        m=q['mid']
        # Fixed exploratory expert offsets, not fitted to any historical return.
        probs=tuple(map(_clamp,(m,p,(m+p)/2,m+.12*d,m-.12*d)))
        return regime,probs,q
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError):
        return None


@dataclass(frozen=True)
class Observation:
    asset: str
    slug: str
    epoch: int
    stamp: int
    regime: str
    probs: tuple
    first: dict
    second: dict|None
    winner: str|None
    known: int|None


def observation(asset, slug, end, rows, now):
    if asset not in ('BTC','ETH') or slug!=f'{asset.lower()}-updown-5m-{end-300}':
        return None
    epoch=end-300
    rows=sorted((r for r in rows if r['observed_ms']<=now*1000),key=lambda r:r['observed_ms'])
    # Never substitute a later frame if the fixed first/second frame is invalid.
    first=next((r for r in rows if 75000<=r['observed_ms']-epoch*1000<80000),None)
    if first is None:
        return None
    forecast=_forecast(first)
    if forecast is None:
        return None
    regime,probs,first_quote=forecast
    second=next((r for r in rows if 5000<=r['observed_ms']-first['observed_ms']<=12000),None)
    second_quote=_read(second) if second else None
    winner=first.get('winner'); known=first.get('known_ts')
    if not (isinstance(known,int) and end<=known<=now and isinstance(winner,str) and winner.lower() in vol5.SIDES):
        winner=known=None
    else: winner=winner.lower()
    return Observation(asset,slug,epoch,first['observed_ms'],regime,probs,first_quote,second_quote,winner,known)


def load(path, now):
    """Hour-bounded reads; no database or network writes, no secrets."""
    uri=Path(path).resolve().as_uri()+'?mode=ro'
    with closing(sqlite3.connect(uri,uri=True,timeout=3)) as db:
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        hi=min(END+301,now+301)
        for lo in range(TRAIN_FROM+300,hi,3600):
            rows=db.execute('''SELECT l.slug,l.asset,l.end_ts,l.observed_ms,l.p_up,l.snapshot,o.winner,o.known_ts
             FROM market_log l LEFT JOIN market_log_outcomes o ON l.slug=o.slug AND l.end_ts=o.end_ts
             WHERE l.end_ts>=? AND l.end_ts<? AND l.bucket BETWEEN 15 AND 18
               AND l.asset IN ('BTC','ETH') AND l.observed_ms<=?
             ORDER BY l.end_ts,l.asset,l.slug,l.observed_ms''',(lo,min(lo+3600,hi),now*1000)).fetchall()
            group=defaultdict(list)
            for r in rows:group[(r['asset'],r['slug'],r['end_ts'])].append(dict(r))
            for (asset,slug,end), items in group.items():
                if TRAIN_FROM <= end-300 < END:
                    o=observation(asset,slug,end,items,now)
                    if o:yield o


def choose(history):
    return selection(history)[0]


def selection(history, threshold=MIN_IMPROVEMENT):
    """Choose on previous resolved forecasts in the same regime; penalize complexity.
    Exponential weighting forgets old regimes. Abstain when market baseline wins.
    """
    sample=history[-TRAIN_LIMIT:]
    if len(sample)<MIN_TRAIN:return None, "недостаточно прошлых исходов"
    totals=[0.]*len(EXPERTS);weight=0.
    for i,o in enumerate(sample):
        w=.985**(len(sample)-1-i); y=float(o.winner=='up');weight+=w
        for j,p in enumerate(o.probs):totals[j]+=w*(p-y)**2
    means=[x/weight for x in totals]
    best=min(range(1,len(EXPERTS)),key=lambda j:(means[j],j))
    gain=means[0]-means[best]
    if gain <= 0:
        return 0, "рынок прогнозирует не хуже"
    if gain < threshold:
        return 0, f"выигрыш Brier ниже {threshold:g}"
    # Reject if the chosen expert is already deteriorating in the newest segment.
    tail=sample[-20:]
    delta=sum((o.probs[0]-float(o.winner=='up'))**2-(o.probs[best]-float(o.winner=='up'))**2 for o in tail)/len(tail)
    return (best, None) if delta>0 else (0, "нет улучшения за 20 исходов")


def forecasts(observations,now):
    """Current/future outcomes not visible to any earlier prediction, even when replayed."""
    ordered=sorted((o for o in observations if TRAIN_FROM<=o.epoch<END and o.stamp<=now*1000),key=lambda o:(o.stamp,o.asset,o.slug))
    available=sorted((o for o in ordered if o.known is not None and o.winner in vol5.SIDES and o.known<=now),key=lambda o:(o.known,o.stamp,o.slug))
    histories=defaultdict(list);k=0
    for o in ordered:
        while k<len(available) and (available[k].known+1)*1000<=o.stamp:
            item=available[k];k+=1
            # Defensive: cannot introduce a future observation even if timestamps corrupt.
            if item.stamp<o.stamp and item.slug!=o.slug:
                h=histories[(item.asset,item.regime)];h.append(item)
                if len(h)>TRAIN_LIMIT:del h[0]
        if o.epoch>=START:
            h=histories[(o.asset,o.regime)]
            yield o,choose(h),len(h)


@dataclass
class Paper:
    result: adaptive5.Result=field(default_factory=adaptive5.Result)
    skips: Counter=field(default_factory=Counter)
    mode_entries: Counter=field(default_factory=Counter)
    picks: Counter=field(default_factory=Counter)
    errors: dict=field(default_factory=lambda:defaultdict(lambda:[0,0.,0.]))


def simulation_fill(o, p, stake):
    if o.regime=='high':return None,'высокая волатильность'
    if o.second is None:return None,'нет пригодного второго кадра'
    a,b=o.first,o.second
    if a['fee']!=b['fee']:return None,'комиссия изменилась'
    # Both sides must be freshly observed after the lower bound of confirmation.
    earliest=o.stamp+5000
    if not vol5._frame(b['f'],b['stamp'],earliest) or not all(bid_quality5.bid(b['f'],s,b['stamp'],earliest) for s in vol5.SIDES):
        return None,'второй стакан не свежий'
    candidates=[]
    for i,side in enumerate(vol5.SIDES):
        chance=p if side=='up' else 1-p
        # No missing depth, no quote replacement; 2-cent stress included in both prices.
        if b['bids'][i][1]>.03 or a['bids'][i][1]>.03:continue
        if not vol5.entries(('normal',side),a['frame'],b['frame'],a['fee'],max_ask_growth=.02).get(vol5.RULES[1]):continue
        j=2*i
        x,y=(simulate_buy([frame['frame'][j:j+2]],stake,0.,.02,a['fee'],band=PAPER_BAND) for frame in (a,b))
        if not x or not y or min(chance-x['break_even'],chance-y['break_even'])<MIN_EDGE:continue
        candidates.append((chance-y['break_even'],side,y['shares']))
    if not candidates:return None,'нет преимущества после расходов/глубины'
    if len(candidates)>1:return None,'конфликт направлений'
    _,side,shares=candidates[0]
    return (side,shares),None


def evaluate(observations,now):
    portfolios={(a,k):Paper() for a in ('BTC','ETH') for k in ('static','adaptive')}
    for o,choice,n in forecasts(observations,now):
        for arm in ('static','adaptive'):
            p=portfolios[(o.asset,arm)]
            i=1 if arm=='static' else choice
            p.picks['мало данных' if i is None else EXPERTS[i]]+=1
            if i is None:
                p.skips['мало прошлых исходов по режиму']+=1;continue
            prob=o.probs[i];r=p.result
            if o.winner in vol5.SIDES and o.known is not None:
                y=float(o.winner=='up');v=p.errors[o.regime];v[0]+=1;v[1]+=(prob-y)**2;v[2]+=(o.probs[0]-y)**2
            if o.second is None:
                p.skips['нет пары']+=1;continue
            stamp=o.second['stamp']
            # Outcome known at whole-second precision: wait until the entire second passed.
            if r.opened and r.opened[4] is not None and (r.opened[4]+1)*1000<=stamp:r.settle(stamp)
            if r.opened:
                p.skips['предыдущая позиция не рассчитана']+=1;continue
            if arm=='adaptive' and i==0:
                p.skips['рынок лучше или сменился режим']+=1;continue
            r.guard.observe(stamp,r.balance)
            stake=math.floor(r.balance+1e-9)/100 # 1% rounded down to cents
            if stake<.5:
                p.skips['малый виртуальный баланс']+=1;continue
            fill,reason=simulation_fill(o,prob,stake)
            if fill is None:p.skips[reason]+=1;continue
            if not r.guard.permits(stake,r.balance):
                p.skips['дневная защита 6%']+=1;continue
            side,shares=fill
            p.mode_entries[o.regime]+=1
            r.balance-=stake;r.opened=(side,shares,stake,o.winner,o.known,o.regime)
    for p in portfolios.values():
        r=p.result
        if r.opened and r.opened[4] is not None and r.opened[4]+1<=now:r.settle(now*1000)
    return portfolios


def report(path,now):
    out=[LABEL,'BTC/ETH по $300 отдельно; 1%, защита 6%, одна позиция, +2¢ и известная комиссия.',
        'Фиксированный критерий 6 п.п. после всех расходов. Обучение только на доступных раньше официальных исходах; первая пара фиксирована. Высокая волатильность — пропуск.',
        'Режимы спокойный/тренд/смешанный/высокий; модель, полусмесь, импульс или разворот выбираются по прежней Brier-ошибке; если рынок лучше, адаптивный вариант не входит.']
    if now<START:return '\n'.join(out+['До начала нового окна.'])
    if now>TRAIN_FROM+14*86400:return '\n'.join(out+['Учебное окно вышло за срок хранения журнала; полная оценка недоступна.'])
    observations=list(load(path,now));ports=evaluate(observations,now)
    for asset in ('BTC','ETH'):
        out.append(f'{asset} · новых пригодных окон {sum(o.asset==asset and o.epoch>=START for o in observations)}')
        for k,title in [('static','Контроль: прежняя вероятность'),('adaptive','Адаптивный выбор режима')]:
            p=ports[(asset,k)];r=p.result
            out.append(f'  {title}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            out.append('    Выбор: '+(', '.join(f'{k} {v}' for k,v in p.picks.most_common()) or 'нет'))
            out.append('    Пропуски: '+(', '.join(f'{k} {v}' for k,v in p.skips.most_common(3)) or 'нет'))
            for regime,(n,a,b) in p.errors.items():out.append(f'    {regime}: Brier {a/n:.3f} против рынка {b/n:.3f} (n={n}); входов {p.mode_entries[regime]}')
    return '\n'.join(out+['Только независимый PAPER-replay на новых наблюдениях; не реальные сделки, не доказательство доходности.'])
