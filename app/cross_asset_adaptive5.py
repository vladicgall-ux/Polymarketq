"""Frozen forward-only BTC/ETH PAPER replay. Never creates or dispatches orders.

The common decision is 86s after each 5m epoch; only the recorded first frame
(75–80s) and first dense frame in second 85 are available for the comparison.
The chosen asset is priced on its first recorded frame in second 87, strictly
after the decision. Missing/invalid execution means no fill; never switch to
the other asset with hindsight. Official outcomes only, after recorded receipt.
"""
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
from heapq import heappop, heappush
from itertools import groupby
import math
from pathlib import Path
import sqlite3
import time

from . import adaptive5, bid_quality5, regime_forward5 as base, smart_window5, vol5
from .execution import PAPER_BAND, simulate_buy

START = int(datetime(2026, 12, 31, 15, 20, tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2027, 1, 10, 12, 0, tzinfo=vol5.LOCAL).timestamp())
TRAIN_FROM = START - 3*86400
TRIAL_KEY = '_v3_pool_flex_start_v1'
FLEX_GAIN = .0025
# Timestamp of the 76-window report used to design the hypotheses.
AUDIT_END = int(datetime(2026, 12, 31, 21, 41, 12, tzinfo=vol5.LOCAL).timestamp())
POOL_MIN = 60
ASSETS = ('BTC', 'ETH')
DECISION_MS = 86000
COMPLETE_SEC = 88
MIN_EDGE = .06
HIGH_EDGE = .10
REGIMES = ('calm', 'trend', 'mixed', 'reversal', 'high')


def register_trial(db):
    """Persist the next full window once on PAPER boot, never on report reads."""
    now = int(time.time())
    start = max(START, (now // 300 + 1) * 300)
    if start < END and db.get_setting(TRIAL_KEY) is None:
        with db._tx() as conn:
            conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)",
                         (TRIAL_KEY, str(start)))


def trial_epoch(path):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'").fetchone():
            return None
        row = db.execute("SELECT value FROM settings WHERE key=?", (TRIAL_KEY,)).fetchone()
        if row and isinstance(row[0], str) and row[0].isascii() and row[0].isdigit() and len(row[0]) == 10:
            stamp = int(row[0])
            if START <= stamp < END and stamp % 300 == 0:
                return stamp
    return None


@dataclass(frozen=True)
class Window:
    asset: str
    epoch: int
    regime: str
    probs: tuple
    first: dict
    compare: dict | None
    execution: dict | None
    winner: str | None
    known: int | None


def quote(row):
    if row is None:
        return None
    q=base._read(row)
    if q is None:
        return None
    # All published levels must be coherent. No duplicate or crossed quotes.
    levels=smart_window5.frame(q['f'],q['stamp'])
    if levels is None or any(len(a)>10 or len(b)>10 for a,b in levels.values()):
        return None
    if tuple(x for side in vol5.SIDES for x in levels[side][0][0])!=tuple(q['frame']):
        return None
    return {**q,'levels':levels}


def classify(q):
    f=q['f']['adaptive5']
    z5,z15,e5,e15,body=(f[k] for k in ('z5','z15','e5','e15','body'))
    trend=abs(z5)>=1 and abs(z15)>=1 and z5*z15>0 and e5>=.45 and e15>=.30
    if f['state']=='high':
        return 'high'
    if trend and abs(body)>=.5 and z5*body<0:
        return 'reversal'
    if trend:
        return 'trend'
    return 'calm' if f['state']=='calm' else 'mixed'


def window(asset,epoch,sparse,dense,now):
    if asset not in ASSETS or not TRAIN_FROM<=epoch<END:
        return None
    first=next((x for x in sorted(sparse,key=lambda r:r['observed_ms'])
                if 75000<=x['observed_ms']-epoch*1000<80000 and x['observed_ms']<=now*1000),None)
    if first is None:
        return None
    prediction=base._forecast(first)
    q=quote(first)
    if prediction is None or q is None:
        return None
    _,probs,_=prediction
    # Dense first recorded frame, not the best or the first *passing* price.
    def frame(sec):
        r=next((x for x in sorted(dense,key=lambda r:r['observed_ms'])
                if sec*1000<=x['observed_ms']-epoch*1000<(sec+1)*1000 and x['observed_ms']<=now*1000),None)
        return quote(r)
    winner,known=first.get('winner'),first.get('known_ts')
    if not (isinstance(known,int) and epoch+300<=known<=now and isinstance(winner,str) and winner.lower() in vol5.SIDES):
        winner=known=None
    else:
        winner=winner.lower()
    return Window(asset,epoch,classify(q),probs,q,frame(85),frame(87),winner,known)


def _diagnostic_row(row, *, forecast=False):
    """Report-only primary classification; never determines window acceptance."""
    if row is None:
        return 'нет записи'
    try:
        q=quote(row)
        if q is not None:
            return 'признаки/вероятность' if forecast and base._forecast(row) is None else 'пригоден'
        f=base.decode_snapshot(row['snapshot'])
        stamp=row['observed_ms']
        if not isinstance(f,dict):
            return 'некорректный снимок'
        if not base.valid_fee_schedule(f.get('fee_schedule')):
            return 'комиссия отсутствует/некорректна'
        if f.get('spot_guard') is True:
            return 'защита источника'
        if f.get('spot_guard') is not False:
            return 'нет корректной метки spot_guard'
        for side in vol5.SIDES:
            seen=f['book_seen_ms'][side]
            bseen,bids=f['bid_snapshot'][side]
            if not all(smart_window5.numeric(t) and t>=0 for t in (seen,bseen)):
                return 'некорректная метка стакана'
            if not all(t<=stamp and stamp-t<=2000 for t in (seen,bseen)):
                return 'устаревший/будущий стакан'
            asks=f[side+'_asks']
            if not asks or not bids:
                return 'пустые уровни'
            if len(asks)>10 or len(bids)>10:
                return 'некорректная глубина уровней'
            if any(not (smart_window5.numeric(p) and smart_window5.numeric(v) and 0<p<1 and v>0)
                   for p,v in [*asks,*bids]):
                return 'некорректные уровни'
            if max(p for p,v in bids)>=min(p for p,v in asks):
                return 'пересечённый стакан'
        if smart_window5.frame(f,stamp) is None or base._read(row) is None:
            return 'несогласованные уровни/котировки'
        return 'несовпадение лучших уровней'
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return 'некорректный/неполный снимок'


def _record_diagnostics(audit, groups, after, now):
    """Only recorded frames in completed forward windows; independent of ledger gates."""
    for asset,slug,end in sorted(groups.keys() | after.keys()):
        epoch=end-300
        if slug!=f'{asset.lower()}-updown-5m-{epoch}' or not START<=epoch<min(END,now-COMPLETE_SEC+1):
            continue
        def choose(rows,start,end):
            return next((r for r in sorted(rows,key=lambda r:r['observed_ms'])
                         if start<=r['observed_ms']-epoch*1000<end and r['observed_ms']<=now*1000),None)
        for label,row,is_first in (
            ('75–80с',choose(groups.get((asset,slug,end),[]),75000,80000),True),
            ('85с',choose(after.get((asset,slug,end),[]),85000,86000),False),
            ('87с',choose(after.get((asset,slug,end),[]),87000,88000),False)):
            audit[asset,label,_diagnostic_row(row,forecast=is_first)]+=1


def _diagnostic_lines(audit,now):
    total=len(range(START,min(END,now-COMPLETE_SEC+1),300))
    lines=['  Диагностика фиксированных кадров (все полные окна, независимо от портфельных фильтров):']
    for asset in ASSETS:
        for slot in ('75–80с','85с','87с'):
            counts=Counter({why:n for (a,k,why),n in audit.items() if a==asset and k==slot})
            counts['нет записи']+=total-sum(counts.values())
            raw=total-counts['нет записи']
            rejected=', '.join(f'{why} {n}' for why,n in counts.most_common() if why!='пригоден' and n)
            lines.append(f'  {asset} {slot}: запись {raw}/{total}, пригоден {counts["пригоден"]}/{total}; отказы: {rejected or "нет"}')
    lines.append('  Пригодность 85/87с — исходный снимок; дополнительные проверки интервала/выбора и исполнения остаются в воронке.')
    return lines


def load(path, now, *, audit=None):
    """Read journal only, bounded by hour and append-only ceilings."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True,timeout=3)) as db:
        db.row_factory=sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        smax,dmax,omax=db.execute("""SELECT
         (SELECT COALESCE(MAX(rowid),0) FROM market_log),
         (SELECT COALESCE(MAX(rowid),0) FROM market_log_fresh5),
         (SELECT COALESCE(MAX(rowid),0) FROM market_log_outcomes)""").fetchone()
        hi=min(END+300,now+301)
        for lo in range(TRAIN_FROM+300,hi,3600):
            upper=min(lo+3600,hi)
            args=(omax,smax,lo,upper,now*1000)
            sparse=db.execute("""SELECT l.slug,l.asset,l.end_ts,l.observed_ms,l.p_up,l.snapshot,o.winner,o.known_ts
                FROM market_log l LEFT JOIN market_log_outcomes o ON l.slug=o.slug AND l.end_ts=o.end_ts AND o.rowid<=?
                WHERE l.rowid<=? AND l.end_ts>=? AND l.end_ts<? AND l.bucket=15
                AND l.asset IN ('BTC','ETH') AND l.observed_ms<=? ORDER BY l.end_ts,l.asset,l.observed_ms""",args).fetchall()
            dense=db.execute("""SELECT slug,asset,end_ts,observed_ms,snapshot FROM market_log_fresh5
                WHERE rowid<=? AND end_ts>=? AND end_ts<? AND sec IN (85,87)
                AND asset IN ('BTC','ETH') AND observed_ms<=? ORDER BY end_ts,asset,observed_ms""",
                (dmax,max(lo,START+300),upper,now*1000)).fetchall() if upper>START+300 else []
            groups=defaultdict(list); after=defaultdict(list)
            for row in sparse:
                d=dict(row);groups[d['asset'],d['slug'],d['end_ts']].append(d)
            for row in dense:
                d=dict(row);after[d['asset'],d['slug'],d['end_ts']].append(d)
            if audit is not None:
                _record_diagnostics(audit,groups,after,now)
            for (asset,slug,end),rows in groups.items():
                if slug!=f'{asset.lower()}-updown-5m-{end-300}':
                    continue
                w=window(asset,end-300,rows,after[asset,slug,end],now)
                if w:
                    yield w


def selection(history, regime, *, flex=False):
    """A weaker Brier margin is tested only outside high volatility."""
    sample = history[-base.TRAIN_LIMIT:]
    if regime != 'high':
        return base.selection(sample, FLEX_GAIN if flex else base.MIN_IMPROVEMENT)
    if len(sample) < 60:
        return None, 'недостаточно прошлых исходов'
    choice, why = base.selection(sample)
    if not choice:
        return choice, why

    def improvement(rows):
        return sum((r.probs[0]-float(r.winner=='up'))**2-
                   (r.probs[choice]-float(r.winner=='up'))**2 for r in rows)/len(rows)
    if improvement(sample) < .01 or improvement(sample[-20:]) < .005:
        return 0, 'high: недостаточное улучшение Brier'
    return choice, None


def pick(history, regime):
    return selection(history, regime)[0]


def pool_allowed(selected, regime, asset_history):
    return selected is None and regime != 'high' and len(asset_history) >= POOL_MIN


def pooled_pick(regime_history, asset_history, regime):
    selected = pick(regime_history, regime)
    if pool_allowed(selected, regime, asset_history):
        return base.choose(asset_history), True
    return selected, False


def fresh(q,stamp,earliest=0):
    return q is not None and q['stamp']<=stamp and smart_window5.frame(q['f'],stamp,earliest) is not None


def side_fill(q,side,stake,high):
    asks,bids=q['levels'][side]
    # Require full cost-inclusive stake in the recorded book. High-volatility
    # arm additionally requires double displayed size without moving levels.
    max_spread=.015 if high else .03
    if asks[0][0]-bids[0][0]>max_spread+1e-9:
        return None,'спред'
    if asks[0][1]<9:
        return None,'глубина первого уровня'
    fill=simulate_buy(asks,stake,0.,.02,q['fee'],band=PAPER_BAND)
    if not fill:
        return None,'цена/глубина/комиссия'
    if high and asks[0][1] + 1e-9 < 2*fill['shares']:
        return None,'волатильность: мало глубины ×2'
    return fill,None


@dataclass(frozen=True)
class Candidate:
    item: Window
    choice: int
    side: str
    chance: float
    score: float


def permitted_pair(a,b,side,high):
    if a['fee']!=b['fee']:
        return 'комиссия изменилась'
    x,xb=a['levels'][side];y,yb=b['levels'][side]
    if y[0][0] > x[0][0]+(.01 if high else .02)+1e-9:
        return 'рост ask'
    if yb[0][0]<xb[0][0]-(0. if high else .01)-1e-9:
        return 'bid ухудшился'
    return None


def candidate(w,i,stake,decision,*,wait_for_bid=False):
    """Ranking never touches execution or outcomes from this window."""
    a,b=w.first,w.compare
    high=w.regime=='high'
    if i is None:
        return None,'недостаточно прошлых исходов'
    if i==0:
        return None,'рынок прогнозирует не хуже'
    if not fresh(b,decision,earliest=a['stamp']+5000):
        return None,'нет свежего общего кадра 85с'
    edge=HIGH_EDGE if high else MIN_EDGE
    ok=[]; reasons=[]
    for side in vol5.SIDES:
        chance=w.probs[i] if side=='up' else 1-w.probs[i]
        # Only one direction can be profitable against both cost-inclusive asks.
        # Test apparent advantage first for precise rejection accounting.
        if chance-b['levels'][side][0][0][0]<edge:
            reasons.append('нет преимущества цены');continue
        reason=permitted_pair(a,b,side,high)
        # Isolated comparison only. The 87s fill must STILL pass both
        # first-to-final and 85s-to-final bid checks, even after a dip.
        if wait_for_bid and not high and reason == 'bid ухудшился':
            reason = None
        if reason:
            reasons.append(reason);continue
        x,reason=side_fill(a,side,stake,high)
        if not x:
            reasons.append(reason);continue
        y,reason=side_fill(b,side,stake,high)
        if not y:
            reasons.append(reason);continue
        conservative=min(chance-x['break_even'],chance-y['break_even'])
        if conservative+1e-9<edge:
            reasons.append('нет преимущества после расходов');continue
        ok.append(Candidate(w,i,side,chance,conservative-edge))
    if len(ok)==1:
        return ok[0],None
    if len(ok)>1:
        return None,'конфликт направлений'
    return None,next((r for r in reasons if r!='нет преимущества цены'),'нет преимущества цены')


def execute_virtual(c,stake,decision):
    """One post-decision recorded quote; no fallback to another asset."""
    w=c.item;b=w.compare;x=w.execution;high=w.regime=='high'
    if not x or not fresh(x,x['stamp'],decision+250) or not decision+1000<=x['stamp']<decision+2000:
        return None,'нет свежего исполнения 87с'
    reason=permitted_pair(b,x,c.side,high) or permitted_pair(w.first,x,c.side,high)
    if reason:
        return None,reason
    fill,reason=side_fill(x,c.side,stake,high)
    if not fill:
        return None,reason
    if c.chance-fill['break_even']+1e-9 < (HIGH_EDGE if high else MIN_EDGE):
        return None,'исчезло преимущество после расходов'
    return fill,None


@dataclass
class Study:
    result: adaptive5.Result=field(default_factory=adaptive5.Result)
    picks: Counter=field(default_factory=Counter)
    modes: Counter=field(default_factory=Counter)
    assets: Counter=field(default_factory=Counter)
    rejections: Counter=field(default_factory=Counter)
    decisions: Counter=field(default_factory=Counter)
    trace: list=field(default_factory=list)


def settle(r,stamp):
    if r.opened and r.opened[4] is not None and (r.opened[4]+1)*1000<=stamp:
        r.settle(stamp)


@dataclass(frozen=True)
class Resolved:
    probs: tuple
    winner: str


def _timeline(items, now, ordered):
    # load() is ordered by end_ts. Retain at most one epoch of full quotes
    # plus a small pending label per unresolved training example.
    source = (w for w in items if w.asset in ASSETS and TRAIN_FROM <= w.epoch < END
              and w.first['stamp'] <= now*1000)
    if not ordered:
        source = sorted(source, key=lambda w: w.epoch)
    groups = groupby(source, key=lambda w: w.epoch)
    stamp, rows = next(groups, (END, ()))
    pending = []
    previous = TRAIN_FROM - 1
    for epoch in range(START, min(END, now-COMPLETE_SEC+1), 300):
        current = {}
        while stamp <= epoch:
            if stamp <= previous:
                raise ValueError('unordered PAPER journal')
            previous = stamp
            seen = set()
            for w in rows:
                if w.asset in seen:
                    raise ValueError('duplicate asset/epoch in PAPER journal')
                seen.add(w.asset)
                if stamp == epoch:
                    current[w.asset] = w
                if w.winner in vol5.SIDES and isinstance(w.known,int) and stamp+300 <= w.known <= now:
                    heappush(pending, (w.known, stamp, w.asset, w.regime, Resolved(w.probs,w.winner)))
            stamp, rows = next(groups, (END, ()))
        yield epoch, current, pending


def evaluate(items, now, *, trial_start=None, shadow=None, ordered=False, audit_cutoff=None):
    """Separate ledgers. Only outcome labels already known at decision time train a choice."""
    history=defaultdict(list)
    pooled=defaultdict(list)
    arms={arm:Study() for arm in ('static','adaptive')}
    comparisons = ('reference', 'pooled', 'flex', 'model_reference', 'recovery')
    if trial_start is not None:
        if type(trial_start) is not int or trial_start % 300 or not START <= trial_start < END:
            raise ValueError('invalid trial start')
        arms.update({arm:Study() for arm in comparisons})
    # The earlier in-sample comparison has independent cash, positions and
    # settlement cutoff. Reuse the same stream and chronological training.
    if audit_cutoff is not None and now >= audit_cutoff:
        arms.update({'audit_'+arm:Study() for arm in comparisons})
    for epoch, group, pending in _timeline(items, now, ordered):
        decision=epoch*1000+DECISION_MS
        while pending and (pending[0][0]+1)*1000<=decision:
            _, _, asset, regime, item=heappop(pending)
            h=history[asset,regime]
            h.append(item)
            del h[:-base.TRAIN_LIMIT]
            if regime!='high':
                ah=pooled[asset]
                ah.append(item)
                del ah[:-base.TRAIN_LIMIT]
        choices={a:selection(history[a,w.regime],w.regime) for a,w in group.items()}
        if shadow is not None:
            for asset,w in group.items():
                selected=choices[asset][0]
                if selected not in (0,None):
                    continue
                gate='рынок' if selected==0 else 'мало истории'
                shadow[asset,gate,'проверено']+=1
                eligible=0
                executable=0
                for i in range(1,len(base.EXPERTS)):
                    c,_=candidate(w,i,3.,decision)
                    if c is None:
                        continue
                    eligible+=1
                    fill,_=execute_virtual(c,3.,decision)
                    if fill is not None:
                        executable+=1
                shadow[asset,gate,'есть кандидат']+=bool(eligible)
                shadow[asset,gate,'есть исполнение']+=bool(executable)
        for key,s in arms.items():
            arm=key.removeprefix('audit_')
            if key != arm:
                if epoch + COMPLETE_SEC > audit_cutoff:
                    continue
            elif arm in comparisons and epoch < trial_start:
                continue
            r=s.result; settle(r,decision)
            s.decisions['общих окон']+=1
            if r.opened:
                s.decisions['занятость']+=1
                continue
            r.guard.observe(decision,r.balance)
            stake=math.floor(r.balance+1e-9)/100
            if stake<.5:
                s.decisions['малый виртуальный баланс']+=1
                continue
            if not r.guard.permits(stake,r.balance):
                s.decisions['дневная защита 6%']+=1
                continue
            candidates=[]
            for asset in ASSETS:
                w=group.get(asset)
                if not w:
                    s.rejections[asset,'нет пригодного первого кадра']+=1;continue
                i, veto = choices[asset]
                if arm in ('static', 'model_reference', 'recovery'):
                    i, veto = 1, None
                elif arm == 'pooled' and pool_allowed(i, w.regime, pooled[asset]):
                    i, veto = base.selection(pooled[asset])
                    s.decisions['резервная выборка'] += 1
                elif arm == 'flex' and i == 0 and w.regime != 'high':
                    i, veto = selection(history[asset,w.regime], w.regime, flex=True)
                s.picks[asset,w.regime,'мало данных' if i is None else base.EXPERTS[i]]+=1
                if veto:
                    s.rejections[asset,veto] += 1
                    continue
                c,reason=candidate(w,i,stake,decision,wait_for_bid=arm=='recovery')
                if shadow is not None and arm=='static' and reason=='bid ухудшился':
                    shadow[asset,'bid','проверено'] += 1
                    alt,_ = candidate(w,i,stake,decision,wait_for_bid=True)
                    if alt is not None:
                        shadow[asset,'bid','есть кандидат'] += 1
                        if execute_virtual(alt,stake,decision)[0] is not None:
                            shadow[asset,'bid','есть исполнение'] += 1
                if c:
                    candidates.append(c)
                else:
                    s.rejections[asset,reason]+=1
            if not candidates:
                s.decisions['нет пригодных кандидатов']+=1
                continue
            s.decisions['кандидаты '+str(len(candidates))]+=1
            # Fixed tie order independent of chronological arrival and outcome;
            # rank excess above each regime's minimum margin, not cheap price.
            c=max(candidates,key=lambda x:(x.score,-ASSETS.index(x.item.asset)))
            w=c.item
            fill,reason=execute_virtual(c,stake,decision)
            if not fill:
                s.decisions['исполнение отклонено']+=1
                s.rejections[w.asset,'исполнение: '+reason]+=1
                continue
            stamp=w.execution['stamp']
            s.assets[w.asset]+=1;s.modes[w.regime]+=1
            r.balance-=stake;r.opened=(c.side,fill['shares'],stake,w.winner,w.known,w.regime)
            s.trace.append((decision,stamp,w.asset,w.regime,base.EXPERTS[c.choice],c.side,stake,fill['shares'],c.score))
            s.decisions['вход']+=1
    for key,s in arms.items():
        cutoff = audit_cutoff if key.startswith('audit_') else now
        settle(s.result,cutoff*1000)
    return arms


def report(path,now):
    t=['BTC или ETH · адаптивный выбор v3 · отдельный forward PAPER',
       '31.12 15:20 – 10.01 12:00 Челябинск; 2 независимых $300 (контроль и адаптивный), ставка 1%, одна общая позиция BTC ИЛИ ETH, защита 6%.',
       '75–80с: прогноз; 85с: свежий кадр обоих активов; 86с: выбор лучшего преимущества; 87с: проверяемое виртуальное исполнение. Без подмены актива/кадра.',
       'Режимы спокойный/тренд/разворот/смешанный/высокий. Обычный порог 6 п.п.; высокий 10 п.п., строже спред и рост ask, глубина ×2 и ≥60 прежних исходов для адаптивного. Все расходы +2¢.']
    if now<START+COMPLETE_SEC:
        return '\n'.join(t+['Ожидает первых полностью наблюдённых новых окон.'])
    if now>=TRAIN_FROM+14*86400:
        return '\n'.join(t+['Журнал мог выйти за срок хранения; целостный итог не подтверждён.'])
    audit=Counter()
    shadow=Counter()
    start=trial_epoch(path)
    arms=evaluate(load(path,now,audit=audit),now,trial_start=start,shadow=shadow,
                  ordered=True,audit_cutoff=AUDIT_END)
    for arm,title in [('static','Контроль модели (общий)'),('adaptive','Адаптивный (общий)')]:
        s=arms[arm];r=s.result
        t.append(f'{title}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
        t.append('  Входы: '+', '.join(f'{a} {s.assets[a]}' for a in ASSETS)+'; '+', '.join(f'{m} {s.modes[m]}' for m in REGIMES))
        t.append('  Воронка: '+(', '.join(f'{k} {v}' for k,v in s.decisions.items()) or 'нет'))
        for asset in ASSETS:
            t.append('  '+asset+' отказы: '+(', '.join(f'{k[1]} {n}' for k,n in s.rejections.most_common() if k[0]==asset) or 'нет'))
            for regime in REGIMES:
                selections=dict((k[2],n) for k,n in s.picks.items() if k[:2]==(asset,regime))
                if selections:
                    t.append(f'    {regime}: '+', '.join(f'{k} {n}' for k,n in selections.items()))
    t.extend(_diagnostic_lines(audit,now))
    t.append('  Диагностика запрета выбора модели: фикс. $3, перебор альтернатив только для диагностики, НЕ сделки и НЕ стратегия.')
    for asset in ASSETS:
        for gate in ('рынок','мало истории'):
            t.append(f'  {asset} {gate}: {shadow[asset,gate,"проверено"]} окон; альтернативный кандидат {shadow[asset,gate,"есть кандидат"]}; исполнение {shadow[asset,gate,"есть исполнение"]}.')
        t.append(f'  {asset} контроль · снижение bid на 85с {shadow[asset,"bid","проверено"]}, '
                 f'остальные условия выбора прошли {shadow[asset,"bid","есть кандидат"]}, '
                 f'восстановление и все условия на 87с {shadow[asset,"bid","есть исполнение"]}.')
    comparisons=[('reference','V3'), ('pooled','V3-Pool'), ('flex','V3-Flex'),
                 ('model_reference','Контроль'), ('recovery','Bid')]
    if 'audit_reference' in arms:
        t.append('Ретроспектива 31.12 до 21:41:12 · 76 окон по текущему журналу. '
                 'На них выбраны гипотезы, результат не является независимой проверкой.')
        for name,title in comparisons:
            r=arms['audit_'+name].result
            t.append(f'  {title} · {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}')
    if start is None:
        t.append('Новые варианты не запущены. Нет подтверждённой даты старта.')
    else:
        local=datetime.fromtimestamp(start,vol5.LOCAL).strftime('%d.%m %H:%M')
        t.append(f'Сравнение с {local} Челябинск · отдельные $300, ставка 1%, защита 6%.')
        t.append('Pool использует ≥60 исходов актива только при нехватке истории режима. '
                 'Flex меняет только порог Brier с 0,005 на 0,0025. Оба сохраняют защиту high.')
        t.append('Контроль и Bid используют исходную модель. Bid допускает временное снижение bid '
                 'на 85с вне high и требует восстановления до допуска на 87с.')
        for name, title in comparisons:
            study=arms[name]
            result=study.result
            t.append(f'{title} · окон {study.decisions["общих окон"]} · {adaptive5.summary(result.closed)}'
                     f' · открыто {int(result.opened is not None)} · просадка ${result.dd:.2f}')
            if name not in ('reference','model_reference'):
                baseline, label = ('model_reference','контролю') if name=='recovery' else ('reference','V3')
                ref={x[0] for x in arms[baseline].trace}
                other={x[0] for x in study.trace}
                t.append(f'  Окна к {label} · добавлено {len(other-ref)}, пропущено {len(ref-other)}.')
                if name=='pooled':
                    t.append(f'  Резервных выборок {study.decisions["резервная выборка"]}.')
    return '\n'.join(t+['PAPER-replay по сохранённым котировкам, не реальные ордера. Положительный ROI не гарантирован; прежние тесты неизменны.'])
