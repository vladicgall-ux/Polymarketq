"""Forward-only PAPER study: fixed time slots, strict depth, verified book state.

No orders, account keys, existing portfolio changes, or winner-aware selection.
Every simulated fill uses the recorded post-decision book, not the earlier quote.
"""
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3

from . import paper_roi_audit, adaptive5, chart5, loss_guard5, vol5, paper_epoch5
from .execution import PAPER_BAND, fee_per_share, in_band, simulate_buy, valid_fee_schedule
from .strategy import norm_cdf

START = int(datetime(2026,12,28,12,15,tzinfo=vol5.LOCAL).timestamp())
END = START + 72*3600
# Extend one first-phase observation per market only; frozen portfolio END remains unchanged.
OBS_END = int(datetime(2027,1,10,12,0,tzinfo=vol5.LOCAL).timestamp())
ASSETS = ('BTC','ETH')
PHASES = (75,105,135)
VARIANTS = (("Контроль: одна пара, 1 уровень",1,1,False),
            ("Три пары, 1 уровень",3,1,False),
            ("Три пары, 10 уровней",3,10,False),
            ("Три пары, 10 уровней + проверенный WS",3,10,True))
SLIP=.02
ASK_STUDY_START=int(datetime(2026,12,29,0,0,tzinfo=vol5.LOCAL).timestamp())
ASK_STUDY_END=ASK_STUDY_START+48*3600
ASK_STUDY_LIMITS=(.02,.06)


def enrolled(epoch, asset):
    return asset in ASSETS and START <= epoch < END


def observation_enrolled(epoch, asset):
    return asset in ASSETS and START <= epoch < OBS_END


def capture_slot(epoch, observed, asset):
    if not observation_enrolled(epoch,asset):return None
    slot=slot_for(epoch,observed)
    return slot if epoch < END or slot == 0 else None


def slot_for(epoch, observed):
    """Fixed slots; no best-price search inside a slot. Last is >=250ms later."""
    t=observed-epoch
    for i,phase in enumerate(PHASES):
        for j,(lo,hi) in enumerate(((phase,phase+1),(phase+6,phase+7),(phase+7.25,phase+8.75))):
            if lo <= t < hi:
                return i*3+j
    return None


def first_minute_features(bars, epoch):
    # chart5 ignores the final/live row. Pin the prefix at first-minute close,
    # even when the 105/135-second evaluation sees later Binance candles.
    return chart5.features([r for r in bars if r['t'] <= epoch+60], epoch)


def p_twap_proxy(spot, opening, sigma, remaining):
    """Brownian/log-price approximation before the final 60s TWAP begins.
    For Brownian motion, variance of a future L-average is sigma²*(T-2L/3).
    Binance reference is not Chainlink, and this is not an entry signal.
    """
    if not all(isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v) for v in (spot,opening,sigma,remaining)):
        return None
    if not (spot>0 and opening>0 and sigma>0 and remaining>=60):
        return None
    return norm_cdf(math.log(spot/opening)/(sigma*math.sqrt(remaining-40)))


def numeric(v):
    return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)


def frame(raw, stamp, earliest=0):
    """Two coherent asks and bids, unique levels, venue/receipt-derived timestamps."""
    try:
        if not isinstance(raw,dict):return None
        quotes={}
        for side in vol5.SIDES:
            seen=raw['book_seen_ms'][side]
            bseen,bids=raw['bid_snapshot'][side]
            if not all(numeric(t) and earliest<=t<=stamp and stamp-t<=2000 for t in (seen,bseen)):
                return None
            asks=raw[side+'_asks']
            if not asks or not bids:return None
            if any(not (numeric(p) and numeric(q) and 0<p<1 and q>0) for p,q in [*asks,*bids]):return None
            if len({p for p,q in asks})!=len(asks) or len({p for p,q in bids})!=len(bids):return None
            asks=sorted(asks);bids=sorted(bids,reverse=True)
            if bids[0][0]>=asks[0][0]:return None
            quotes[side]=(asks,bids)
        total=sum(v[0][0][0] for v in quotes.values())
        if not 1-1e-9<=total<=1.03+1e-9:return None
        return quotes
    except (ValueError,TypeError,KeyError,IndexError,AttributeError):
        return None


def select_frame(raw,stamp,earliest,verified):
    normal=frame(raw.get('legacy'),stamp,earliest)
    if normal is not None:return normal
    # Fallback only for missing/invalid evidence; never select on price or winner.
    return frame(raw.get('verified'),stamp,earliest) if verified else None


def quote_cost(ask,fee):
    price=ask+SLIP
    return price+fee_per_share(price,fee)


def attempt(triple,stake,levels,verified,*,max_ask_growth=.02):
    """A fixed triple's confirmed direction and post-delay simulated fill."""
    if max_ask_growth not in ASK_STUDY_LIMITS:
        raise ValueError("unsupported PAPER ask growth limit")
    try:
        (t,a),(u,b),(v,c)=triple
        if not (5000<=u-t<=12000 and 250<=v-u<=2750):return None,'интервал/повторная проверка'
        side,reason=chart5.control_signal(a.get('features') or {})
        if not side:return None,reason
        bside,_=chart5.control_signal(b.get('features') or {})
        cside,_=chart5.control_signal(c.get('features') or {})
        if side!=bside or side!=cside:return None,'сигнал изменился/утрачен'
        fee=a.get('fee');
        if not valid_fee_schedule(fee) or fee!=b.get('fee') or fee!=c.get('fee'):
            return None,'комиссия отсутствует/изменилась'
        fa=select_frame(a,t,0,verified);fb=select_frame(b,u,t+5000,verified);fc=select_frame(c,v,u,verified)
        if not fa:return None,'первый стакан не подтверждён'
        if not fb:return None,'второй стакан не подтверждён'
        if not fc:return None,'стакан после задержки не подтверждён'
        ap,bp,cp=[f[side][0][0][0] for f in (fa,fb,fc)]
        if bp>ap+(max_ask_growth+1e-9) or cp>bp+(max_ask_growth+1e-9):return None,f'рост ask больше {max_ask_growth*100:.0f}¢'
        for f in (fa,fb,fc):
            price,size=f[side][0][0]
            if not in_band(price,quote_cost(price,fee),PAPER_BAND):return None,'цена вне диапазона'
            if levels==1 and size<vol5.SIZE:return None,'лучший уровень меньше 9 акций'
        if bp/sum(q[0][0][0] for q in fb.values())<ap/sum(q[0][0][0] for q in fa.values())-1e-9:
            return None,'нет подтверждения стаканом'
        fills=[simulate_buy(f[side][0][:levels],stake,0.,SLIP,fee,band=PAPER_BAND) for f in (fa,fb,fc)]
        if not all(fills):return None,'не хватает полной глубины'
        if any(f['break_even']<chart5.MIN_COST-1e-12 for f in fills[1:]):return None,'итоговая цена ниже 27¢'
        return (side,fills[-1]['shares'],v),None
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return None,'некорректный снимок'


class Sampler:
    def __init__(self):
        self.epoch=None;self.seen=set();self.features={}

    def due(self,slug,asset,epoch,observed):
        if not observation_enrolled(epoch,asset):return None
        if epoch!=self.epoch:
            self.epoch=epoch;self.seen.clear();self.features.clear()
        slot=capture_slot(epoch,observed,asset)
        if slot is not None and (slug,slot) not in self.seen:return slot
        return None

    def feature_for(self,slug,epoch,bars):
        # The exchange's rolling minute buffer drops older bars at +120s.
        # Cache only the already-closed first-minute feature, per market,
        # from a prior causal observation. Never backfill or reuse another asset.
        if self.epoch!=epoch:return None
        if slug not in self.features:
            feature=first_minute_features(bars,epoch)
            if feature is not None:self.features[slug]=feature
        return self.features.get(slug)

    def record(self,db,slug,asset,epoch,slot,observed,payload):
        if not observation_enrolled(epoch,asset) or slot!=capture_slot(epoch,observed,asset):return
        key=(slug,slot)
        if key in self.seen:return
        db.log_smart5(slug,asset,epoch+300,slot,int(observed*1000),json.dumps(payload,separators=(',',':'),allow_nan=False))
        self.seen.add(key)


@dataclass(frozen=True)
class Window:
    asset:str
    start:int # milliseconds
    frames:dict
    winner:str|None=None
    known:int|None=None # seconds when recorded


@dataclass
class Study:
    result:adaptive5.Result=field(default_factory=adaptive5.Result)
    opens:Counter=field(default_factory=Counter)
    trace:list=field(default_factory=list)
    attempted:int=0
    missing:int=0


def replay(windows,now,pairs,levels,verified,*,max_ask_growth=.02,paper_epoch=False,period_start=START,period_end=END):
    if not paper_epoch or not paper_epoch5.splitting(now,period_start,period_end):
        return _replay(windows,now,pairs,levels,verified,max_ask_growth=max_ask_growth)
    windows=list(windows)
    old=_replay([w for w in windows if w.start<paper_epoch5.START*1000],now,pairs,levels,verified,max_ask_growth=max_ask_growth)
    r=old.result;r.epoch_split=True;r.epoch_result=None
    earliest=paper_epoch5.earliest(r)
    if earliest is not None:
        new=_replay([w for w in windows if w.start>=paper_epoch5.START*1000],now,pairs,levels,verified,max_ask_growth=max_ask_growth,
                    stake_percent=1,disable_risk_pauses=True,not_before_ms=earliest)
        r.epoch_result=new.result
    return old


def _replay(windows,now,pairs,levels,verified,*,max_ask_growth=.02,stake_percent=3,disable_risk_pauses=False,not_before_ms=0,disable_loss_streak=False):
    study=Study();r=study.result;guard=loss_guard5.LossGuard();attempts=[];entered=set();seen=set()
    for w in windows:
        key=(w.asset,w.start)
        if key in seen:raise ValueError('duplicate market window')
        seen.add(key)
        if not enrolled(w.start//1000,w.asset):continue
        for i in range(pairs):
            frames=tuple(w.frames.get(3*i+j) for j in range(3))
            if not all(frames):
                if w.start+(PHASES[i]+8.75)*1000<=now*1000:study.missing+=1
                continue
            if any(not (w.start<=t<=now*1000 and slot_for(w.start//1000,t/1000)==3*i+j) for j,(t,_) in enumerate(frames)):
                study.missing+=1;continue
            attempts.append((frames[-1][0],ASSETS.index(w.asset),w.start,i,w,frames))
    for stamp,_,__,i,w,frames in sorted(attempts,key=lambda x:x[:4]):
        if (w.asset,w.start) in entered:continue
        if stamp<not_before_ms:r.skips[paper_epoch5.WAIT_REASON]+=1;continue
        prev=len(r.closed);r.settle(stamp)
        if len(r.closed)>prev:
            known,_,pnl,_=r.closed[-1];guard.settle(known,pnl)
        guard.observe(stamp)
        if r.opened is not None:
            r.skips['предыдущая позиция не рассчитана']+=1;continue
        stake=math.floor(r.balance*stake_percent+1e-9)/100
        r.guard.observe(stamp,r.balance)
        if stake<=0 or stake>r.balance:
            r.skips['не хватает баланса']+=1;continue
        study.attempted+=1
        trade,reason=attempt(frames,stake,levels,verified,max_ask_growth=max_ask_growth)
        if not trade:r.skips[reason]+=1;continue
        if not disable_risk_pauses and not disable_loss_streak and not guard.permits(stamp):r.skips[loss_guard5.REASON]+=1;continue
        if not disable_risk_pauses and not r.guard.permits(stake,r.balance):r.skips['дневной лимит потери/отдачи пика']+=1;continue
        side,shares,entered_at=trade
        if entered_at!=stamp:raise ValueError('wrong execution timestamp')
        winner,known=w.winner,w.known
        if not (winner in vol5.SIDES and type(known) is int and w.start+300000<=known*1000<=now*1000):winner=known=None
        r.balance-=stake;r.opened=(side,shares,stake,winner,known,'smart')
        entered.add((w.asset,w.start));study.opens[w.asset]+=1
        study.trace.append((w.asset,w.start,stamp,side,stake,shares,i))
    prev=len(r.closed);r.settle(now*1000)
    if len(r.closed)>prev:
        known,_,pnl,_=r.closed[-1];guard.settle(known,pnl)
    r.prospective_loss_streak=guard
    return study


def rows_for(path,now,*,observer_only=False):
    groups={}
    begin=END if observer_only else START
    finish=OBS_END if observer_only else END
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        ceilings=db.execute('SELECT (SELECT COALESCE(MAX(rowid),0) FROM market_log_smart5),(SELECT COALESCE(MAX(rowid),0) FROM market_log_outcomes)').fetchone()
        high=min(finish+300,now+300)
        for low in range(begin+300,high,3600):
            rows=db.execute('SELECT s.asset,s.slug,s.end_ts,s.slot,s.observed_ms,s.snapshot,o.winner,o.known_ts FROM market_log_smart5 s LEFT JOIN market_log_outcomes o ON o.slug=s.slug AND o.end_ts=s.end_ts AND o.rowid<=? WHERE s.rowid<=? AND s.end_ts>=? AND s.end_ts<? AND s.observed_ms<=? ORDER BY s.end_ts,s.slug,s.slot',(ceilings[1],ceilings[0],low,min(high,low+3600),now*1000)).fetchall()
            for asset,slug,end,slot,stamp,raw,winner,known in rows:
                start=(end-300)*1000
                if asset not in ASSETS or slug!=f'{asset.lower()}-updown-5m-{end-300}' or not (observation_enrolled(end-300,asset) and END<=end-300 if observer_only else enrolled(end-300,asset)):continue
                if observer_only and slot!=0:continue
                if not (isinstance(slot,int) and 0<=slot<9 and slot_for(end-300,stamp/1000)==slot):continue
                try:
                    payload=json.loads(raw)
                    if not isinstance(payload,dict) or payload.get('v')!=1:continue
                except (TypeError,ValueError):continue
                k=(asset,start)
                if k not in groups:groups[k]=Window(asset,start,{},winner.lower() if isinstance(winner,str) else None,known)
                groups[k].frames[slot]=(stamp,payload)
    return list(groups.values())


def diagnostic(windows,now):
    out=[]
    for asset in ASSETS:
        counts=Counter();sums=Counter()
        for w in windows:
            if w.asset!=asset or 0 not in w.frames:continue
            stamp,raw=w.frames[0];counts['frames']+=1
            flow=raw.get('flow2') or {};counts['flow2:'+str(flow.get('status','none'))]+=1
            if select_frame(raw,stamp,0,False) is None and select_frame(raw,stamp,0,True) is not None:counts['verified_rescue']+=1
            p=raw.get('probabilities') or {};a,b,c=[p.get(k) for k in ('point','twap_proxy','book_mid')]
            if not (w.winner in vol5.SIDES and type(w.known) is int and w.start+300000<=w.known*1000<=now*1000 and all(numeric(x) and 0<=x<=1 for x in (a,b,c))):continue
            y=float(w.winner=='up');counts['matched']+=1
            for k,x in zip(('point','twap','book'),(a,b,c)):sums[k]+=(x-y)**2
        n=counts['matched'];brier='; '.join(f'{k}={sums[k]/n:.4f}' for k in ('point','twap','book')) if n else 'нет общих известных исходов'
        out.append(f'{asset} наблюдения первой фазы: {counts["frames"]}; WS восстановил проверку {counts["verified_rescue"]}; flow2 полный/нейтр. {counts["flow2:ok"]+counts["flow2:neutral"]}; Brier n={n}: {brier}. Не сигналы для входа.')
    return out


def flow_quality(windows, now):
    """Paired observational accuracy, never an entry rule or portfolio.

    Compare exactly one fixed first-phase frame per resolved market. Require
    valid closed flow2 evidence, a non-neutral market midpoint and an existing
    reversal direction. Outcomes are read only after their recorded receipt.
    """
    lines=['PAPER · независимая оценка направления flow2 на общих известных исходах (не сделки)']
    for asset in ASSETS:
        c=Counter();seen=set()
        for w in windows:
            if w.asset!=asset or 0 not in w.frames:continue
            if w.start in seen:raise ValueError('duplicate flow2 observation')
            seen.add(w.start); c['frames']+=1
            stamp,raw=w.frames[0]
            if not (w.start<=stamp<=now*1000 and slot_for(w.start//1000,stamp/1000)==0):
                c['bad_frame']+=1;continue
            if not (w.winner in vol5.SIDES and type(w.known) is int and w.start+300000<=w.known*1000<=now*1000):
                c['unknown']+=1;continue
            f=raw.get('flow2') or {}; x=f.get('imbalance'); observed=f.get('observed_ms');end=f.get('end')
            if not (f.get('v')==2 and f.get('status') in ('ok','neutral') and f.get('coverage')==10
                    and numeric(x) and -1<=x<=1 and type(observed) is int and observed==stamp
                    and type(end) is int and end==observed//1000-1):
                c['bad_flow']+=1;continue
            if x==0 or f.get('status')=='neutral':c['neutral']+=1;continue
            base,_=chart5.control_signal(raw.get('features') or {})
            pm=(raw.get('probabilities') or {}).get('book_mid')
            if base not in vol5.SIDES or not numeric(pm) or not 0<=pm<=1 or pm==.5:
                c['no_comparator']+=1;continue
            flow='up' if x>0 else 'down'; market='up' if pm>.5 else 'down'
            c['matched']+=1
            for name,side in (('flow',flow),('base',base),('book',market)):
                c[name]+=int(side==w.winner)
            if flow==base:
                c['agree']+=1;c['agree_correct']+=int(flow==w.winner)
            else:
                c['disagree']+=1;c['disagree_flow']+=int(flow==w.winner);c['disagree_base']+=int(base==w.winner)
        n=c['matched']
        lines.append(f'{asset}: общих известных {n}/{c["frames"]}; направление flow2 {c["flow"]}/{n}, разворот {c["base"]}/{n}, mid стакана {c["book"]}/{n}.')
        lines.append(f'  Flow2 и разворот согласны {c["agree"]}, верны {c["agree_correct"]}; расходятся {c["disagree"]}, flow2 верен {c["disagree_flow"]}, разворот верен {c["disagree_base"]}.')
        lines.append(f'  Исключено: нет известного исхода {c["unknown"]}, неполный/некорректный flow2 {c["bad_flow"]}, нейтральный flow2 {c["neutral"]}, отсутствует однозначное сравнение {c["no_comparator"]}, неверная фаза {c["bad_frame"]}.')
    return lines


def ask_study(windows,now):
    """Independent, forward-only cohorts; old portfolios are never changed."""
    common=[w for w in windows if ASK_STUDY_START*1000<=w.start<ASK_STUDY_END*1000]
    return common,[(limit,replay(common,now,3,10,True,max_ask_growth=limit,paper_epoch=True,period_start=ASK_STUDY_START,period_end=ASK_STUDY_END)) for limit in ASK_STUDY_LIMITS]


def ask_study_report(windows,now):
    common,variants=ask_study(windows,now)
    lines=['Smart Window рост ask 2¢ vs 6¢ · отдельный PAPER BTC+ETH',
           f'{datetime.fromtimestamp(ASK_STUDY_START,vol5.LOCAL):%d.%m %H:%M} – {datetime.fromtimestamp(ASK_STUDY_END,vol5.LOCAL):%d.%m %H:%M} Челябинск; 2 независимых $300; 3%, одна позиция, защита 6% и 5 убытков.',
           'Те же три пары, 10 уровней и проверенный WS. Меняется только предел роста ask; +2¢ запас, комиссии, цена, подтверждение и глубина неизменны.',
           f'Общих записанных рынков {len(common)}.']
    for limit,st in variants:
        r=st.result
        lines.append(f'  Smart ASK ≤{limit*100:.0f}¢: {adaptive5.summary(r.closed)} · входов {len(st.trace)} (BTC {st.opens["BTC"]}, ETH {st.opens["ETH"]}) · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
        lines.extend(paper_epoch5.row(r,f'Smart ASK ≤{limit*100:.0f}¢',adaptive5.summary))
    a,b=[{(x[0],x[1]) for x in st.trace} for _,st in variants]
    lines.append(f'Общих входов {len(a & b)}, только 2¢ {len(a-b)}, только 6¢ {len(b-a)}. Разница включает занятость позиции и защиту.')
    lines.append('Реальных ордеров нет; прежние портфели неизменны.')
    return lines


def report(path,now):
    title=['Smart Window 5m · только новый PAPER · BTC+ETH',f'{datetime.fromtimestamp(START,vol5.LOCAL):%d.%m %H:%M} – {datetime.fromtimestamp(END,vol5.LOCAL):%d.%m %H:%M} Челябинск; 4 отдельные $300, ставка 3%, одна позиция BTC или ETH на портфель, 6% и 5 убытков.', 'Три пары 75/81, 105/111, 135/141с, проверка после ≥250мс, комиссия +2¢, 27–70¢. Первый допущенный вход; повторного входа в рынок нет. Новое время исполнения только по записанному кадру; исходы только официальные.']
    if now<START:return '\n'.join(title+['До начала теста.'])
    if now>=START+13*86400:return '\n'.join(title+['Журнал мог быть очищен.'])
    ws=rows_for(path,now);title.append(f'Рынков с новыми кадрами {len(ws)}; полных 9 кадров {sum(len(w.frames)==9 for w in ws)}; снимков {sum(len(w.frames) for w in ws)}.')
    for name,pairs,levels,verified in VARIANTS:
        st=replay(ws,now,pairs,levels,verified,paper_epoch=True);r=st.result
        title += [f'{name}: {adaptive5.summary(r.closed)} · входов {len(st.trace)} (BTC {st.opens["BTC"]}, ETH {st.opens["ETH"]}) · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}',f'  Проверено {st.attempted}; неполных/просроченных троек {st.missing}; отказы: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)) or 'нет')]
        title.extend(paper_epoch5.row(r,name,adaptive5.summary))
    title += diagnostic(ws,now)
    title += flow_quality(ws,now)
    title += paper_roi_audit.direction_observations(ws,now,slot_for,chart5.control_signal,ASSETS)
    if now>=END:
        title += ['Продолжение наблюдений: одна первая фаза каждого рынка до 10.01 12:00; старые Smart портфели не продолжаются.']
        title += paper_roi_audit.direction_observations(rows_for(path,now,observer_only=True),now,slot_for,chart5.control_signal,ASSETS,since=END)
    if now>=ASK_STUDY_START:
        title += [''] + ask_study_report(ws,now)
    return '\n'.join(title+['Реальных ордеров нет. Портфели не складывать; прибыльность до завершения выборки неизвестна.'])
