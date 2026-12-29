"""Frozen, independent BTC PAPER observation. No account, order or signer access.

Rules were fixed before START. First minute and prior candles are closed; the
second book is confirmation, not a feature from the future. Binance direction
is a hypothesis, never the source of the Polymarket outcome.
"""
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from . import reverse5, vol5, loss_guard5, paper_epoch5
from . import paper_retirement as retirement
from .reverse5_sessions import Event
from .execution import PAPER_BAND, simulate_buy

START = int(datetime(2026, 12, 19, 12, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400
VERSION = 1
CAP = .06


def features(bars, start):
    """Use exactly the same contiguous closed minutes as vol5; no live candle."""
    base = vol5.signal(bars, start)
    if base is None:
        return None
    try:
        rows = bars[-61:-1]
        prior = [math.log(row['c']) for row in rows[:-1]]
        returns = [b-a for a,b in zip(prior, prior[1:])]
        scale = math.sqrt(sum(x*x for x in returns)/len(returns))
        if not math.isfinite(scale) or scale <= 0:
            return None
        def movement(n):
            segment = returns[-n:]
            distance = sum(abs(x) for x in segment)
            change = sum(segment)
            return change/(scale*math.sqrt(n)), (abs(change)/distance if distance else 0.)
        z5, e5 = movement(5)
        z15, e15 = movement(15)
        body = math.log(rows[-1]['c']/rows[-1]['o'])/scale
        if not all(math.isfinite(x) for x in (z5,e5,z15,e15,body)):
            return None
        return {'v': VERSION, 'state': base[0], 'z5': z5, 'z15': z15,
                'e5': e5, 'e15': e15, 'body': body}
    except (ValueError, KeyError, TypeError, IndexError, OverflowError, ZeroDivisionError):
        return None


def classify(feat):
    """Fixed dimensionless gates; no fit on December's losing sequence."""
    try:
        if feat['v'] != VERSION or feat['state'] not in vol5.STATES:
            return None, 'нет новых признаков'
        z5,z15,e5,e15,body = (feat[k] for k in ('z5','z15','e5','e15','body'))
        if not all(math.isfinite(x) for x in (z5,z15,e5,e15,body)) or not (0 <= e5 <= 1.000001 and 0 <= e15 <= 1.000001):
            return None, 'некорректные признаки'
        if feat['state'] == 'high':
            return None, 'защита высокой волатильности'
        if not (abs(z5) >= 1 and abs(z15) >= 1 and z5*z15 > 0 and e5 >= .45 and e15 >= .30):
            return None, 'неопределённый тренд'
        if abs(body) < .5:
            return None, 'слабая первая минута'
        side = 'up' if body > 0 else 'down'
        return side, 'тренд' if body*z5 > 0 else 'отскок'
    except (KeyError, TypeError, ValueError):
        return None, 'нет новых признаков'


def entry(start, samples, stake, *, classifier=classify, selected_pair=None, confirmation_ms=5000, max_ask_growth=.02):
    pair = selected_pair if selected_pair is not None else vol5.select(sorted(samples))
    if not pair:
        return None, 'нет пары снимков'
    t,u = pair
    if u-t < confirmation_ms:
        return None, 'нет пары снимков'
    try:
        first, second = decode_snapshot(samples[t]), decode_snapshot(samples[u])
        side, reason = classifier(first.get('adaptive5'))
        if side is None:
            return None, reason
        a = vol5._frame(first, start+t)
        b = vol5._frame(second, start+u, start+t+confirmation_ms)
        fee = first.get('fee_schedule')
        if not a or not b or not fee or fee != second.get('fee_schedule'):
            return None, 'стаканы или комиссия'
        # Same geometry, full stake and cost band as the reversal control.
        if not vol5.entries(('normal',side),a,b,fee,max_ask_growth=max_ask_growth).get(vol5.RULES[1]):
            return None, 'условия цены/глубины'
        i = 0 if side == 'up' else 2
        # Demand non-decreasing normalized quote for chosen side across the delay.
        # Ask changes are only a confirmation proxy, not executed trades or bids.
        if b[i]/(b[0]+b[2]) < a[i]/(a[0]+a[2])-1e-9:
            return None, 'нет подтверждения стаканом'
        fills = [simulate_buy([frame[i:i+2]],stake,0.,.02,fee,band=PAPER_BAND) for frame in (a,b)]
        if not all(fills) or not math.isfinite(fills[1]['shares']):
            return None, 'не хватает глубины на ставку'
        return (side,fills[1]['shares'],start+u,reason), None
    except (ValueError,KeyError,TypeError,IndexError,AttributeError,OverflowError,ZeroDivisionError):
        return None, 'некорректный снимок'


@dataclass
class DayGuard:
    day: str | None = None
    opening: float = 300.
    peak: float = 300.
    stopped: bool = False

    def observe(self, stamp, equity):
        day = datetime.fromtimestamp(stamp/1000,vol5.LOCAL).date().isoformat()
        if day != self.day:
            self.day, self.opening, self.peak, self.stopped = day,equity,equity,False
        self.peak = max(self.peak,equity)

    def permits(self, stake, equity):
        # Worst-case loss includes the entire proposed stake. One position only.
        if self.stopped or equity-stake < max(self.opening,self.peak)-CAP*self.opening-1e-8:
            self.stopped = True
            return False
        return True


@dataclass
class Recovery:
    """Independent comparison: after 3 closed losses, wait at least 30 min.
    Then 2 consecutive eligible observations in the same regime/side, at most
    10 min apart; no outcome of an unentered trade is used.
    """
    losses: int = 0
    until: int = 0
    last: tuple | None = None

    def settle(self, stamp, pnl):
        self.losses = self.losses+1 if pnl < 0 else 0
        if self.losses >= 3:
            self.until = stamp+30*60*1000
            self.last = None

    def permits(self, stamp, side, mode):
        if not self.until:
            return True
        if stamp < self.until:
            return False
        prior = self.last
        self.last = stamp,side,mode
        if prior and 0 < stamp-prior[0] <= 10*60*1000 and (side,mode)==prior[1:]:
            self.until = self.losses = 0
            self.last = None
            return True
        return False

    def reject(self):
        if self.until:
            self.last = None


@dataclass
class Result:
    balance: float = reverse5.BANK
    opened: tuple | None = None
    closed: list = field(default_factory=list)  # settlement timestamp, stake, pnl, regime
    peak: float = reverse5.BANK
    dd: float = 0.
    skips: Counter = field(default_factory=Counter)
    modes: Counter = field(default_factory=Counter)
    guard: DayGuard = field(default_factory=DayGuard)
    recovery: Recovery = field(default_factory=Recovery)

    events: list = field(default_factory=list)
    entry_event: Event | None = None

    def settle(self, through):
        if self.opened is None:
            return
        side, shares, stake, winner, known, mode = self.opened
        if winner not in vol5.SIDES or known is None or known*1000 > through:
            return
        # New day opens at pre-settlement equity (open stake at cost).
        self.guard.observe(known*1000,self.balance+stake)
        payout = shares if side == winner else 0.
        self.balance += payout
        self.guard.observe(known*1000,self.balance)
        self.peak = max(self.peak,self.balance)
        self.dd = max(self.dd,self.peak-self.balance)
        self.closed.append((known*1000,stake,payout-stake,mode))
        self.recovery.settle(known*1000,payout-stake)
        if self.entry_event is not None:
            e = self.entry_event
            self.events.append(Event('close', known*1000, e.start, e.entered, side,
                                     stake, e.cost, self.balance,
                                     self.balance-reverse5.BANK, payout-stake))
            self.entry_event = None
        self.opened = None


def replay(rows, now, *, adaptive, dynamic, protected=False, cooldown=False,
           start_at=START, end_at=END, adaptive_entry=entry,
           market_asset="BTC", collect_events=False, audit=None, pair_selector=None,
           wait_pair=None, exact_pair=False, loss_streak=False, paper_stake_percent=3,
           paper_epoch=False, epoch_alias=False, epoch_entry=None):
    kwargs=dict(adaptive=adaptive,dynamic=dynamic,protected=protected,cooldown=cooldown,
                start_at=start_at,end_at=end_at,adaptive_entry=adaptive_entry,
                market_asset=market_asset,collect_events=collect_events,audit=audit,
                pair_selector=pair_selector,wait_pair=wait_pair,exact_pair=exact_pair,
                loss_streak=loss_streak,paper_stake_percent=paper_stake_percent)
    if not paper_epoch or not paper_epoch5.splitting(now,start_at,end_at):
        return _replay(rows,now,**kwargs)
    rows=list(rows)
    old=_replay(rows,now,**{**kwargs,'end_at':paper_epoch5.START})
    old.epoch_split=True
    old.epoch_result=None
    old.epoch_alias=epoch_alias
    earliest=paper_epoch5.earliest(old)
    if earliest is not None and not epoch_alias:
        old.epoch_result=_replay(rows,now,**{**kwargs,'start_at':paper_epoch5.START,
            'dynamic':True,'protected':False,'cooldown':False,
            'loss_streak':False,'paper_stake_percent':1,'audit':None,
            'adaptive_entry':epoch_entry if epoch_entry is not None else adaptive_entry,
            'disable_loss_streak':True,'not_before_ms':earliest})
    return old


def _replay(rows, now, *, adaptive, dynamic, protected=False, cooldown=False,
           start_at=START, end_at=END, adaptive_entry=entry,
           market_asset="BTC", collect_events=False, audit=None, pair_selector=None,
           wait_pair=None, exact_pair=False, loss_streak=False, paper_stake_percent=3,
           disable_loss_streak=False,not_before_ms=0):
    if type(paper_stake_percent) is not int or paper_stake_percent not in (1, 2, 3):
        raise ValueError("unsupported PAPER stake percentage")
    if not dynamic and paper_stake_percent != 3:
        raise ValueError("variable PAPER percentage requires dynamic sizing")
    r = Result()
    if loss_streak and protected:
        raise ValueError("use one independent protection rule")
    streak = loss_guard5.LossGuard()
    if loss_streak:
        from .triple5 import LossStreakGuard
        streak = LossStreakGuard()

    def settle(through):
        n = len(r.closed)
        r.settle(through)
        if len(r.closed)>n:
            stamp,_,pnl,_=r.closed[-1]
            streak.settle(stamp,pnl)
        streak.observe(through)

    def record(window, reason):
        if audit is not None:
            audit[window] = reason
    for asset,start,samples,winner,known in rows:
        if asset != market_asset or not start_at*1000 <= start < end_at*1000:
            continue
        pair = pair_selector(start,samples) if pair_selector is not None else vol5.select(sorted(samples))
        if not pair:
            r.skips['нет пары снимков'] += 1
            record(start, 'нет пары снимков')
            r.recovery.reject()
            continue
        stamp = start+pair[1]
        if stamp > now*1000:
            continue
        if stamp < not_before_ms:
            r.skips[paper_epoch5.WAIT_REASON] += 1
            record(start, paper_epoch5.WAIT_REASON)
            continue
        settle(stamp)
        if r.opened is not None and wait_pair is not None:
            # Only select at/after the recorded receipt of the actual outcome,
            # never another price after a failed execution.
            known=r.opened[4]
            later=wait_pair(start,samples,known*1000) if known is not None and known*1000<=now*1000 else None
            if later and start+later[1]<=now*1000:
                pair=later
                stamp=start+pair[1]
                settle(stamp)
        if r.opened is not None:
            r.skips['предыдущая позиция не рассчитана'] += 1
            record(start, 'предыдущая позиция не рассчитана')
            continue
        r.guard.observe(stamp,r.balance)
        stake = math.floor(r.balance*paper_stake_percent+1e-9)/100 if dynamic else reverse5.STAKE
        if stake <= 0 or stake > r.balance:
            r.skips['не хватает баланса'] += 1
            record(start, 'не хватает баланса')
            continue
        if adaptive:
            trade,reason = adaptive_entry(start,{t:samples[t] for t in pair} if exact_pair else samples,stake)
        else:
            trade,reason = reverse5.entry(start,samples,stake=stake)
            if trade:
                trade = (*trade,'разворот контроль')
        if trade is None:
            r.skips[reason] += 1
            record(start, reason)
            r.recovery.reject()
            continue
        side,shares,_,mode = trade
        if not disable_loss_streak and not streak.permits(stamp):
            r.skips['пауза после 5 убытков подряд'] += 1
            record(start, 'пауза после 5 убытков подряд')
            r.recovery.reject()
            continue
        if protected and not r.guard.permits(stake,r.balance):
            r.skips['дневной лимит потери/отдачи пика'] += 1
            record(start, 'дневной лимит потери/отдачи пика')
            continue
        if cooldown and not r.recovery.permits(stamp,side,mode):
            r.skips['пауза и проверка восстановления'] += 1
            record(start, 'пауза и проверка восстановления')
            continue
        record(start, None)
        r.balance -= stake
        r.opened = (side,shares,stake,winner,known,mode)
        if collect_events:
            r.entry_event = Event('open', stamp, start, stamp, side, stake, stake/shares,
                                  r.balance, r.balance+stake-reverse5.BANK)
            r.events.append(r.entry_event)
        r.modes[mode] += 1
    settle(now*1000)
    if loss_streak: r.loss_streak=streak  # existing historical five-loss arm unchanged
    else: r.prospective_loss_streak=streak
    return r


def summary(closed):
    n = len(closed)
    if not n:
        return '0 закрытий · ROI не измерен'
    net = sum(x[2] for x in closed)
    stake = sum(x[1] for x in closed)
    return (f'{sum(x[2]>0 for x in closed)}/{n} побед · ${net:+.2f} · ROI {net/stake:+.2%}'
            f' · без лучшей ${net-max(x[2] for x in closed):+.2f}')


def report(path, now):
    lines = ['BTC 5m · адаптивный PAPER v1',
             '19.12 12:00 – 26.12 12:00 Челябинск · $300 на вариант · одна позиция.',
             'Фиксированные правила: тренд, подтверждение отскока, пропуск неопределённости/высокой волатильности.',
             '5–12 с, +2¢, комиссия, максимум 70¢. Дневная защита: 6% от баланса начала дня, включая риск следующей ставки.']
    if now < START:
        return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now >= START+13*86400:
        return '\n'.join(lines+['Исходный журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows = list(vol5._windows(db,now,since=START+300,until=END+1,include_known=True))
    btc = [x for x in rows if x[0]=='BTC']
    common = []
    for row in btc:
        _,start,samples,*rest = row
        pair = vol5.select(sorted(samples))
        if pair:
            try:
                feat = decode_snapshot(samples[pair[0]]).get('adaptive5')
                if isinstance(feat,dict) and feat.get('v')==VERSION:
                    common.append(row)
            except (TypeError,ValueError,KeyError):
                pass
    lines.append(f'Наблюдалось окон BTC: {len(btc)}; пары с признаками v1: {len(common)}.')
    lines.append('Принимаются новые окна.' if now<END else 'Новые входы завершены.')
    lines.append('Без входов: $300, P/L $0, просадка $0.')
    for label,adaptive,dynamic,protected,cooldown,data in [
              ('Контроль разворот $9',False,False,False,False,btc),
              ('Контроль разворот 3%',False,True,False,False,btc),
              ('Контроль 3% на общих окнах v1',False,True,False,False,common),
              ('Режим 3%',True,True,False,False,btc),
              ('Режим 3% + дневная защита',True,True,True,False,btc),
              ('Режим 3% + пауза',True,True,False,True,btc)]:
        r = replay(data,now,adaptive=adaptive,dynamic=dynamic,protected=protected,cooldown=cooldown,
                   end_at=retirement.end_at('adaptive5',label,END))
        lines += [f'{retirement.label("adaptive5",label,now)}: {summary(r.closed)}',f'  Свободно ${r.balance:.2f} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f}']
        daily=defaultdict(list)
        for row in r.closed:
            daily[datetime.fromtimestamp(row[0]/1000,vol5.LOCAL).strftime('%d.%m')].append(row)
        if daily:
            lines.append('  По дате расчёта: '+'; '.join(f'{d} {len(v)} / ${sum(x[2] for x in v):+.2f}' for d,v in sorted(daily.items())))
        full_days=[]
        dt=datetime.fromtimestamp(START,vol5.LOCAL).replace(hour=0,minute=0,second=0,microsecond=0)+timedelta(days=1)
        while dt.timestamp()+86400 <= min(now,retirement.end_at('adaptive5',label,END)):
            full_days.append(dt.strftime('%d.%m'))
            dt+=timedelta(days=1)
        if full_days:
            wins=sum(sum(x[2] for x in daily.get(d,[]))>0 for d in full_days)
            lines.append(f'  Плюсовых полных календарных дней: {wins}/{len(full_days)}.')
        if adaptive:
            lines.append('  Режимы: '+ '; '.join(f'{m}: {summary([x for x in r.closed if x[3]==m])}' for m in ('тренд','отскок')))
            lines.append('  Пропуски: '+ '; '.join(f'{k}: {v}' for k,v in r.skips.most_common(5)))
        if cooldown:
            lines.append(f'  Временной паузой отклонено: {r.skips["пауза и проверка восстановления"]}.')
        if protected:
            lines.append(f'  Дневным лимитом отклонено: {r.skips["дневной лимит потери/отдачи пика"]}.')
    lines.append('Только расчёт по журналу. Нет доказанной доходности. Основной счёт и прежние тесты не изменены.')
    return '\n'.join(lines)
