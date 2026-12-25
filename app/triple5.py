"""Independent, read-only virtual comparison of the three named BTC controls.
No order or account access; inputs are timestamped, already collected journal rows.
"""
import asyncio
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime
from dataclasses import dataclass
import logging
import math
from pathlib import Path
import sqlite3
import time

from . import adaptive5, bounce5, chart5, fill5audit, reverse5_alerts, reverse5_sessions, vol5
from . import paper_retirement as retirement

START = int(datetime(2026, 12, 24, 3, 15, tzinfo=vol5.LOCAL).timestamp())
END = min(bounce5.END, chart5.END, fill5audit.END)
GUARD_START = int(datetime(2026, 12, 24, 12, 15, tzinfo=vol5.LOCAL).timestamp())
GRACE = 86400
NAMES = ('График контроль', 'Разворот свежая пара', 'Защищённый разворот')
COMBINED = 'Три контроля · общий'
log = logging.getLogger(__name__)


def fresh_entry(start, samples, stake):
    return fill5audit.entry(start, samples, stake, kind='protected', depth=True, retry_fresh=True)


def candidates(start, samples, now):
    # All comparators require the same recorded feature coverage. Neither
    # side nor the winner is used to select the cohort.
    if chart5.feature_for(samples,start,now) is None or bounce5.feature_for(samples,start,now) is None:
        return []
    ordinary = vol5.select(sorted(samples))
    fresh = fill5audit.fresh_pair(start,samples)
    plan = []
    for name,pair,fn in zip(NAMES,(ordinary,fresh,ordinary),(chart5.control,fresh_entry,bounce5.protected_reverse)):
        if pair and start+pair[1] <= now*1000:
            plan.append((start+pair[1],name,fn))
    return sorted(plan,key=lambda x:(x[0],NAMES.index(x[1])))


@dataclass
class LossStreakGuard:
    # Count only officially settled positions; no percentage loss cap here.
    # Stop on the fifth consecutive loss until the next Chelyabinsk day.
    # A streak before triggering carries across midnight; a win resets it.
    losses: int = 0
    max_losses: int = 0
    stopped_day: str | None = None

    @staticmethod
    def day(stamp):
        return datetime.fromtimestamp(stamp/1000,vol5.LOCAL).date().isoformat()

    def observe(self, stamp):
        if self.stopped_day is not None and self.day(stamp)>self.stopped_day:
            self.stopped_day = None
            self.losses = 0

    def settle(self, stamp, pnl):
        self.observe(stamp)
        self.losses = self.losses+1 if pnl<0 else 0
        self.max_losses = max(self.max_losses,self.losses)
        if self.losses>=5:
            self.stopped_day = self.day(stamp)

    def permits(self, stamp):
        self.observe(stamp)
        return self.stopped_day is None


def replay(rows, now, names=NAMES, *, start_at=START, loss_streak=False, end_at=END):
    r = adaptive5.Result()
    streak = LossStreakGuard()
    def settle(stamp):
        n = len(r.closed)
        r.settle(stamp)
        if len(r.closed)>n:
            closed_at,_,pnl,_ = r.closed[-1]
            streak.settle(closed_at,pnl)
        streak.observe(stamp)
    sources = {}
    for asset,start,samples,winner,known in rows:
        if asset != 'BTC' or not start_at*1000 <= start < end_at*1000:
            continue
        plan = candidates(start,samples,now)
        plan = [x for x in plan if x[1] in names]
        if not plan:
            r.skips['нет пары/признаков'] += 1
            continue
        # Process distinct observation times in temporal order. Never let a
        # future frame veto an earlier candidate or improve its quoted fill.
        by_time = defaultdict(list)
        for stamp,name,fn in plan:
            by_time[stamp].append((name,fn))
        for stamp,group in sorted(by_time.items()):
            settle(stamp)
            if r.opened is not None:
                r.skips['предыдущая позиция не рассчитана'] += 1
                continue
            r.guard.observe(stamp,r.balance)
            stake = math.floor(r.balance*3+1e-9)/100
            if not 0 < stake <= r.balance:
                r.skips['не хватает баланса'] += 1
                break
            visible = {t:s for t,s in samples.items() if start+t <= stamp}
            eligible = []
            for name,fn in group:
                trade,reason = fn(start,visible,stake)
                if trade is None:
                    r.skips[reason or 'не прошли условия'] += 1
                elif trade[2]==stamp and math.isfinite(trade[1]) and trade[1]>0:
                    if .27-1e-12 <= stake/trade[1] <= .70+1e-12:
                        eligible.append((name,trade))
                    else:
                        r.skips['общая цена вне 27–70¢'] += 1
                else:
                    r.skips['несовпадение времени снимка'] += 1
            if not eligible:
                continue
            if len({trade[0] for _,trade in eligible}) != 1:
                r.skips['конфликт направлений'] += 1
                break
            if loss_streak:
                if not streak.permits(stamp):
                    r.skips['пауза после 5 убытков подряд'] += 1
                    break
            elif not r.guard.permits(stake,r.balance):
                r.skips['дневной лимит потери/отдачи пика'] += 1
                break
            # Pre-fixed tie priority; no outcome or cheapest-price search.
            chosen,trade = eligible[0]
            side,shares,_,_ = trade
            if not math.isfinite(shares) or shares <= 0:
                r.skips['некорректный объём'] += 1
                break
            sources[start] = tuple(name for name,_ in eligible)
            r.balance -= stake
            r.opened = (side,shares,stake,winner,known,chosen)
            r.entry_event = reverse5_sessions.Event('open',stamp,start,stamp,side,stake,stake/shares,r.balance,r.balance+stake-300.)
            r.events.append(r.entry_event)
            r.modes[chosen] += 1
            if len(eligible)>1:
                r.skips['совпавшие входы объединены'] += len(eligible)-1
            break  # max one event per window, even if a later candidate appears
    settle(now*1000)
    r.loss_streak = streak
    return r,sources


def rows_for(path,now):
    if not START <= now < START+13*86400:
        return []
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        return list(vol5._windows(db,now,since=START+300,until=min(END+300,now+301),include_known=True))


def report(path,now):
    lines=['BTC 5m · три контроля · отдельный PAPER',
           '24.12 03:15 – 26.12 12:00 Челябинск; только новые окна.',
           'Общие признаки; независимые $300 у трёх контролей и $300 у общего. 3%, одна позиция, дневная защита 6%.',
           'Исходные проверки цены/глубины, комиссии и +2¢ сохранены; дополнительно общий итоговый диапазон 27–70¢. Первый допустимый момент; совпадения объединяются, одновременный конфликт отклоняется. При равном времени приоритет: график, свежая пара, защищённый разворот.',
           'Ни один вариант не размещает ордера.']
    if now<START:return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    rows=rows_for(path,now)
    lines.append(f'Новых BTC окон: {sum(a=="BTC" for a,*_ in rows)}; с общими признаками: {sum(bool(candidates(s,w,now)) for a,s,w,*_ in rows if a=="BTC")}.')
    for label,names in [(x,(x,)) for x in NAMES]+[(COMBINED,NAMES)]:
        r,sources=replay(rows,now,names,end_at=retirement.end_at('triple5',label,END))
        lines.append(f'{retirement.label("triple5",label,now)}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · свободно ${r.balance:.2f} · просадка ${r.dd:.2f}')
        if label==COMBINED:
            lines.append('  Входы: '+(', '.join(f'{k}: {v}' for k,v in r.modes.items()) or 'нет'))
            lines.append('  Пропуски/проверки: '+(', '.join(f'{k}: {v}' for k,v in r.skips.most_common(6)) or 'нет'))
            lines.extend('  '+reverse5_sessions.fmt_event(e).replace('\n',' · ') for e in r.events[-4:])
    lines.extend(guard_lines(rows,now))
    return '\n'.join(lines+['Новые окна принимаются.' if now<min(END,retirement.CUTOFF) else 'Новые входы остановлены; ожидаем остающиеся официальные исходы.', 'Раздельные контрольные портфели не складывать с общим.'])


def guard_lines(rows,now):
    lines=['', 'Новый PAPER · сравнение защиты с 24.12 12:15 Челябинск',
           'Те же три контроля в одном портфеле, $300 на вариант, ставка 3%, один вход, одинаковые новые окна до 26.12 12:00.',
           'Контроль 6%; кандидат без лимита 6%: после 5 подряд официально закрытых убытков пауза до следующего местного дня. Победа сбрасывает серию; до срабатывания серия переносится через полночь. Риск потерь выше.']
    if now<GUARD_START:
        return lines+['Новые окна сравнения ещё не начались.']
    lines.append(f'Общих новых BTC окон: {sum(a=="BTC" and GUARD_START*1000 <= start < END*1000 and bool(candidates(start,samples,now)) for a,start,samples,*_ in rows)}.')
    for label,flag in [('Контроль 6%',False),('Защита 5 убытков подряд',True)]:
        result,_=replay(rows,now,start_at=GUARD_START,loss_streak=flag,end_at=retirement.end_at('triple5',label,END))
        g=result.loss_streak
        lines.append(f'{retirement.label("triple5",label,now)}: {adaptive5.summary(result.closed)} · открыто {int(result.opened is not None)} · свободно ${result.balance:.2f} · просадка ${result.dd:.2f}')
        lines.append(f'  Серия убытков: {g.losses}, максимум {g.max_losses}; отклонено защитой: {result.skips["пауза после 5 убытков подряд" if flag else "дневной лимит потери/отдачи пика"]}.')
        if flag:
            lines.append('  Пауза до следующего дня: '+('да' if g.stopped_day else 'нет'))
    return lines


def events_since(path,now,since_ms,*,loss_streak=False):
    r,sources=replay(rows_for(path,now),now,start_at=GUARD_START if loss_streak else START,loss_streak=loss_streak,
                     end_at=retirement.end_at('triple5','Защита 5 убытков подряд' if loss_streak else COMBINED,END))
    return [(e,sources[e.start]) for e in r.events if since_ms<=e.stamp<=now*1000]


async def notify_recent(path,ledger,ui,now,since_ms,*,loss_streak=False):
    if not ui.admin_id():return False
    for e,sources in await asyncio.to_thread(events_since,path,now,since_ms,loss_streak=loss_streak):
        if await asyncio.to_thread(reverse5_alerts.claim,ledger,e.key):
            url=f'https://polymarket.com/event/btc-updown-5m-{e.start//1000}'
            title = 'BTC 5m · защита 5 убытков · PAPER (виртуально)' if loss_streak else 'BTC 5m · три контроля · общий PAPER (виртуально)'
            await ui.notify(title+'\n'+', '.join(sources)+'\n'+reverse5_sessions.fmt_event(e),url)
    return True


async def run_alerts(path,ui):
    main=Path(path).resolve()
    ledger=main.with_name('triple5_notices.sqlite3')
    if ledger.resolve()==main:return
    guard_ledger=main.with_name('triple5_guard_notices.sqlite3')
    since_ms=START*1000  # replay missed journal events after restart, persisted claim prevents duplicates
    guard_since=GUARD_START*1000
    while (now:=int(time.time()))<END+GRACE:
        if now*1000>=since_ms:
            try:
                if await notify_recent(main,ledger,ui,now,since_ms):
                    since_ms=max(since_ms,(now-180)*1000)
            except Exception:
                log.warning('PAPER три контроля: уведомление/журнал недоступны',exc_info=True)
        if now*1000>=guard_since:
            try:
                if await notify_recent(main,guard_ledger,ui,now,guard_since,loss_streak=True):
                    guard_since=max(guard_since,(now-180)*1000)
            except Exception:
                log.warning('PAPER пять убытков: уведомление/журнал недоступны',exc_info=True)
        await asyncio.sleep(40)
