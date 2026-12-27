"""Forward-only BTC experiment: one position and one shared PAPER wallet.
No outcomes in routing or threshold learning. Existing journals/portfolios untouched.
"""
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import datetime
import json
from .report_decode import decode as decode_snapshot
import math
import sqlite3
from pathlib import Path
from . import adaptive5, bounce5, fill5audit, vol5
from . import paper_retirement as retirement

START = int(datetime(2026,12,22,22,tzinfo=vol5.LOCAL).timestamp())
QUALITY_START = int(datetime(2026,12,23,0,25,tzinfo=vol5.LOCAL).timestamp())
END = bounce5.END
MIN_COST = .27
LOOKBACK = 96
MIN_HISTORY = 24
NAMES = {'v1':'Адаптивный v1', 'bounce':'BTC отскок',
         'protected':'Защищённый разворот', 'route':'Адаптивные режимы'}


def valid(feat):
    return adaptive5.classify(feat)[1] not in (
        'нет новых признаков','некорректные признаки','защита высокой волатильности')


def threshold(history, state):
    # Outcome-free, state-specific 60th percentile of earlier normalised movement.
    # Bounded threshold and strict fallback; no fit or tuning on December P/L.
    xs = sorted(v for s,v in history if s==state)
    if len(xs) < MIN_HISTORY:
        return 1.
    return max(.65,min(1.25,xs[math.ceil(.60*len(xs))-1]))


def thresholds(rows, now):
    history=deque(maxlen=LOOKBACK)
    out={}
    for asset,start,samples,*_ in sorted(rows,key=lambda r:r[1]):
        if asset!='BTC':continue
        f=bounce5.feature_for(samples,start,now)
        if not valid(f):continue
        state=f['state']
        out[start]=threshold(history,state)
        # Only prior windows can influence a threshold; current window appended after.
        history.append((state,abs(f['z15'])))
    return out


def v1_signal(f, z):
    if not valid(f):
        return adaptive5.classify(f)
    if not (abs(f['z5'])>=1 and abs(f['z15'])>=z and f['z5']*f['z15']>0
            and f['e5']>=.45 and f['e15']>=.30):
        return None,'неопределённый тренд'
    if abs(f['body'])<.5:
        return None,'слабая первая минута'
    return ('up' if f['body']>0 else 'down'), ('тренд' if f['body']*f['z5']>0 else 'отскок')


def bounce_signal(f,z):
    if not valid(f):
        return adaptive5.classify(f)
    if abs(f['z15'])<z or f['e15']<.30:
        return None,'нет выраженного движения за 15 минут'
    if abs(f['body'])<.5:return None,'слабая первая минута'
    if f['body']*f['z15']>=0:return None,'первая минута не против движения'
    return ('up' if f['body']>0 else 'down'),'отскок'


def signals(first,z):
    f=first.get('adaptive5')
    if not valid(f):
        return {},adaptive5.classify(f)[1]
    direct={}
    for k,fn in [('v1',v1_signal),('bounce',bounce_signal)]:
        side,mode=fn(f,z)
        if side:direct[k]=(side,mode,True,False)
    side,mode,confirm,protect=fill5audit._side(first,'protected')
    if side:direct['protected']=(side,mode,confirm,protect)
    # Match the existing routed control's regime logic.
    if f['state']=='calm':
        if 'protected' in direct:
            direct['route']=(direct['protected'][0],'тихий рынок: разворот',False,True)
    else:
        side,mode=v1_signal(f,z)
        if side is None and mode=='неопределённый тренд':side,mode=bounce_signal(f,z)
        if side:direct['route']=(side,mode,True,True)
    return direct,None


def choice(first,z,kind):
    sig,reason=signals(first,z)
    if reason:return None,reason,False,False
    if kind not in ('combined','quality'):
        return sig.get(kind,(None,'нет сигнала',False,False))
    # In calm markets route only the quiet-market reversal. Otherwise prioritize
    # directional signals; use protected reversal only if no directional signal,
    # NEVER after a selected signal fails price or depth.
    if first['adaptive5']['state']=='calm':
        eligible=[k for k in ('route','protected') if k in sig]
    else:
        eligible=[k for k in ('route','v1','bounce') if k in sig]
        if not eligible and 'protected' in sig:eligible=['protected']
    if not eligible:return None,'нет сигнала режима',False,False
    if len({sig[k][0] for k in eligible})>1:
        return None,'конфликт направлений',False,False
    key=eligible[0]
    side,mode,confirm,protect=sig[key]
    if kind=='quality':
        feat=first['adaptive5']
        vol=first.get('vol5')
        expected='up' if feat['body']>0 else 'down' if feat['body']<0 else None
        if not vol or list(vol)!=[feat['state'],expected]:
            return None,'несогласованные признаки свечи',False,False
        if abs(feat['body'])<.5:
            return None,'слабая первая минута',False,False
        # The quiet-market route and protected reversal are the same signal,
        # not independent votes. Never reverse against a valid directional
        # model in the calm regime. Require book confirmation for ALL entries.
        if first['adaptive5']['state']=='calm' and any(
                sig[k][0]!=side for k in ('v1','bounce') if k in sig):
            return None,'разворот против направленного сигнала',False,False
        confirm=True
        protect=True
    return side, f'{"+".join(NAMES[k] for k in eligible)}: {mode}', confirm, protect


def entry(start,samples,stake,*,kind='combined',z=1.,fresh=False,audit=None):
    return fill5audit.entry(start,samples,stake,depth=True,retry_fresh=fresh,
                            min_cost=MIN_COST,protect_on_pair=True,strict_depth=kind=='quality',
                            signal=lambda f:choice(f,z,kind),audit=audit)


def report(path,now):
    lines=['BTC 5m · единый портфель · PAPER',
           '22.12 22:00 – 26.12 12:00 Челябинск; только новые окна.',
           'Отдельные $300 на вариант, ставка 3%, одна позиция, дневная защита 6% (пик и риск ставки).',
           '10 уровней, 5–12с, комиссия +2¢, итог 27–70¢. Тихий рынок: разворот; нормальный: направленные кандидаты, разворот только при отсутствии сигнала. Конфликт — пропуск. Один вход на окно.',
           'Порог 15m: 60-й процентиль среди последних 96 пригодных окон, только тот же режим, минимум 24, диапазон 0,65–1,25; при нехватке — 1. Без обучения на исходах.']
    if now<START:return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400:return '\n'.join(lines+['Исходный журнал мог быть очищен.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        raw=list(vol5._windows(db,now,since=max(bounce5.START+300,START-96*300+300),
                               until=min(END+1,now+301),include_known=True))
    raw=sorted((r for r in raw if r[0]=='BTC'),key=lambda r:r[1])
    z=thresholds(raw,now)
    rows=[r for r in raw if START*1000<=r[1]<END*1000]
    lines.append(f'Новых окон {len(rows)}, пригодных признаков без высокой волатильности {sum(r[1] in z for r in rows)}. '
                 +('Окна принимаются.' if now<END else 'Новые входы завершены.'))
    # Count raw signal overlap once per window, not per independent wallet.
    for dynamic in (False,True):
        counts=Counter()
        for _,start,samples,*_ in rows:
            pair=vol5.select(sorted(samples))
            if not pair or start+pair[1]>now*1000:continue
            try:
                first=decode_snapshot(samples[pair[0]])
                ss,_=signals(first,z.get(start,1.) if dynamic else 1.)
                if ss:
                    counts.update(ss.keys())
                    counts['окна с сигналом']+=1
                    counts['совпадения']+=int(len(ss)>1)
                    counts['разные направления']+=int(len({x[0] for x in ss.values()})>1)
            except (ValueError,TypeError,KeyError,AttributeError,IndexError):
                continue
        lines.append(('Относительный' if dynamic else 'Строгий')+' порог: '
                     +', '.join(f'{NAMES.get(k,k)} {counts[k]}' for k in (*NAMES,'окна с сигналом','совпадения','разные направления')))
    for tag,kind,adaptive,fresh in [*( (label,k,False,False) for k,label in NAMES.items() ),
                                  ('Общий: строгий порог','combined',False,False),
                                  ('Общий: относительный порог','combined',True,False),
                                  ('Общий: относительный + свежая пара','combined',True,True)]:
        r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=True,
              start_at=START,end_at=retirement.end_at('combined5',tag,END),
              adaptive_entry=lambda s,w,k:entry(s,w,k,kind=kind,z=z.get(s,1.) if adaptive else 1.,fresh=fresh),
              pair_selector=fill5audit.fresh_pair if fresh else None)
        lines.append(f'\n{retirement.label("combined5",tag,now)}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
        if r.skips:lines.append('  Пропуски: '+', '.join(f'{k} {v}' for k,v in r.skips.most_common()))
        if kind=='combined' and r.modes:lines.append('  Входы: '+', '.join(f'{k} {v}' for k,v in r.modes.most_common()))
        if kind=='combined':
            daily=defaultdict(list)
            for stamp,stake,pnl,mode in r.closed:
                daily[datetime.fromtimestamp(stamp/1000,vol5.LOCAL).strftime('%d.%m')].append(pnl)
            if daily:lines.append('  Закрытия по дням: '+', '.join(f'{day} {len(v)} / ${sum(v):+.2f}' for day,v in sorted(daily.items())))
    lines.append('\nПроверка качества · отдельное сравнение с 23.12 00:25 до 26.12 12:00. Те же окна, 3%, защита 6%, цена 27–70¢ после расходов. Кандидат: разворот только с подтверждением стаканом; в тихом рынке запрет против направленного v1/отскока. Старые варианты не изменены.')
    if now<QUALITY_START:
        lines.append('Новые окна проверки качества ещё не начались.')
    else:
        for label,kind in (('Контроль качества: исходный общий','combined'),
                           ('Кандидат качества: подтверждённый','quality')):
            trace={}
            r=adaptive5.replay(rows,now,adaptive=True,dynamic=True,protected=True,
                start_at=QUALITY_START,end_at=retirement.end_at('combined5',label,END),
                adaptive_entry=lambda s,w,k:entry(s,w,k,kind=kind,z=z.get(s,1.),fresh=True),
                pair_selector=fill5audit.fresh_pair,collect_events=True,audit=trace)
            lines.append(f'{retirement.label("combined5",label,now)}: {adaptive5.summary(r.closed)} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            if r.skips:lines.append('  Пропуски: '+', '.join(f'{k} {v}' for k,v in r.skips.most_common()))
            for e in r.events[-4:]:
                tm=datetime.fromtimestamp(e.stamp/1000,vol5.LOCAL).strftime('%d.%m %H:%M:%S')
                result=('вход' if e.kind=='open' else f'итог ${e.pnl:+.2f}')
                lines.append(f'  {tm} · {e.side.upper()} · {result} · ставка ${e.stake:.2f} · цена {e.cost*100:.2f}¢ · свободно ${e.balance:.2f}')
    lines.append('Не складывать варианты. Только расчёт на журнале; реальных ордеров нет.')
    return '\n'.join(lines)
