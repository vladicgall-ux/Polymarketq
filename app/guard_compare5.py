"""Independent read-only PAPER trials. No trading engine or journal writes.
Only the existing daily 6% cap varies, against an equal-start shadow control.
The original studies and their cutoff dates remain untouched.
"""
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3
from . import adaptive5, chart5, smart_window5 as smart, vol5

START = int(datetime(2026,12,29,16,0,tzinfo=vol5.LOCAL).timestamp())
END = int(datetime(2026,12,31,12,0,tzinfo=vol5.LOCAL).timestamp())
CAP_REJECTION = 'дневной лимит потери/отдачи пика'


def chart_rows(path, now):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        raw=list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    raw=[r for r in raw if r[0]=='BTC' and START*1000 <= r[1] < END*1000]
    return raw,[r for r in raw if chart5.feature_for(r[2],r[1],now) is not None]


def compare_chart(rows,now):
    args=dict(adaptive=True,dynamic=True,start_at=START,end_at=END,adaptive_entry=chart5.control,
              market_asset='BTC',paper_stake_percent=1,disable_loss_streak=True,collect_events=True)
    return (adaptive5._replay(rows,now,protected=True,**args),
            adaptive5._replay(rows,now,protected=False,**args))


def compare_smart(windows,now):
    visible=[w for w in windows if START*1000 <= w.start < END*1000]
    args=dict(pairs=3,levels=10,verified=False,stake_percent=1,disable_loss_streak=True)
    return (smart._replay(visible,now,disable_risk_pauses=False,**args).result,
            smart._replay(visible,now,disable_risk_pauses=True,**args).result)


def line(name, guarded,r):
    prefix='Новый PAPER 1% / защита 6%' if guarded else 'Теневой контроль 1% / без паузы'
    return (f'  {prefix} · {name}: {adaptive5.summary(r.closed)} · входов {len(r.closed)+int(r.opened is not None)} '
            f'· открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f} '
            f'· отказы дневной защиты {r.skips[CAP_REJECTION]}')


def report(path,now):
    stamp=lambda t:datetime.fromtimestamp(t,vol5.LOCAL).strftime('%d.%m %H:%M')
    title=['Отдельное PAPER сравнение дневной защиты 6% и отсутствия паузы',
           f'{stamp(START)} – {stamp(END)} Челябинск; 2 отдельных виртуальных $300, ставка 1%, одна позиция.',
           'Для каждого теста теневой контроль с тем же стартовым балансом, сигналом, ценой, глубиной, комиссией, временем и окнами; пауза после 5 убытков отключена во всех 4 расчётах. Теневые строки диагностические, не складывать с портфелями.']
    if now<START:return '\n'.join(title+['До начала теста.'])
    if now>=START+13*86400:return '\n'.join(title+['Журнал мог быть очищен.'])
    raw,common=chart_rows(path,now)
    ws=[w for w in smart.rows_for(path,now) if START*1000<=w.start<END*1000]
    title.append(f'BTC контроль: наблюдалось {len(raw)} окон, общих пригодных {len(common)}. Smart BTC+ETH: наблюдалось {len(ws)} окон, полных 9 кадров {sum(len(w.frames)==9 for w in ws)}.')
    for name,pair in [('BTC контроль',compare_chart(common,now)),('Smart три пары, 10 уровней',compare_smart(ws,now))]:
        for guarded,r in zip((True,False),pair):title.append(line(name,guarded,r))
    return '\n'.join(title+['Новые окна принимаются.' if now<END else 'Новые окна завершены; ожидание официальных исходов.','Реальных ордеров нет.'])
