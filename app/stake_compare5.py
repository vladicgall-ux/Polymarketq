"""Read-only forward PAPER comparison; no order, wallet, signing or engine integration.
The existing 3% journal and all original tests remain untouched. Only the
simulated stake percentage varies on six independent hypothetical portfolios.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3
from . import adaptive5, chart5, vol5, loss_guard5, paper_epoch5

START = int(datetime(2026, 12, 29, 10, 30, tzinfo=vol5.LOCAL).timestamp())
END = START + 48*3600
PERCENTAGES = (1, 2, 3)
ASSETS = ('BTC', 'ETH')
DAILY_REASON = 'дневной лимит потери/отдачи пика'


def compare(rows, now, asset):
    common = sorted((r for r in rows if r[0] == asset and START*1000 <= r[1] < END*1000
                     and chart5.feature_for(r[2],r[1],now) is not None), key=lambda r:r[1])
    if len({r[1] for r in common}) != len(common):
        raise ValueError('duplicate paper windows')
    variants = []
    for pct in PERCENTAGES:
        audit = {}
        result = adaptive5.replay(common, now, adaptive=True, dynamic=True, protected=True,
            start_at=START, end_at=END, paper_epoch=True, epoch_alias=pct!=1, market_asset=asset, collect_events=True, audit=audit,
            paper_stake_percent=pct, adaptive_entry=lambda s,w,k:chart5.control(s,w,k,max_ask_growth=.06))
        variants.append((pct,result,audit))
    return common, variants


def report(path, now):
    lines = ['PAPER · независимое сравнение ставки 1% / 2% / 3% · BTC и ETH',
        f'{datetime.fromtimestamp(START,vol5.LOCAL):%d.%m %H:%M} – {datetime.fromtimestamp(END,vol5.LOCAL):%d.%m %H:%M} Челябинск; шесть виртуальных $300, одна позиция на портфель.',
        'Только размер виртуальной ставки меняется; ASK ≤6¢, запас +2¢, комиссия, полная глубина, 27–70¢ (сырой ask ≥20¢), сигнал и подтверждение одинаковые. Дневная защита 6% и 5 подряд убытков сохранены.']
    if now < START:
        return '\n'.join(lines+['До начала теста.'])
    if now >= START+13*86400:
        return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        rows = list(vol5._windows(db,now,since=START+300,until=min(END+301,now+301),include_known=True))
    for asset in ASSETS:
        raw = [r for r in rows if r[0] == asset and START*1000 <= r[1] < END*1000]
        common, variants = compare(raw, now, asset)
        lines.append(f'{asset}: записано {len(raw)} окон, общих пригодных {len(common)}.')
        for pct, r, audit in variants:
            entries = sum(v is None for v in audit.values())
            c = Counter(v for v in audit.values() if v is not None)
            lines.append(f'  {asset} ставка {pct}%: {adaptive5.summary(r.closed)} · входов {entries} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            lines.append(f'    Отказы: лимит 6% {c[DAILY_REASON]}, 5 убытков {c[loss_guard5.REASON]}, занятость {c["предыдущая позиция не рассчитана"]}; прочие {sum(c.values())-c[DAILY_REASON]-c[loss_guard5.REASON]-c["предыдущая позиция не рассчитана"]}.')
            lines.extend(paper_epoch5.row(r,f'{asset} историческая ставка {pct}%',adaptive5.summary))
        sets = [{s for s,v in a.items() if v is None} for _,_,a in variants]
        lines.append(f'  Входы: общих для трёх {len(set.intersection(*sets))}; 1% против 3%: только 1% {len(sets[0]-sets[2])}, только 3% {len(sets[2]-sets[0])}; 2% против 3%: только 2% {len(sets[1]-sets[2])}, только 3% {len(sets[2]-sets[1])}.')
    return '\n'.join(lines+['Новые окна принимаются.' if now<END else 'Новые окна завершены; открытые ждут официальных исходов.', 'Никаких реальных ордеров; виртуальные результаты не складывать; прежние портфели не меняются.'])
