"""Prospective independent matched controls vs Binance Proxy60 confirmation."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import math
from pathlib import Path
import sqlite3
from . import adaptive5, chart5, vol5, loss_guard5, paper_epoch5
from .report_decode import decode as decode_snapshot
from .binance_proxy60 import VERSION
from .binance_kline60 import VERSION as KLINE_VERSION, SOURCE as KLINE_SOURCE

START=int(datetime(2026,12,27,22,25,tzinfo=vol5.LOCAL).timestamp())
END=START+7*86400
ASSETS=('BTC','ETH')
KLINE_START=int(datetime(2026,12,27,22,45,tzinfo=vol5.LOCAL).timestamp())
KLINE_END=END


def enrolled(epoch,asset):
    return asset in ASSETS and START<=epoch<END


def marker(start,samples,t,*,kline=False):
    try:
        row=decode_snapshot(samples[t]).get('binance_proxy60')
        if kline:
            row=row.get('kline1s') if isinstance(row,dict) else None
            if not isinstance(row,dict) or row.get('source')!=KLINE_SOURCE:return None
        if (isinstance(row,dict) and row.get('v')==(KLINE_VERSION if kline else VERSION) and row.get('epoch')==start//1000
                and row.get('observed_ms')==start+t and row.get('decision_end')==(start+t)//1000-1):
            return row
    except (ValueError,TypeError,AttributeError,KeyError):pass
    return None


def direction(row):
    if row is None:return None,'Proxy60: нет записанного кадра'
    status=row.get('status')
    reasons={'stale':'Proxy60: устаревшие данные','opening_gap':'Proxy60: неполный старт 60с',
             'decision_gap':'Proxy60: неполное текущее окно 60с','neutral':'Proxy60: нет направления'}
    if status!='ok':return None,reasons.get(status,'Proxy60: некорректный статус')
    try:
        a,b=row['opening'],row['decision']
        if not (a['coverage']==b['coverage']==60 and all(isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v) and v>0 for v in (a['price'],b['price']))
                and isinstance(row['age_ms'],(int,float)) and 0<=row['age_ms']<=2000):
            return None,'Proxy60: некорректные данные'
        side='up' if b['price']>a['price'] else 'down' if b['price']<a['price'] else None
        if side not in vol5.SIDES or side!=row.get('direction'):return None,'Proxy60: несогласованное направление'
        return side,None
    except (ValueError,KeyError,AttributeError,TypeError):return None,'Proxy60: некорректные данные'


def candidate(start,samples,stake,*,kline=False):
    trade,reason=chart5.control(start,samples,stake)
    if not trade:return trade,reason
    pair=vol5.select(sorted(samples))
    if not pair:return None,'нет пары снимков'
    side,reason=direction(marker(start,samples,pair[1],kline=kline))
    if reason:return None,reason
    if side!=trade[0]:return None,'Proxy60: не подтвердил сторону разворота'
    return trade,None


def study_rows(rows,now,asset,*,kline=False):
    """Never include pre-deploy or unobserved data in matched controls."""
    matched=[]; rejected=Counter(); observed=0;accuracy=Counter(); coverage=Counter()
    for r in rows:
        a,start,samples,winner,known=r
        if a!=asset or not enrolled(start//1000,a) or (kline and start//1000<KLINE_START):continue
        observed+=1
        pair=vol5.select(sorted(t for t in samples if start+t<=now*1000))
        if pair is None:rejected['нет пары']+=1;continue
        if chart5.feature_for({t:samples[t] for t in pair},start,now) is None:
            rejected['нет признаков контроля']+=1;continue
        first,second=(marker(start,samples,t,kline=kline) for t in pair)
        if first is None or second is None:rejected['нет нового журнала Proxy60 на обоих кадрах']+=1;continue
        # No later pair replacement. Include all recorded proxy statuses in the control.
        if not (winner in vol5.SIDES and isinstance(known,int) and start+300000<=known*1000<=now*1000):winner=known=None
        subset={t:samples[t] for t in pair};matched.append((a,start,subset,winner,known))
        proxy,reason=direction(second);coverage[reason or 'Proxy60: полный']+=1
        if proxy and winner:
            try:
                payload=decode_snapshot(subset[pair[1]]);price=payload['spot'];opening=payload['open_price']
                if not all(isinstance(x,(int,float)) and math.isfinite(x) and x>0 for x in (price,opening)) or price==opening:continue
                spot='up' if price>opening else 'down'
            except (TypeError,ValueError,KeyError,AttributeError):continue
            accuracy['n']+=1;accuracy['proxy']+=int(proxy==winner);accuracy['spot']+=int(spot==winner)
            if proxy==spot:accuracy['agree']+=1;accuracy['agree_win']+=int(proxy==winner)
    return matched,observed,rejected,coverage,accuracy


def report(path,now):
    lines=['Binance Proxy60 · независимые BTC/ETH PAPER тесты',
           '27.12 22:25 – 03.01 22:25 Челябинск; 4 отдельные $300; 3% ставки, одна позиция, дневная защита 6% и 5 убытков подряд.',
           'Те же /chart5 контроль, два кадра 5–12с, комиссия +2¢, 27–70¢. Кандидат: Proxy60 должен подтвердить сторону исходного сигнала на втором кадре. USDT не официальный Chainlink USD.',
           'Старые тесты не изменены; только новые окна с отметкой Proxy60 в обоих кадрах, отсутствие покрытия блокирует только кандидата.']
    if now<START:return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now>=START+13*86400:return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows=list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    fmt=lambda c:', '.join(f'{k}: {v}' for k,v in c.most_common()) or 'нет'
    for asset in ASSETS:
        matched,n,rejected,coverage,acc=study_rows(rows,now,asset)
        lines.append(f'{asset}: окон {n}, общих пар {len(matched)}; исключено: {fmt(rejected)}.')
        lines.append(f'  Диагностика второго кадра: {fmt(coverage)}.')
        if acc['n']:
            lines.append(f'  Направление (не сделки): Proxy60 {acc["proxy"]}/{acc["n"]}, spot {acc["spot"]}/{acc["n"]}, согласие {acc["agree_win"]}/{acc["agree"]}; только официальный известный итог.')
        else:lines.append('  Направление: нет общей закрытой выборки.')
        for name,fn in [('Контроль',chart5.control),('Контроль + Proxy60',candidate)]:
            audit={};r=adaptive5.replay(matched,now,adaptive=True,dynamic=True,protected=True,start_at=START,end_at=END,paper_epoch=True,
                   adaptive_entry=fn,market_asset=asset,collect_events=True,audit=audit)
            lines.append(f'  {asset} {name}: {adaptive5.summary(r.closed)} · входов {sum(v is None for v in audit.values())} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
            lines.append('    Отказы: '+fmt(r.skips))
            lines.extend(paper_epoch5.row(r,f'{asset} {name}',adaptive5.summary))
    if now>=KLINE_START:
        lines.extend(['', 'Binance Kline60 · отдельная проверка восстановления, BTC/ETH PAPER',
                      '27.12 22:45 – 03.01 22:25 Челябинск; 4 новых независимых $300; прежние комиссии, цены и защиты.',
                      'Только фактические закрытые секунды Binance; REST восстановление доступно лишь с момента получения. Старый aggTrade неизменен.'])
        for asset in ASSETS:
            matched,n,rejected,coverage,acc=study_rows(rows,now,asset,kline=True)
            lines.append(f'{asset} Kline60: окон {n}, общих пар {len(matched)}; исключено: {fmt(rejected)}.')
            lines.append(f'  Диагностика второго кадра: {fmt(coverage)}.')
            if acc['n']:
                lines.append(f'  Направление: Kline60 {acc["proxy"]}/{acc["n"]}, spot {acc["spot"]}/{acc["n"]}; не winrate сделок.')
            for name,fn in [('Контроль Kline60',chart5.control),('Контроль + Kline60',lambda s,f,stake:candidate(s,f,stake,kline=True))]:
                audit={};r=adaptive5.replay(matched,now,adaptive=True,dynamic=True,protected=True,start_at=KLINE_START,end_at=KLINE_END,paper_epoch=True,
                       adaptive_entry=fn,market_asset=asset,collect_events=True,audit=audit)
                lines.append(f'  {asset} {name}: {adaptive5.summary(r.closed)} · входов {sum(v is None for v in audit.values())} · открыто {int(r.opened is not None)} · просадка ${r.dd:.2f} · свободно ${r.balance:.2f}')
                lines.append('    Отказы: '+fmt(r.skips))
                lines.extend(paper_epoch5.row(r,f'{asset} {name}',adaptive5.summary))
    lines.append('Окна принимаются.' if now<END else 'Новые окна завершены; открытые ждут официального итога.')
    lines.append('Реальных ордеров нет; независимые портфели не складывать.')
    return '\n'.join(lines)
