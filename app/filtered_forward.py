"""Independent PAPER-only forward ledger of the exact accepted filtered comparison signals.
No backfill, no orders, no changes to comparison/fill parameters or main account.
"""
from datetime import datetime, timezone, timedelta
import sqlite3
from contextlib import closing
from . import config
from .execution import simulate_buy, valid_fee_schedule
from .calibration import comparison_report

LOCAL = timezone(timedelta(hours=5))
START = int(datetime(2026, 12, 31, 0, 15, tzinfo=LOCAL).timestamp())
END = int(datetime(2027, 1, 10, 12, tzinfo=LOCAL).timestamp())
SQL = '''CREATE TABLE IF NOT EXISTS paper_filtered_forward (
 slug TEXT PRIMARY KEY, asset TEXT NOT NULL, opened_ts REAL NOT NULL, end_ts INTEGER NOT NULL,
 side TEXT NOT NULL, stake REAL NOT NULL, shares REAL NOT NULL, fee REAL NOT NULL, entry REAL NOT NULL,
 p_model REAL NOT NULL, edge REAL NOT NULL, pnl REAL, closed_ts INTEGER, winner TEXT)'''


def enabled():
    return config.MODE == 'paper' and config.TOKEN.partition(':')[0] == '9294289999'


def record(c, slug, asset, end, now, side, decision, asks, cfg):
    if not (enabled() and START <= now < END and end <= END and asset in ('BTC', 'ETH') and now < end and valid_fee_schedule(cfg.get('fee_schedule'))):
        return False
    if c.execute('SELECT 1 FROM paper_filtered_forward WHERE slug=? OR (asset=? AND pnl IS NULL)', (slug, asset)).fetchone():
        return False
    balance = 300 + c.execute('SELECT COALESCE(SUM(pnl),0) FROM paper_filtered_forward WHERE asset=?', (asset,)).fetchone()[0]
    stake = balance * .01
    if stake < .5:
        return False
    sim = simulate_buy(asks, stake, cfg['fee_pct'], cfg['slippage'], cfg.get('fee_schedule'), band=(cfg['min_price'],cfg['max_price']))
    if not sim or sim['entry'] > cfg['max_price'] or decision.p - sim['break_even'] < decision.need:
        return False
    return c.execute('INSERT OR IGNORE INTO paper_filtered_forward VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)',
        (slug,asset,now,end,side,stake,sim['shares'],sim['fee'],sim['entry'],decision.p,decision.p-sim['break_even'])).rowcount == 1


def settle(c, slug, winner, known):
    if winner.lower() not in ('up','down'):
        return
    c.execute('UPDATE paper_filtered_forward SET pnl=(CASE WHEN lower(side)=lower(?) THEN shares ELSE 0 END)-stake, winner=?, closed_ts=? WHERE slug=? AND pnl IS NULL AND end_ts<=?',
              (winner,winner,known,slug,known))


def report(path, now):
    lines=['Сравнение сигналов: С ФИЛЬТРАМИ · отдельный forward PAPER, 1%','BTC и ETH: отдельные $300, до 10.01 12:00 UTC+5; одна позиция на актив, без финансовой паузы.', 'Ровно подтверждённый сигнал исходного расчёта $10; новая симуляция по тому же стакану и комиссии. История не переносится.']
    with closing(sqlite3.connect(f'file:{path}?mode=ro', uri=True)) as c:
        c.row_factory=sqlite3.Row
        day=(int(now)+18000)//86400*86400-18000
        for title, lo, hi in [('Вчера',day-86400,day),('Сегодня',day,int(now)+1)]:
            cmp=c.execute('SELECT * FROM paper_comparison WHERE end_ts>=? AND end_ts<? ORDER BY end_ts,slug',(lo,hi)).fetchall()
            lines.extend([title+' (оригинальный диагностический журнал, не портфель):', comparison_report(cmp)])
        if not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_filtered_forward'").fetchone():
            return '\n'.join(lines+['Журнал ещё не установлен.'])
        for asset in ('BTC','ETH'):
            rows=c.execute('SELECT * FROM paper_filtered_forward WHERE asset=? AND opened_ts<=? ORDER BY closed_ts,slug',(asset, now)).fetchall()
            closed=[r for r in rows if r['pnl'] is not None and r['closed_ts']<=now]
            total=peak=dd=0.
            for r in closed:
                total += r['pnl']; peak=max(peak,total); dd=max(dd,peak-total)
            invested=sum(r['stake'] for r in closed)
            best=max([0.]+[r['pnl'] for r in closed])
            roi=f'{total/invested:+.2%}' if invested else 'не измерен'
            lines.append(f'{asset}: {sum(r["pnl"]>0 for r in closed)}/{len(closed)} побед · P/L ${total:+.2f} · ROI {roi} · без лучшей ${total-best:+.2f} · просадка ${dd:.2f} · открыто {len(rows)-len(closed)}')
    return '\n'.join(lines+['Никаких реальных ордеров.'])
