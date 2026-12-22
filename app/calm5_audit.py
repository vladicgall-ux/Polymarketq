"""Read-only BTC 5m /calm5 comparison at a fixed stake. Run from repo root."""
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from . import calm5, reverse5_sessions as sessions, vol5
from .execution import fee_per_share


def audit(rows, now):
    by_start = {row[1]: row for row in rows}
    states = []
    for calm_only in (False, True):
        events, _, _, _, _ = sessions.replay(
            rows, now, dynamic=False, protected=True, start_at=calm5.START,
            end_at=calm5.END, calm_only=calm_only)
        states.append(({e.start: e for e in events if e.kind == "open"},
                       {e.start: e for e in events if e.kind == "close"}))
    result = []
    (co, cc), (fo, fc) = states
    for start in sorted(co.keys() | fo.keys()):
        market = by_start[start]
        samples = market[2]
        t, u = vol5.select(sorted(samples))
        a, b = json.loads(samples[t]), json.loads(samples[u])
        for branch, opened, closed in (("control", co, cc), ("calm", fo, fc)):
            if start not in opened:
                continue
            e, z = opened[start], closed.get(start)
            ask = e.side + "_asks"
            before, after = a[ask][0][0], b[ask][0][0]
            fee = fee_per_share(after + .02, b["fee_schedule"])
            if abs(after + .02 + fee - e.cost) > 1e-8:
                raise ValueError(f"Execution price mismatch at {start}")
            result.append(dict(window=datetime.fromtimestamp(start/1000, vol5.LOCAL).isoformat(),
                               branch=branch, group="both" if start in co and start in fo else branch+"_only",
                               side=e.side, delay_ms=u-t, ask_first=before, ask_second=after,
                               quote_change=after-before, simulated_slippage=.02,
                               fee_per_contract=fee, all_in=e.cost, stake=e.stake,
                               pnl=z.pnl if z else None))
    groups = {}
    for key in ("both", "control_only", "calm_only"):
        for branch in ("control", "calm"):
            group = [r for r in result if r["branch"] == branch and r["group"] == key]
            if group:
                closed = [r for r in group if r["pnl"] is not None]
                groups[f"{key}:{branch}"] = dict(entered=len(group), closed=len(closed),
                                                 net=sum(r["pnl"] for r in closed))
    return dict(sample_windows=len(rows), groups=groups, trades=result)


def journal(path, now):
    if not calm5.START <= now < calm5.START + 13*86400:
        raise ValueError("Audit cutoff is outside supported journal period.")
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        rows = [r for r in vol5._windows(db, now, since=calm5.START+300,
                                         until=min(calm5.END+300, now+301),
                                         include_known=True) if r[0] == "BTC"]
    return audit(rows, now)



def report(path, now):
    lines = ["BTC 5m · сверка /calm5 · PAPER",
             "21.12 14:00 – 22.12 14:00 Челябинск · фиксированные $9 · одна позиция.",
             "Те же правила и окна; отдельный пересчёт, не тот же портфель, что со ставкой 3%."]
    if now < calm5.START:
        return "\n".join(lines + ["Проверочные окна ещё не начались."])
    if now >= calm5.START + 13*86400:
        return "\n".join(lines + ["Журнал мог быть очищен; сверка недоступна."])
    data = journal(path, now)
    lines.append(f"Окон в журнале: {data['sample_windows']}.")
    pnl = {}
    open_count = {}
    for branch in ("control", "calm"):
        fills = [t for t in data["trades"] if t["branch"] == branch]
        pnl[branch] = sum(t["pnl"] for t in fills if t["pnl"] is not None)
        open_count[branch] = sum(t["pnl"] is None for t in fills)
    for key, branch, title in (("both", "control", "Общие сделки · контроль"),
                               ("both", "calm", "Общие сделки · с фильтром"),
                               ("control_only", "control", "Только контроль"),
                               ("calm_only", "calm", "Только с фильтром")):
        fills = [t for t in data["trades"] if t["group"] == key and t["branch"] == branch]
        done = [t for t in fills if t["pnl"] is not None]
        lines.append(f"{title}: закрыто {len(done)}, открыто {len(fills)-len(done)}"
                     f" · P/L ${sum(t['pnl'] for t in done):+.2f}.")
        if fills:
            def cents(field):
                return 100 * sum(t[field] for t in fills) / len(fills)
            lines.append(f"  Среднее на контракт: ask {cents('ask_first'):.2f}¢ → {cents('ask_second'):.2f}¢"
                         f" ({cents('quote_change'):+.2f}¢); комиссия {cents('fee_per_contract'):.2f}¢,"
                         f" запас +2¢, итого {cents('all_in'):.2f}¢.")
    lines.append(f"Разница закрытого P/L (с фильтром минус контроль): ${pnl['calm']-pnl['control']:+.2f}.")
    if any(open_count.values()):
        lines.append("Открытые позиции в P/L не входят.")
    lines.append("Разница включает занятость позиции. Только чтение журнала; счета и настройки не меняются.")
    return "\n".join(lines)
