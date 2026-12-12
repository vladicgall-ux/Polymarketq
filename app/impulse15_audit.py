"""Read-only attribution of missed ETH windows for the first 24h impulse cohort."""
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from . import impulse15 as i


def report(path, now=None):
    title = "ETH 15m · почему нет входов · PAPER"
    end = i.CUT+i.DAY
    # Match the information available at the first daily report, not backfilled outcomes.
    reviewed_at = end+42*60+1
    now = reviewed_at if now is None else min(now,reviewed_at)
    if now < end:
        return title+"\nПервые 24 часа ещё не завершились."
    gaps = Counter()
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=2)) as db:
            db.execute("BEGIN")
            markets = {start:(winner,known) for start,winner,known in db.execute(
                "SELECT start,winner,known_ts FROM markets WHERE asset='ETH' AND start>=? AND start<?",
                (i.CUT,end))}
            snapshots = {}
            for start,raw in db.execute("""SELECT start,payload FROM snapshots
                WHERE asset='ETH' AND start>=? AND start<?
                  AND received_ms >= (start+420)*1000 AND received_ms < (start+660)*1000
                ORDER BY start,received_ms,minute""",(i.CUT,end)):
                snapshots.setdefault(start,[]).append(raw)
            for start in range(i.CUT,end,i.WINDOW):
                if start not in markets:
                    gaps["нет рынка в журнале"] += 1
                    continue
                winner,known = markets[start]
                if winner not in ("up","down") or known is None or not start+i.WINDOW <= known <= now:
                    gaps["официальный исход не был записан к проверке"] += 1
                    continue
                try:
                    row, reason = i.inspect_sample(start,(json.loads(raw) for raw in snapshots.get(start,())))
                except (TypeError, ValueError, KeyError, OverflowError, AttributeError, IndexError):
                    gaps["некорректная запись снимка"] += 1
                    continue
                if reason:
                    gaps[reason] += 1
        rows = [r for r in i.read(path,now,asset="ETH") if r[1]<end]
    except sqlite3.Error:
        return title+"\nЖурнал пока недоступен."
    reasons = Counter()
    model = i.evaluate(rows,diagnostics=reasons)["forward"]["ETH"][-1]
    expected = i.DAY//i.WINDOW
    eligible = sum(r[1]>=i.CUT for r in rows)
    evaluated = len(model["scores"])
    coverage_ok = sum(gaps.values())+eligible == expected
    lines = [title, f"Окна с {datetime.fromtimestamp(i.CUT,i.LOCAL):%d.%m %H:%M} "
             f"до {datetime.fromtimestamp(end,i.LOCAL):%d.%m %H:%M} UTC+5.",
             f"По расписанию: {expected}; в журнале: {len(markets)}; пригодно: {eligible}; "
             f"проверено: {evaluated}; не хватило обучения: {eligible-evaluated}.",
             "На каждое окно показана первая причина пропуска."]
    if not coverage_ok:
        lines.append("Срезы журнала не совпали; повторите отчёт.")
    lines.append("До прогноза: "+("; ".join(f"{k}: {v}" for k,v in gaps.most_common()) or "пропусков нет")+".")
    lines.append(f"По условиям входа: {model['signals']} сигналов, {len(model['fills'])} исполнений.")
    if reasons:
        lines.append("; ".join(f"{k}: {v}" for k,v in reasons.most_common())+".")
    lines.append("Расчёт по сохранённому журналу, не сделки. Счета и пауза не меняются.")
    return "\n".join(lines)
