"""Observational 5m experiment. No account or order access."""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import groupby
import json
from .report_decode import decode as decode_snapshot
import math
from pathlib import Path
import sqlite3

from .execution import PAPER_BAND, fee_per_share, in_band

RULES = ("Фаворит", "Импульс", "Разворот", "По режиму")
STATES = ("calm", "normal", "high")
SIDES = ("up", "down")
SIZE = 9
LOCAL = timezone(timedelta(hours=5))
FORWARD_START = int(datetime(2026, 12, 17, tzinfo=LOCAL).timestamp())
FORWARD_RULE = {"BTC": RULES[2], "ETH": RULES[0]}


def signal(bars, start):
    """Use only the first completed minute and 59 consecutive pre-window closes."""
    try:
        if len(bars) < 61 or bars[-1]["t"] != start + 60:
            return None
        rows = bars[-61:-1]
        if any(row["t"] != start + (i-59)*60 for i, row in enumerate(rows)):
            return None
        opening, close = rows[-1]["o"], rows[-1]["c"]
        prior = [row["c"] for row in rows[:-1]]
        if not all(0 < p < math.inf for p in [*prior, opening, close]):
            return None
        sq = [(math.log(b)-math.log(a))**2 for a, b in zip(prior, prior[1:])]
        if not sum(sq):
            return None
        ratio = math.sqrt((sum(sq[-15:])/15)/(sum(sq)/len(sq)))
        state = "high" if ratio >= 1.2 else "calm" if ratio <= .8 else "normal"
        side = "up" if close > opening else "down" if close < opening else None
        return [state, side]
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def select(times):
    first = next((t for t in times if 75000 <= t < 80000), None)
    if first is not None:
        second = next((t for t in times if 5000 <= t-first <= 12000), None)
        if second is not None:
            return first, second


def entries(feature, first, second, fee, *, slippage=.02, max_ask_growth=.02):
    """Each frame is (up ask, up size, down ask, down size). No outcome input."""
    state, move = feature
    if state not in STATES or move not in (*SIDES, None) or not fee:
        return {}
    rate, exponent = fee
    if not (0 <= rate <= 1 and 0 < exponent < math.inf):
        return {}
    for up, _, down, _ in (first, second):
        if not (0 < up < 1 and 0 < down < 1 and 1-1e-9 <= up+down <= 1.03+1e-9):
            return {}
    fav = "up" if first[0] > first[2] else "down" if first[2] > first[0] else None
    reverse = ("down" if move == "up" else "up") if move else None
    adaptive = move if state == "high" else reverse if state == "calm" else None
    result = {}
    for name, side in zip(RULES, (fav, move, reverse, adaptive)):
        if side is None:
            continue
        i = 0 if side == "up" else 2
        if second[i] > first[i] + max_ask_growth + 1e-9:
            continue
        for frame in (first, second):
            ask, size = frame[i:i+2]
            price = ask + slippage
            cost = price + fee_per_share(price, fee)
            if not (SIZE <= size < math.inf and in_band(ask, cost, PAPER_BAND)):
                break
        else:
            result[name] = (side, cost)
    return result


@dataclass
class Score:
    n: int = 0
    wins: int = 0
    spent: float = 0.0
    pending: int = 0
    best: float | None = None

    def add(self, trade, winner):
        if winner not in SIDES:
            self.pending += 1
            return
        side, cost = trade
        self.n += 1
        self.wins += int(side == winner)
        self.spent += SIZE * cost
        pnl = SIZE * (int(side == winner) - cost)
        self.best = pnl if self.best is None else max(self.best, pnl)

    def line(self):
        wait = f" · ждут {self.pending}" if self.pending else ""
        if self.n == 0:
            return "нет расчётов" + wait
        net = SIZE*self.wins-self.spent
        return f"{self.wins}/{self.n} · ${net:+.2f} · ROI {net/self.spent:+.2%}" + wait


def _frame(payload, stamp, earliest=0):
    try:
        seen = payload["book_seen_ms"]
        if not all(isinstance(seen[s],(int,float)) and math.isfinite(seen[s])
                   and earliest <= seen[s] <= stamp and stamp-seen[s] <= 2000 for s in SIDES):
            return None
        return [*payload["up_asks"][0], *payload["down_asks"][0]]
    except (TypeError,KeyError,IndexError,ValueError):
        return None


def _windows(db, now, *, since=None, until=None, include_known=False):
    # Release the read lock between chunks, even with a long observation history.
    low_bound = now-14*86400 if since is None else since
    high_bound = now+301 if until is None else until
    for low in range(low_bound, high_bound, 3600):
        rows = db.execute("""
            SELECT l.slug,l.asset,l.end_ts,l.observed_ms,l.snapshot,o.winner,o.known_ts
            FROM market_log l LEFT JOIN market_log_outcomes o
              ON l.slug=o.slug AND l.end_ts=o.end_ts
            WHERE l.end_ts>=? AND l.end_ts<? AND l.bucket BETWEEN 14 AND 18
              AND l.asset IN ('BTC','ETH') AND l.observed_ms<=?
            ORDER BY l.end_ts,l.slug,l.observed_ms""", (low, min(low+3600, high_bound), now*1000)).fetchall()
        for slug, group in groupby(rows, key=lambda row: row[0]):
            samples = {}
            for _, asset, end, stamp, payload, winner, known in group:
                samples.setdefault(stamp-(end-300)*1000, payload)
            if slug == f"{asset.lower()}-updown-5m-{end-300}":
                outcome = winner.lower() if winner and known and end <= known <= now else None
                row = (asset, (end-300)*1000, samples, outcome)
                yield (*row, known if outcome else None) if include_known else row


def _forward_lines(now, daily):
    lines = ["", "Новые окна с 17.12 00:00 UTC+5 · BTC разворот, ETH фаворит",
             "Правила заморожены. Даты и закрытые исполнения отдельно от истории."]
    if now < FORWARD_START:
        return lines + ["Отсечка ещё не наступила."]
    if not daily:
        return lines + ["Нет пригодных новых окон."]
    for day, by_asset in sorted(daily.items())[-3:]:
        booked = sum(score.n for score, _ in by_asset.values())
        observed = " / ".join(
            f"{asset} {by_asset[asset][1]}/288" if asset in by_asset else f"{asset} 0/288"
            for asset in FORWARD_RULE)
        start = int(datetime.fromisoformat(day).replace(tzinfo=LOCAL).timestamp())
        suffix = " (сутки ещё идут)" if now < start+86400 else ""
        lines.append(f"{day}{suffix} · {booked}/30 закрыто · проверено {observed}")
        for asset, (score, _) in sorted(by_asset.items()):
            net = SIZE*score.wins-score.spent
            trimmed = f" · без лучшей ${net-score.best:+.2f}" if score.n > 1 else ""
            lines.append(f"  {asset}: {score.line()}{trimmed}")
    lines.append("Сумма по активам без общего лимита позиций, не портфель.")
    return lines


def report(path, now):
    now = int(now)
    counts, scores, daily = Counter(), defaultdict(Score), {}
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True)) as db:
        for asset, start, samples, winner in _windows(db, now):
            pair = select(sorted(samples))
            if not pair:
                counts["gap"] += 1
                continue
            t, u = pair
            try:
                first, second = decode_snapshot(samples[t]), decode_snapshot(samples[u])
                feature = first.get("vol5")
                if not feature:
                    counts["missing"] += 1
                    continue
                a = _frame(first, start+t)
                b = _frame(second, start+u, start+t+5000)
                if not a or not b or not first.get("fee_schedule") or first["fee_schedule"] != second["fee_schedule"]:
                    counts["bad"] += 1
                    continue
                trades = entries(feature, a, b, first["fee_schedule"])
                if feature[0] == "normal":
                    stressed = entries(feature, a, b, first["fee_schedule"], slippage=.03)
                    if RULES[1] in stressed:
                        scores[asset, "stress"].add(stressed[RULES[1]], winner)
            except (TypeError, ValueError, IndexError, KeyError, OverflowError, AttributeError):
                counts["bad"] += 1
                continue
            counts["checked"] += 1
            if start >= FORWARD_START*1000:
                day = datetime.fromtimestamp(start/1000, LOCAL).date().isoformat()
                by_asset = daily.setdefault(day, {})
                score, checked = by_asset.get(asset, (Score(), 0))
                by_asset[asset] = (score, checked+1)
                candidate = trades.get(FORWARD_RULE[asset])
                if candidate is not None:
                    score.add(candidate, winner)
            if not trades:
                counts["pass"] += 1
            for name, trade in trades.items():
                scores[asset, name].add(trade, winner)
                if name == RULES[1]:
                    scores[asset, feature[0]].add(trade, winner)
    lines = ["5m · BTC и ETH · наблюдение за 14 дней", "TWAP 60с · 9 контрактов · задержка ≥5с · +2¢ и комиссия",
             f"Проверено {counts['checked']} · без входов {counts['pass']}",
             f"Нет пары снимков {counts['gap']} · нет сигнала или старый формат {counts['missing']}",
             f"Стакан, комиссия или формат не прошли проверку {counts['bad']}"]
    for asset in ("BTC", "ETH"):
        lines.append(f"\n{asset} · победы/входы · итог · ROI")
        lines.extend(f"{name} · {scores[asset, name].line()}" for name in RULES)
        lines.append("Импульс по волатильности")
        for state, label in zip(STATES, ("Низкая", "Обычная", "Высокая")):
            lines.append(f"{label} · {scores[asset, state].line()}")
        lines.append(f"Обычная с +3¢ вместо +2¢ · {scores[asset, 'stress'].line()}")
    lines.append("\nВарианты пересекаются. Баланс не меняется.")
    return "\n".join(lines + _forward_lines(now, daily))
