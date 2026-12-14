"""Read-only upper bound on executable-size 15m PAPER opportunities."""
from collections import Counter, defaultdict
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
import time

from . import pair15
from .execution import PAPER_BAND, fee_per_share, simulate_buy
from .research15 import ASSETS, WINDOW, pair_ready

STAKE, SLIPPAGE = 9., .02
DAY = 86400
BANDS = ((5, 6), (7, 9), (10, 12))
REASONS = {
    "below": "ниже 20¢", "above": "выше 70¢ с расходами",
    "depth": "мало глубины", "spread": "спред или нет bid",
    "moved": "подорожание >2¢", "pair": "нет свежей пары или комиссии",
}


def quote(frame, side, fees):
    book = frame["books"][side]
    asks, bids = book["asks"], book.get("bids")
    if not bids or not 0 <= min(asks)[0] - max(bids)[0] <= .030000000001:
        return None, "spread"
    fill = simulate_buy(asks, STAKE, 0, SLIPPAGE, fees, band=PAPER_BAND)
    if fill:
        return fill["break_even"], None
    remaining = STAKE
    for ask, qty in sorted(asks):
        price = ask + SLIPPAGE
        if not (0 < qty < math.inf and 0 < price < 1):
            continue
        if ask < PAPER_BAND[0] - 1e-12:
            return None, "below"
        cost = price + fee_per_share(price, fees)
        if cost > PAPER_BAND[1] + 1e-12:
            return None, "above"
        remaining -= cost*qty
        if remaining <= 1e-9:
            break
    return None, "depth"


def scan(path, now):
    # The last 96 fully elapsed 15m windows per asset, including missing snapshots.
    end = int(now)//WINDOW*WINDOW
    observed, viable, skipped = defaultdict(set), defaultdict(set), Counter()
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1.5)) as db:
        rows = db.execute("""SELECT asset,start,payload FROM snapshots
                             WHERE start>=? AND start<? ORDER BY asset,start,minute""",
                          (end-DAY,end))
        for asset,start,raw in rows:
            if asset not in ASSETS:
                continue
            try:
                payload = json.loads(raw)
                first, after = payload["first"], payload["after"]
                minute = (first["received_ms"]//1000-start)//60
                if not 5 <= minute <= 12:
                    continue
                key = (asset, start)
                observed[minute].add(key)
                fees = pair15.schedule(payload["fee"])
                if (not pair_ready(first, after, fees)
                        or after["received_ms"] > (start+780)*1000):
                    skipped[minute,"pair"] += 1
                    continue
                for side in pair15.SIDES:
                    q1, why = quote(first, side, fees)
                    if why is None:
                        q2, why = quote(after, side, fees)
                        if why is None and q2 > q1+.02+1e-12:
                            why = "moved"
                    if why:
                        skipped[minute,why] += 1
                    else:
                        viable[minute].add(key)
            except (TypeError, ValueError, KeyError, AttributeError, IndexError, OverflowError):
                continue
    return observed, viable, skipped


def report(path, now=None):
    try:
        observed, viable, skipped = scan(path, time.time() if now is None else now)
    except sqlite3.Error:
        return "Журнал 15m недоступен. Настройки не изменены."
    lines = ["BTC + ETH 15m · мощность входов PAPER · полные 96 окон на актив",
             "$9, 20–70¢ (комиссия и +2¢ включены в верхний предел), повторный стакан через 5–12 с.",
             "Рынки с подходящим стаканом / рынки с замером:"]
    for lo,hi in BANDS:
        minutes = range(lo,hi+1)
        sets = [set().union(*(pool[m] for m in minutes)) for pool in (viable,observed)]
        reasons = [f"{label}: {count}" for key,label in REASONS.items()
                   if (count := sum(skipped[m,key] for m in minutes))]
        a,b = sets
        lines.append(f"{lo}–{hi} мин: BTC {sum(k[0]=='BTC' for k in a)}/{sum(k[0]=='BTC' for k in b)}, "
                     f"ETH {sum(k[0]=='ETH' for k in a)}/{sum(k[0]=='ETH' for k in b)}.")
        if reasons:
            lines.append("  Отказы по замерам/сторонам: " + "; ".join(reasons) + ".")
    early = set().union(*(viable[m] for m in range(5,7)))
    current = set().union(*(viable[m] for m in range(7,13)))
    lines.extend([f"Текущие минуты 7–12: {len(current)} рынков. Дополнительно на 5–6-й: {len(early-current)}.",
                  "Это потолок по стаканам, не сделки: без направления сигнала, свежести TWAP, баланса и прибыли."])
    return "\n".join(lines)
