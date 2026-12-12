"""Read-only BTC/ETH 15m test of short momentum against a matched control."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from itertools import groupby
import json
import math
from pathlib import Path
import sqlite3
import time

from . import unified15 as u
from .lag15 import spot
from .research15 import ASSETS, WINDOW

CUT = int(datetime(2026, 12, 11, 14, 30, tzinfo=timezone.utc).timestamp())
DAY = 86400
LOCAL = timezone(timedelta(hours=5))
NAMES = ("Стакан", "Калибровка", "Калибровка + импульс")
ENDPOINT_NAMES = ("Стакан", "Калибровка", "Калибровка + две цены")
ENDPOINT_CUT = int(datetime(2026, 12, 12, 8, 15, tzinfo=timezone.utc).timestamp())


def sample(start, payloads, *, endpoints=False):
    """Use only the first stored frame from each prespecified minute."""
    return inspect_sample(start, payloads, endpoints=endpoints)[0]


def inspect_sample(start, payloads, *, endpoints=False):
    frames = {}
    for payload in payloads:
        frame = payload["first"]
        minute = (frame["received_ms"] - start*1000)//60_000
        if minute in (7, 8, 9, 10):
            frames.setdefault(minute, payload)
    minutes = (7,10) if endpoints else (7,8,9,10)
    if any(i not in frames for i in minutes):
        return None, "нет одного из снимков 7–10-й минут"
    def impulse_tick(frame):
        tick = spot(frame)
        reserve = frame.get("impulse_spot_backup")
        if tick is not None or not isinstance(reserve, dict) or reserve.get("transport") != "REST":
            return tick
        return spot({**frame, "reference_spot": reserve})

    recent = [impulse_tick(frames[i]["first"]) for i in minutes]
    if not all(recent):
        return None, "нет свежей цены Binance"
    if any(b[0] <= a[0] for a,b in zip(recent,recent[1:])):
        return None, "метки Binance не возрастают"
    payload = frames[10]
    first = payload["first"]
    if u.pair15.schedule(payload.get("fee")) is None:
        return None, "нет комиссии"
    if not u.pair15.fresh(first,start):
        return None, "нет свежей пары стаканов на 10-й минуте"
    up,down = (min(first["books"][s]["asks"])[0] for s in u.pair15.SIDES)
    if not all(math.isfinite(p) and 0<p<1 for p in (up,down)):
        return None, "некорректная цена стакана"
    market = up/(up+down)
    returns = [math.log(b[1])-math.log(a[1]) for a,b in zip(recent,recent[1:])]
    # Fixed scaling and shrinkage: no grid search on the historical report.
    if endpoints:
        elapsed = recent[-1][0] - recent[0][0]
        if not 135 <= elapsed <= 225:
            return None, "неподходящий интервал между ценами Binance"
        momentum = u.lr.clip(returns[0] * (180 / elapsed) / .001, 2.)
    else:
        momentum = u.lr.clip(sum(returns)/max(.00030, math.sqrt(sum(x*x for x in returns))), 2.)
    features = (1., u.lr.clip(u.lr.market_logit(market), 3.), momentum)
    return (first["received_ms"],market,features,payload), None


def evaluate(rows, cutoff=CUT, *, diagnostics=None):
    totals = {key: {asset: [dict(scores=[],signals=0,fills=[]) for _ in NAMES] for asset in ASSETS}
              for key in ("historical","forward")}
    for asset in ASSETS:
        same = [r for r in rows if r[0]==asset]
        for _,start,known,winner,stamp,market,x,payload in same:
            part = "forward" if start >= cutoff else "historical"
            if start < cutoff-2*DAY:
                continue
            earlier = sorted((r for r in same if r[1]<start and (r[2]+1)*1000<=stamp),
                             key=lambda r:(r[2],r[1]))[-u.lr.TRAIN_LIMIT:]
            data = [(u.lr.market_logit(r[5]),r[6],r[3]=="up") for r in earlier]
            w1 = u.lr.fit(data)
            if w1 is None:
                continue
            w0 = u.lr.fit([(offset,f[:2],y) for offset,f,y in data])
            offset = u.lr.market_logit(market)
            forecasts = (market,u.lr.predict(offset,x[:2],w0),u.lr.predict(offset,x,w1))
            for idx, (p,r) in enumerate(zip(forecasts,totals[part][asset])):
                r["scores"].append((stamp,p,winner=="up"))
                signal,pnl = u.execution(start,payload,p,winner)
                r["signals"] += signal
                if diagnostics is not None and part == "forward" and idx == 2:
                    if not signal:
                        diagnostics["нет входа по начальной цене, расходам или глубине"] += 1
                    elif pnl is not None:
                        diagnostics["исполнено"] += 1
                    elif (not u.pair_ready(payload["first"],payload.get("after"),u.pair15.schedule(payload["fee"]))
                          or not u.pair15.fresh(payload.get("after"),start)):
                        diagnostics["после сигнала нет свежих стаканов в срок"] += 1
                    else:
                        diagnostics["после задержки не хватило преимущества или глубины"] += 1
                if pnl is not None:
                    r["fills"].append((stamp,pnl))
    return totals


def read(path, now, *, cutoff=CUT, endpoints=False, asset=None):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    out = []
    with closing(sqlite3.connect(uri,uri=True,timeout=2)) as db:
        records = db.execute("""SELECT m.asset,m.start,m.known_ts,m.winner,s.payload
            FROM markets m JOIN snapshots s USING(asset,start)
            WHERE m.asset IN ('BTC','ETH') AND (? IS NULL OR m.asset=?) AND m.winner IN ('up','down')
              AND m.known_ts>=m.start+900 AND m.known_ts<=? AND m.start>=?
              AND s.received_ms >= (m.start+420)*1000 AND s.received_ms < (m.start+660)*1000
            ORDER BY m.start,m.asset,s.received_ms,s.minute""",(asset,asset,now,cutoff-7*DAY))
        for key, group in groupby(records,key=lambda r:r[:4]):
            try:
                row = sample(key[1],(json.loads(r[4]) for r in group), endpoints=endpoints)
            except (TypeError, ValueError, KeyError, OverflowError, AttributeError, IndexError):
                continue
            if row:
                out.append((*key,*row))
    return out


def report(path, now=None, *, endpoints=False):
    now = time.time() if now is None else now
    title = ("BTC + ETH 15m · две свежие цены Binance · PAPER" if endpoints
             else "BTC + ETH 15m · краткий импульс · PAPER")
    cutoff = ENDPOINT_CUT if endpoints else CUT
    names = ENDPOINT_NAMES if endpoints else NAMES
    try:
        rows = read(path, now, cutoff=cutoff, endpoints=endpoints)
    except sqlite3.Error:
        return title+"\nЖурнал пока недоступен."
    data = evaluate(rows, cutoff)
    feature_description = ("Прогноз на 10-й минуте: изменение цены Binance между 7-й и 10-й минутами. "
                           "Промежуточные снимки не требуются." if endpoints else
                           "Прогноз на 10-й минуте: движение Binance между 7-й и 10-й минутами, без условия пересечения порога.")
    lines = [title, feature_description,
             "Обучение только на уже известных исходах Polymarket, отдельно по активам.",
             "$9, комиссия, 5–12 с, +2¢, преимущество ≥2 п.п. до и после задержки."]
    for part in ("historical","forward"):
        group = data[part]
        lines.append("История: 48 ч до отсечки, ориентир." if part=="historical"
                     else f"Новые окна с {datetime.fromtimestamp(cutoff,LOCAL):%d.%m %H:%M} UTC+5.")
        for asset in ASSETS:
            variants = group[asset]
            n = len(variants[0]["scores"])
            ready = sum(r[0]==asset and (r[1]>=cutoff if part=="forward" else cutoff-2*DAY<=r[1]<cutoff) for r in rows)
            lines.append(f"{asset}: пригодно {ready}, проверено {n}.")
            if not n:
                continue
            for name,r in zip(names,variants):
                error = sum((p-win)**2 for _,p,win in r["scores"])/n
                lines.append(f"  {name}: Brier {error:.4f}; {len(r['fills'])}/{r['signals']} исполнений; {u.metrics(r['fills'])}")
    fresh = data["forward"]
    fills = sorted(fill for results in fresh.values() for fill in results[-1]["fills"])
    if fills:
        counts = Counter(u.day(stamp) for stamp,_ in fills)
        lines.append("Новые исполнения BTC + ETH: "+", ".join(f"{d}: {n}/30" for d,n in sorted(counts.items()))
                     + ". Дни могут быть неполными.")
    lines.append("Сравнение сигналов, не портфель. Счета, пауза и Lag15 не меняются.")
    return "\n".join(lines)
