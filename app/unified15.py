"""Read-only forward evaluation, one fixed decision per 15m market."""
from bisect import bisect_right, insort
from itertools import groupby
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
import time
from datetime import datetime, timezone, timedelta

from . import oracle_learning as lr, pair15, paper_signal
from .research15 import ASSETS, WINDOW, LAG_MS, pair_ready
from .execution import PAPER_BAND, fee_per_share, in_band

STAKE = 9.
EDGE = .02
SLIPPAGE = .02
EPS = 1e-12


def sample(start, payloads):
    spots = []
    for payload in payloads:
        frame = payload["first"]
        elapsed = frame["received_ms"]/1000-start
        ref = frame.get("reference_spot")
        if ref and 0 <= frame["received_ms"]/1000-ref["ts"] <= 2 and ref["price"] > 0:
            spots.append((elapsed, math.log(ref["price"])))
        if not 300 <= elapsed < 360:
            continue
        if len(spots) < 4 or spots[0][0] > 75 or spots[-1][0] != elapsed:
            return None
        fee = pair15.schedule(payload.get("fee"))
        if fee is None or not pair15.fresh(frame, start):
            return None
        up, down = (min(frame["books"][s]["asks"])[0] for s in pair15.SIDES)
        market = up/(up+down)
        increments = [b[1]-a[1] for a,b in zip(spots, spots[1:])]
        vol = math.sqrt(sum(r*r for r in increments)/len(increments))
        z = (spots[-1][1]-spots[0][1])/max(1e-5, vol*math.sqrt((WINDOW-elapsed)/60))
        return frame["received_ms"], market, (1., lr.clip(z, 3.), lr.clip(lr.market_logit(market), 3.)), payload
    return None


def shares(frame, side, fee, stake=STAKE, *, band=None):
    cash, qty = stake, 0.
    for p, depth in sorted(frame["books"][side]["asks"]):
        price = p+SLIPPAGE
        if not 0 < price < 1 or not math.isfinite(depth) or depth <= 0:
            continue
        cost = price+fee_per_share(price, fee)
        if band and not in_band(p, cost, band):
            return None
        n = min(depth, cash/cost)
        qty += n
        cash -= n*cost
        if cash < 1e-8:
            return qty
    return None


def book_sample(start, payloads):
    """ETH wallet only. Keep the matched Binance research cohort unchanged."""
    for payload in payloads:
        frame = payload["first"]
        stamp = frame["received_ms"]
        if not (start+300)*1000 <= stamp < (start+360)*1000:
            continue
        if pair15.schedule(payload.get("fee")) is None or not pair15.fresh(frame, start):
            return None
        asks = [next(pair15.ladder(frame, s, (0., 1.)), None) for s in pair15.SIDES]
        if not all(asks):
            return None
        up, down = (level[0] for level in asks)
        market = up/(up+down)
        return stamp, market, (1., lr.clip(lr.market_logit(market), 3.)), payload
    return None


def decide(start, payload, prob, stake=STAKE, *, band=None):
    """Choose one side using only data available at the signal."""
    fee = pair15.schedule(payload.get("fee"))
    first = payload.get("first")
    if fee is None:
        return None, "нет комиссии"
    if not 0 <= prob <= 1 or not math.isfinite(stake) or stake <= 0:
        return None, "некорректный прогноз или ставка"
    if not pair15.fresh(first, start):
        return None, "нет свежей пары стаканов"
    choices = []
    thin = False
    for side, p in (("up", prob), ("down", 1-prob)):
        q = shares(first, side, fee, stake, band=band)
        if q is None:
            thin = True
        elif p-stake/q >= EDGE-EPS:
            choices.append((p-stake/q, side, p))
    if not choices:
        if band and thin:
            return None, "нет преимущества или глубины в пределах 20–70¢"
        return None, "не хватило глубины, нет доступного преимущества" if thin else "нет преимущества"
    _, side, p = max(choices)
    return (side, p), "сигнал"


def confirm(start, payload, choice, stake, ready_ms, *, band=None):
    fee = pair15.schedule(payload.get("fee"))
    first, after = payload["first"], payload.get("after")
    if not pair_ready(first, after, fee) or not pair15.fresh(after, start):
        return None, "нет свежих стаканов через 5–12 с"
    if (ready_ms < first["received_ms"] or
            any(after["books"][s]["stamp_ms"] < ready_ms + LAG_MS for s in pair15.SIDES)):
        return None, "не выдержана задержка после прогноза"
    side, p = choice
    q = shares(after, side, fee, stake, band=band)
    if not q:
        return None, "нет глубины после задержки в пределах 20–70¢" if band else "нет глубины после задержки"
    if p-stake/q < EDGE-EPS:
        return None, "преимущество исчезло после задержки"
    return (side, q), "открыто"


def entry(start, payload, prob, stake=STAKE):
    choice, _ = decide(start, payload, prob, stake)
    if not choice:
        return False, None
    fill, _ = confirm(start, payload, choice, stake, payload["first"]["received_ms"])
    return True, fill


def execution(start, payload, prob, winner):
    signal, fill = entry(start,payload,prob)
    if fill is None:
        return signal,None
    side,q = fill
    return signal,(q if side == winner else 0.)-STAKE


VARIANTS = ("Стакан", "Обученный стакан", "Стакан + Binance")


def training_sets(samples):
    """One pass over decision times. Late outcomes enter only when observable."""
    history = []
    for _, group in groupby(sorted(samples, key=lambda row: row[0]), key=lambda row: row[0]):
        additions = []
        for row in group:
            start, known, winner, stamp, market, features, _ = row
            stop = bisect_right(history, (stamp, math.inf))
            train = [item[2] for item in history[max(0, stop-lr.TRAIN_LIMIT):stop]]
            yield row, train
            additions.append(((known+1)*1000, start, (lr.market_logit(market), features, winner=="up")))
        for item in additions:
            insort(history, item, key=lambda v: v[:2])


def execution_data(payload):
    """Drop bid ladders, probes and other fields unused by the long-only replay."""
    data = {"fee": payload.get("fee")}
    for key in ("first", "after"):
        frame = payload.get(key)
        if frame:
            data[key] = {"received_ms": frame["received_ms"], "books": {
                side: {"stamp_ms": book.get("stamp_ms"), "asks": book.get("asks")}
                for side, book in frame["books"].items()}}
    return data


def decisions(db, now, asset):
    rows = db.execute("""SELECT m.start,m.known_ts,m.winner,s.payload
        FROM markets m JOIN snapshots s USING(asset,start)
        WHERE m.asset=? AND m.winner IN ('up','down') AND m.known_ts<=?
        AND m.known_ts>=m.start+900 AND s.received_ms<(m.start+360)*1000
        ORDER BY m.start,s.received_ms,s.minute""", (asset, now))
    for key, group in groupby(rows, key=lambda row: row[:3]):
        found = sample(key[0], (json.loads(r[3]) for r in group))
        if found:
            yield (*key, *found[:-1], execution_data(found[-1]))


def evaluate(samples):
    results = [{"pairs": [], "fills": [], "signals": 0} for _ in VARIANTS]
    for (start, known, winner, stamp, market, x, payload), train in training_sets(samples):
        weights = lr.fit(train)
        if weights is None:
            continue
        control = lr.fit([(off,(v[0],v[2]),y) for off,v,y in train])
        if control is None:
            continue
        offset = lr.market_logit(market)
        predictions = (market, lr.predict(offset,(x[0],x[2]),control),
                       lr.predict(offset,x,weights))
        for p,result in zip(predictions,results):
            result["pairs"].append((stamp//3600000,p,market,winner=="up"))
            signal,pnl = execution(start,payload,p,winner)
            result["signals"] += signal
            if pnl is not None:
                result["fills"].append((stamp,pnl))
    return results


def metrics(fills):
    pnl = [p for _,p in sorted(fills)]
    if not pnl:
        return "0 входов"
    balance = peak = drawdown = 0.
    for p in pnl:
        balance += p
        peak = max(peak,balance)
        drawdown = max(drawdown,peak-balance)
    return (f"{len(pnl)} входов, {sum(p>0 for p in pnl)} побед; P/L ${balance:+.2f}; "
            f"ROI {balance/(STAKE*len(pnl)):+.1%}; просадка ${drawdown:.2f}; "
            f"без лучшей ${balance-max(pnl):+.2f}.")


def day(stamp):
    return datetime.fromtimestamp(stamp/1000,timezone(timedelta(hours=5))).strftime("%d.%m")




def report(path, now=None):
    now = time.time() if now is None else now
    data = {}
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
            db.execute("BEGIN")
            for asset in ASSETS:
                data[asset] = list(decisions(db, now, asset))
    except sqlite3.OperationalError:
        return "15m PAPER: журнал пока недоступен."
    lines = ["BTC + ETH · единая модель 15m · PAPER",
             "Стакан + движение Binance относительно первой минуты, масштабированное волатильностью и оставшимся временем. Binance не источник исхода.",
             "Один прогноз на 5-й минуте каждого рынка, обучение только на ранее известных исходах. $9, комиссия, 5–12 с, +2¢, преимущество ≥2 п.п. до и после задержки."]
    combined = [[] for _ in VARIANTS]
    for asset in ASSETS:
        variants = evaluate(data[asset])
        n = len(variants[0]["pairs"])
        lines.append(f"{asset}: пригодно {len(data[asset])}; общих проверочных рынков {n}.")
        if not n:
            lines.append(f"Нужно {lr.MIN_TRAIN} ранее известных пригодных исходов.")
            continue
        for i,(name,r) in enumerate(zip(VARIANTS,variants)):
            combined[i].extend(r["fills"])
            model,_ = paper_signal.scores(r["pairs"])
            lines.append(f"{name}: Brier {model:.4f}; {len(r['fills'])}/{r['signals']} исполнений; {metrics(r['fills'])}")
        pairs = [(h,p,c,y) for (h,p,_,y),(_,c,_,_) in zip(variants[2]["pairs"],variants[1]["pairs"])]
        bounds = paper_signal.interval(pairs)
        delta = sum((p-y)**2-(c-y)**2 for _,p,c,y in pairs)/n
        lines.append(f"Вклад Binance в Brier: {delta:+.4f} (меньше лучше). " +
                     (f"95% ДИ по часам [{bounds[0]:+.4f}; {bounds[1]:+.4f}]." if bounds else "Мало окон/часов для 95% ДИ."))
    lines.append("Общий итог BTC + ETH:")
    for name,fills in zip(VARIANTS,combined):
        lines.append(f"{name}: {metrics(fills)}")
    days = sorted({day(t) for fills in combined for t,_ in fills})[-3:]
    for d in days:
        lines.append(f"{d} (UTC+5, только закрытые входы; сутки могут быть неполными):")
        for name,fills in zip(VARIANTS,combined):
            bucket = [(t,p) for t,p in fills if day(t)==d]
            lines.append(f"{name}: {len(bucket)} входов из цели 30; {metrics(bucket)}")
    lines.append("Сравнение на общих окнах и одинаковых расходах. Без подбора порогов по итогам проверки.")
    lines.append("Это исследование сигналов, не портфель. Groq не включён: прежний фильтр не улучшил результаты. Счета и пауза не меняются; доходность не подтверждена.")
    return "\n".join(lines)
