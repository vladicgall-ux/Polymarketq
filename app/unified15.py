"""Read-only forward evaluation, one fixed decision per 15m market."""
from collections import defaultdict
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
import time

from . import oracle_learning as lr, pair15, paper_signal
from .research15 import ASSETS, WINDOW, pair_ready
from .execution import fee_per_share

STAKE = 9.
EDGE = .02
SLIPPAGE = .02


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


def shares(frame, side, fee):
    cash, qty = STAKE, 0.
    for p, depth in sorted(frame["books"][side]["asks"]):
        price = p+SLIPPAGE
        if not 0 < price < 1 or depth <= 0:
            continue
        cost = price+fee_per_share(price, fee)
        n = min(depth, cash/cost)
        qty += n
        cash -= n*cost
        if cash < 1e-8:
            return qty
    return None


def execution(start, payload, prob, winner):
    fee = pair15.schedule(payload["fee"])
    first, after = payload["first"], payload.get("after")
    choices = []
    for side, p in (("up",prob),("down",1-prob)):
        q = shares(first, side, fee)
        if q and p-STAKE/q >= EDGE:
            choices.append((p-STAKE/q, side, p))
    if not choices:
        return False, None
    _, side, p = max(choices)
    if not pair_ready(first, after, fee) or not pair15.fresh(after, start):
        return True, None
    q = shares(after, side, fee)
    if not q or p-STAKE/q < EDGE:
        return True, None
    return True, (q if side == winner else 0.)-STAKE


def evaluate(samples):
    result = {"pairs": [], "fills": [], "signals": 0}
    # Fit separately by asset; same fixed rule and cost assumptions.
    for start, known, winner, stamp, market, x, payload in samples:
        earlier = sorted((r for r in samples if r[0] < start and (r[1]+1)*1000 <= stamp),
                         key=lambda r:r[1])[-lr.TRAIN_LIMIT:]
        weights = lr.fit([(lr.market_logit(r[4]),r[5],r[2]=="up") for r in earlier])
        if weights is None:
            continue
        p = lr.predict(lr.market_logit(market), x, weights)
        result["pairs"].append((stamp//3600000,p,market,winner=="up"))
        signal, pnl = execution(start,payload,p,winner)
        result["signals"] += signal
        if pnl is not None:
            result["fills"].append((stamp,pnl))
    return result


def report(path, now=None):
    now = time.time() if now is None else now
    groups = defaultdict(list)
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
            for asset,start,known,winner,raw in db.execute(
                """SELECT m.asset,m.start,m.known_ts,m.winner,s.payload
                FROM markets m JOIN snapshots s USING(asset,start)
                WHERE m.winner IN ('up','down') AND m.known_ts<=? AND m.start+900<=?
                ORDER BY m.asset,m.start,s.received_ms""",(now,now)):
                if known >= start+WINDOW:
                    groups[asset,start,known,winner].append(json.loads(raw))
    except sqlite3.OperationalError:
        return "15m PAPER: журнал пока недоступен."
    data = defaultdict(list)
    for (asset,start,known,winner), payloads in groups.items():
        row = sample(start,payloads)
        if row:
            data[asset].append((start,known,winner,*row))
    lines = ["BTC + ETH · единая модель 15m · PAPER",
             "Стакан + движение Binance относительно первой минуты, масштабированное волатильностью и оставшимся временем. Binance не источник исхода.",
             "Один прогноз на 5-й минуте каждого рынка, обучение только на ранее известных исходах. $9, комиссия, 5–12 с, +2¢, преимущество ≥2 п.п. до и после задержки."]
    all_fills = []
    for asset in ASSETS:
        r = evaluate(sorted(data[asset]))
        fills = r["fills"]
        all_fills.extend(fills)
        lines.append(f"{asset}: пригодно {len(data[asset])}; проверено {len(r['pairs'])}; входов {len(fills)}/{r['signals']}.")
        if r["pairs"]:
            model, baseline = paper_signal.scores(r["pairs"])
            lines.append(f"Brier модель {model:.4f}, стакан {baseline:.4f}.")
        else:
            lines.append(f"Нужно {lr.MIN_TRAIN} ранее известных пригодных исходов.")
    pnl = [p for _,p in sorted(all_fills)]
    if pnl:
        lines.append(f"Общий итог: {len(pnl)} входов, {sum(p>0 for p in pnl)} побед; P/L ${sum(pnl):+.2f}; ROI {sum(pnl)/(STAKE*len(pnl)):+.1%}; без лучшей ${sum(pnl)-max(pnl):+.2f}.")
    lines.append("Это исследование сигналов, не портфель. Groq не включён: прежний фильтр не улучшил результаты. Счета и пауза не меняются; доходность не подтверждена.")
    return "\n".join(lines)
