"""Read-only, forward PAPER check of timestamped ETH Chainlink reference ticks."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
import time

from . import unified15 as u

# Predeclared test boundary; history before this may train, not score.
START = int(datetime(2026, 12, 10, 14, tzinfo=timezone.utc).timestamp())
TWAP_START = int(datetime(2026, 12, 12, 15, 30, tzinfo=timezone.utc).timestamp())
MIN_FILLS = 30
VARIANTS = ("Стакан", "Калибровка стакана", "Калибровка + Chainlink")


def tick(raw):
    if not isinstance(raw, (tuple, list)) or len(raw) != 2:
        return None
    if not all(type(v) in (int, float) and math.isfinite(v) for v in raw) or raw[1] <= 0:
        return None
    return raw


def sample(start, payload, *, twap=False):
    try:
        first = payload["first"]
        stamp = first["received_ms"]
        observed = stamp / 1000
        if not start + 300 <= observed < start + 360:
            return None
        probe = first["chainlink_twap60" if twap else "chainlink_probe"]
        opening, latest = tick(probe["opening"]), tick(probe["decision"])
        if (not opening or not latest or not start <= opening[0] <= start + (0 if twap else 2)
                or not 0 <= observed - latest[0] <= 5):
            return None
        if u.pair15.schedule(payload.get("fee")) is None or not u.pair15.fresh(first, start):
            return None
        up, down = (min(first["books"][side]["asks"])[0] for side in u.pair15.SIDES)
        if not all(math.isfinite(p) and 0 < p < 1 for p in (up, down)):
            return None
        market = up / (up + down)
        move = u.lr.clip((math.log(latest[1]) - math.log(opening[1])) / .001, 3.)
        x = (1., u.lr.clip(u.lr.market_logit(market), 3.), move)
        return stamp, market, x, payload
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return None


def evaluate(samples, cutoff=START):
    results = [{"scores": [], "signals": 0, "fills": []} for _ in VARIANTS]
    for start, _, winner, stamp, market, x, payload in samples:
        if start < cutoff:
            continue
        earlier = sorted((r for r in samples if r[0] < start and (r[1]+1)*1000 <= stamp),
                         key=lambda r: (r[1], r[0]))[-u.lr.TRAIN_LIMIT:]
        train = [(u.lr.market_logit(r[4]), r[5], r[2] == "up") for r in earlier]
        weights = u.lr.fit(train)
        if weights is None:
            continue
        control = u.lr.fit([(offset, row[:2], y) for offset, row, y in train])
        offset = u.lr.market_logit(market)
        predictions = (market, u.lr.predict(offset, x[:2], control), u.lr.predict(offset, x, weights))
        for p, r in zip(predictions, results):
            r["scores"].append((stamp // 3600000, p, market, winner == "up", stamp))
            signal, pnl = u.execution(start, payload, p, winner)
            r["signals"] += signal
            if pnl is not None:
                r["fills"].append((stamp, pnl))
    return results


def report(path, now=None, *, twap=False):
    now = time.time() if now is None else now
    start_after = TWAP_START if twap else START
    source = "Chainlink TWAP 60 с" if twap else "Chainlink"
    data = []
    seen = set()
    attempted = start_ready = decision_ready = 0
    try:
        with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            rows = db.execute("""SELECT m.start,m.known_ts,m.winner,s.payload
                FROM markets m JOIN snapshots s USING(asset,start)
                WHERE m.asset='ETH' AND m.winner IN ('up','down')
                  AND s.received_ms >= (m.start+300)*1000 AND s.received_ms < (m.start+360)*1000
                  AND m.known_ts<=? AND m.known_ts>=m.start+900
                ORDER BY m.start,s.received_ms,s.minute""", (now,))
            for start, known, winner, raw in rows:
                if start in seen:
                    continue
                seen.add(start)
                try:
                    payload = json.loads(raw)
                    if twap:
                        if start < start_after:
                            continue
                        probe = payload.get("first", {}).get("chainlink_twap60")
                        if isinstance(probe, dict):
                            attempted += 1
                            start_ready += tick(probe.get("opening")) is not None
                            decision_ready += tick(probe.get("decision")) is not None
                    row = sample(start, payload, twap=twap)
                except (TypeError, ValueError, AttributeError):
                    continue
                if row:
                    data.append((start, known, winner, *row))
    except sqlite3.Error:
        return f"ETH 15m {source} · PAPER: журнал недоступен."
    results = evaluate(data, cutoff=start_after)
    scores = results[2]["scores"]
    n = len(scores)
    cutoff = datetime.fromtimestamp(start_after, timezone(timedelta(hours=5))).strftime("%d.%m %H:%M")
    lines = [f"ETH 15m · {source} против стакана · PAPER · с {cutoff} UTC+5",
             f"Пригодных исходов: {len(data)}, из них новых после отсечки: {sum(r[0] >= start_after for r in data)}; проверено на общих окнах: {n}.",
             "Один прогноз на 5-й минуте. Chainlink — входные данные; исход только Polymarket.",
             "9 долларов, комиссия, 5–12 с, +2¢, преимущество ≥2 п.п. до и после задержки."]
    if twap:
        lines.append(f"Из закрытых окон с попыткой записи TWAP: старт {start_ready}/{attempted}, "
                     f"цена на 5-й минуте {decision_ready}/{attempted}. Обычный спот не подставляется.")
    if not n:
        lines.append(f"Нужно {u.lr.MIN_TRAIN} пригодных исходов, известных до прогноза, и следующее закрытое окно.")
    else:
        for name, r in zip((*VARIANTS[:2], f"Калибровка + {source}"), results):
            brier = sum((p-y)**2 for _, p, _, y, _ in r["scores"]) / n
            lines.append(f"{name}: Brier {brier:.4f}; {len(r['fills'])}/{r['signals']} исполнений; {u.metrics(r['fills'])}")
        bounds = []
        for name, r in zip(VARIANTS[:2], results[:2]):
            pairs = [(h, p, q, y) for (h, p, _, y, _), (_, q, _, _, _) in zip(scores, r["scores"])]
            interval = u.paper_signal.interval(pairs)
            bounds.append(interval)
            delta = sum((p-y)**2-(q-y)**2 for _, p, q, y in pairs) / n
            detail = f"95% ДИ [{interval[0]:+.4f}; {interval[1]:+.4f}]" if interval else "мало окон или часов для ДИ"
            lines.append(f"{source} минус «{name}»: Brier {delta:+.4f}, {detail}. Меньше лучше.")
        fills = results[2]["fills"]
        midpoint = scores[n//2][4]
        early = sum(p for stamp, p in fills if stamp < midpoint)
        late = sum(p for stamp, p in fills if stamp >= midpoint)
        robust = len(fills) >= MIN_FILLS and early > 0 and late > 0 and sum(p for _, p in fills)-max(p for _, p in fills) > 0
        confirmed = robust and all(interval and interval[1] < 0 for interval in bounds)
        lines.append(f"P/L по половинам окон: ${early:+.2f} / ${late:+.2f}. Исполнений: {len(fills)}/{MIN_FILLS}.")
        lines.append("Критерии проверки пройдены; следующий шаг — отдельный PAPER-портфель." if confirmed
                     else "Доходность не подтверждена.")
    lines.append("Только расчёт по журналу. Настройки, счета, пауза и стратегия не меняются.")
    return "\n".join(lines)
