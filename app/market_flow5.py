"""Causal BTC/ETH taker-notional flow diagnostics from existing public aggTrade.
Not an entry gate, not Chainlink, and not a profitability claim.
"""
from collections import Counter, deque
from contextlib import closing
from datetime import datetime
import math
from pathlib import Path
import sqlite3

from .report_decode import decode
from . import vol5, chart5

ASSETS = ("BTC", "ETH")
START = int(datetime(2026, 12, 28, 10, 0, tzinfo=vol5.LOCAL).timestamp())


class MarketFlow5:
    def __init__(self):
        self.rows = {a: deque(maxlen=15) for a in ASSETS}
        self.last = {}
        self.first = {}
        self.gaps = Counter()
        self.errors = Counter()

    def reset(self, asset=None):
        for a in ASSETS if asset is None else (asset,):
            self.rows[a].clear()
            self.last.pop(a, None)
            self.first.pop(a, None)

    def ingest(self, asset, stamp, received, price, qty, buyer_maker, ident):
        if asset not in self.rows:
            return
        prev = self.last.get(asset)
        value = price * qty
        if not math.isfinite(value) or value <= 0:
            self.reset(asset)
            return
        if prev is not None:
            if ident <= prev[0] or stamp < prev[1] or received < prev[2]:
                return
            if ident != prev[0] + 1:
                self.gaps[asset] += 1
                self.reset(asset)
        rows = self.rows[asset]
        self.last[asset] = (ident, stamp, received)
        self.first.setdefault(asset, stamp)
        sec = int(stamp)
        if not rows or rows[-1][0] != sec:
            rows.append([sec, 0., 0., 0, received])
        row = rows[-1]
        row[1 if buyer_maker else 2] += value
        row[3] += 1
        row[4] = received

    def snapshot(self, asset, observed):
        end = int(observed) - 1
        start = end - 10
        result = {"v": 1, "end": end, "observed_ms": int(observed*1000),
                  "coverage": 0, "status": "gap", "imbalance": None,
                  "count": 0, "notional": None, "id_gaps": self.gaps[asset],
                  "observer_errors": self.errors[asset]}
        last = self.last.get(asset)
        rows = [r for r in self.rows[asset] if start <= r[0] < end and r[4] <= observed]
        result["coverage"] = len(rows)
        if last is None or not 0 <= observed-last[1] <= 2 or not 0 <= observed-last[2] <= 2:
            result["status"] = "stale"
            return result
        # A later ordered trade proves the selected interval has ended.
        if self.first.get(asset, observed) >= start or last[1] < end or len(rows) != 10:
            return result
        sell = sum(r[1] for r in rows)
        buy = sum(r[2] for r in rows)
        total = sell + buy
        if not math.isfinite(total) or total <= 0:
            result["status"] = "invalid"
            return result
        result.update(status="ok", imbalance=(buy-sell)/total, count=sum(r[3] for r in rows),
                      notional=total)
        return result

    def snapshot_contiguous(self, asset, observed):
        """V2 observer only: contiguous IDs bracket quiet seconds, not fake trades."""
        out=self.snapshot(asset,observed)
        out["v"]=2
        if out["status"]!="gap":
            return out
        end=out["end"]; start=end-10;last=self.last.get(asset)
        if (last is None or self.first.get(asset,observed)>=start or last[1]<end
                or not 0<=observed-last[1]<=2 or not 0<=observed-last[2]<=2):
            return out
        rows=[r for r in self.rows[asset] if start<=r[0]<end and r[4]<=observed]
        sell=math.fsum(r[1] for r in rows); buy=math.fsum(r[2] for r in rows); total=sell+buy
        if not math.isfinite(total) or total<0:
            out["status"]="invalid";return out
        out.update(status="ok" if total else "neutral",coverage=10,trade_seconds=len(rows),
                   quiet_seconds=10-len(rows),imbalance=(buy-sell)/total if total else 0.,
                   count=sum(r[3] for r in rows),notional=total)
        return out


def report(path, now):
    """First recorded 75–79s frame only, including rejected windows."""
    lines = ["PAPER · BTC/ETH поток агрессивных покупок и продаж (не фильтр).",
             "Последние 10 завершённых секунд, строго непрерывные ID и 10/10 наблюдений. "
             "Направление потока сравнивается только с известным исходом; это не сделки."]
    counts = {a: Counter() for a in ASSETS}
    groups = {}
    since = max(START + 300, int(now)-48*3600)
    try:
        # Only the three potentially relevant sparse buckets. No schema change
        # and a bounded read on the existing end-time index.
        with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
            rows = db.execute(
                "SELECT l.asset,l.slug,l.end_ts,l.observed_ms,l.snapshot,o.winner,o.known_ts "
                "FROM market_log l LEFT JOIN market_log_outcomes o ON l.slug=o.slug "
                "WHERE l.end_ts>=? AND l.end_ts<=? AND l.bucket IN (15,16,17,18) "
                "AND l.observed_ms<=? AND l.asset IN ('BTC','ETH') "
                "ORDER BY l.end_ts,l.slug,l.observed_ms", (since, now+300, now*1000)).fetchall()
    except sqlite3.Error:
        return "\n".join(lines+["Журнал недоступен."])
    for asset,slug,end,stamp,raw,winner,known in rows:
        key=(asset,slug,end)
        group=groups.setdefault(key, ({},winner,known))
        group[0][stamp-(end-300)*1000]=raw
    for (asset,slug,end),(samples,winner,known) in groups.items():
        first=next((x for x in sorted(samples) if 75000<=x<80000),None)
        if first is None:continue
        try:
            frame=decode(samples[first]); flow=frame.get("market_flow5",{})
            if flow.get("v")!=1:continue
            c=counts[asset];c["sample"]+=1
            if flow.get("status")!="ok":
                c[flow.get("status","unknown")]+=1
                continue
            imbalance=flow.get("imbalance")
            if not isinstance(imbalance,(int,float)) or not math.isfinite(imbalance) or abs(imbalance)>1:
                c["invalid"]+=1;continue
            c["complete"]+=1
            side="up" if imbalance>0 else "down" if imbalance<0 else None
            if side is None:
                c["neutral"]+=1
                continue
            control,_=chart5.control_signal(frame.get("chart5") or {})
            if control:
                c["control_direction"]+=1
                c["agree"]+=int(side==control)
                if vol5.select(sorted(samples)):
                    trade,reason=chart5.control((end-300)*1000,samples,9.)
                    c["passes" if trade else "rejected"]+=1
                    if not trade:c["reject:"+str(reason)]+=1
                if winner in ("Up","Down","up","down") and known is not None and end<=known<=now:
                    c["known"]+=1
                    c["flow_correct"]+=int(side==winner.lower())
                    c["control_correct"]+=int(control==winner.lower())
        except (ValueError,TypeError,AttributeError,KeyError):
            counts[asset]["invalid"]+=1
    for asset,c in counts.items():
        reasons=", ".join(f"{k[7:]} {v}" for k,v in c.most_common() if k.startswith("reject:")) or "нет"
        lines.append(f"{asset}: кадров {c['sample']}, полных {c['complete']}, пропусков {c['gap']}, "
                     f"старых {c['stale']}, ошибок {c['invalid']}; согласие с разворотом "
                     f"{c['agree']}/{c['control_direction']}; фикс. $9 допусков {c['passes']}, "
                     f"отказов {c['rejected']} ({reasons}). "
                     f"На общих известных исходах направление потока {c['flow_correct']}/{c['known']}, "
                     f"старый сигнал {c['control_correct']}/{c['known']}.")
    return "\n".join(lines)
