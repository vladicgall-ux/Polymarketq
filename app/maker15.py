"""Read-only, fixed 15m PAPER comparison. Never submits orders or credits cash."""
from contextlib import closing
import json
import math
import time

SIDES = ("up", "down")
LOT = 9
LABELS = ("Фаворит сразу", "Фаворит лимитом", "Лимиты на обе стороны", "Фаворит с перевесом 2:1")


def valid(book):
    bid, ask, bid_size, ask_size = book
    return (0 < bid <= ask < 1 and ask-bid <= .0300000001 and
            0 < bid_size < math.inf and 0 < ask_size < math.inf)


def clean(books):
    return (all(valid(books[s]) for s in SIDES)
            and abs(sum(books[s][0]+books[s][1] for s in SIDES)/2-1) <= .0300000001)


def plan(first, after, fee):
    """Fixed five-minute signal, rechecked before either order would be accepted."""
    if not clean(first) or not clean(after):
        return None
    limits = {s:round(first[s][0]-.02, 6) for s in SIDES}
    if not all(.20 <= limits[s] <= .70 and limits[s] < after[s][1] for s in SIDES):
        return None
    if sum(limits.values()) >= 1:
        return None
    leaders = [s for s in SIDES if first[s][0]+first[s][1] > 1]
    if len(leaders) != 1:
        return None
    favorite = leaders[0]
    if after[favorite][0]+after[favorite][1] <= 1:
        return None
    costs = []
    rate, exponent = fee
    for quote in (first[favorite], after[favorite]):
        p = quote[1]+.02
        if not .20 <= quote[1] < p < 1 or quote[3] < LOT:
            return None
        costs.append(p+rate*(p*(1-p))**exponent)
    if max(costs) > .70+1e-12 or costs[1]-costs[0] > .02+1e-12:
        return None
    return favorite, costs[1], limits


def pressure(order, first, after):
    favorite = order[0]
    return all(book[favorite][2] >= 2*book[favorite][3] for book in (first,after))


def fills(order, later, supported):
    """Only a strict trade-through proxy with visible size, never a mere touch."""
    favorite, cost, limits = order
    matched = {}
    for books in later:
        if clean(books):
            for side in SIDES:
                if books[side][1] < limits[side]-1e-9 and books[side][3] >= LOT:
                    matched[side] = limits[side]
    return ({favorite:cost}, {favorite:limits[favorite]} if favorite in matched else {}, matched,
            {favorite:cost} if supported else {})


class Result:
    def __init__(self):
        self.traded = self.double = self.wins = self.net = self.spent = self.single_net = 0
        self.best = -math.inf

    def add(self, orders, winner):
        if not orders:
            return
        cost = LOT * sum(orders.values())
        pnl = LOT * (winner in orders) - cost
        self.spent += cost
        self.traded += 1
        self.net += pnl
        self.wins += pnl > 0
        self.best = max(self.best,pnl)
        self.double += len(orders)==2
        if len(orders) == 1:
            self.single_net += pnl

    def line(self, name):
        if not self.spent:
            return name + " · нет исполнений"
        return (f"{name} · плюс {self.wins}/{self.traded} · ${self.net:+.2f} · "
                f"ROI {self.net/self.spent:+.2%} · без лучшей ${self.net-self.best:+.2f}")


def top(frame):
    books = {}
    for side in SIDES:
        book = frame["books"][side]
        bid, support = max(book["bids"])
        ask, offered = min(book["asks"])
        books[side] = bid, ask, support, offered
    return books


def signal(start, first, after, fee):
    from . import pair15
    from .research15 import pair_ready
    try:
        schedule = pair15.schedule(fee)
        if (schedule is None or not 300000 <= first["received_ms"]-start*1000 <= 305000
                or not pair_ready(first, after, schedule)):
            return None
        a,b = top(first),top(after)
        order = plan(a,b,schedule)
        if order:
            return order[0],order[1],int(pressure(order,a,b))
    except (ValueError,TypeError,KeyError,IndexError,ArithmeticError):
        return None
    return None


def remember(db, asset, start, first, second, fee):
    # Same transaction as the first saved pair. Never reconstruct new signals from outcomes.
    if not 300000 <= first["received_ms"]-start*1000 <= 305000:
        return
    choice = signal(start, first, second, fee)
    db.execute("""INSERT OR IGNORE INTO depth15(asset,start,side,cost,supported)
                  VALUES(?,?,?,?,?)""", (asset,start,*(choice or (None,None,None))))


def report(research, now=None):
    now = int(time.time()) if now is None else now
    if not research.path.exists():
        return "Ждём журнала 15m."
    lines = ["BTC и ETH · глубина 2:1 · PAPER · до 14 дней",
             "5-я минута · 9 контрактов · 20–70¢ · комиссия и +2¢ включены.",
             "Теневой расчёт без списаний. Пропущенный вход даёт $0."]
    with closing(research.connect()) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='depth15'").fetchone():
            return "Ждём первого цикла 15m."
        for forward in (True,False):
            control, filtered = Result(),Result()
            assets = {"BTC":Result(),"ETH":Result()}
            checked = pending = 0
            if forward:
                rows = db.execute("""SELECT d.asset,d.start,d.side,d.cost,d.supported,m.winner,m.known_ts
                    FROM depth15 d JOIN markets m USING(asset,start)
                    WHERE d.start BETWEEN ? AND ? ORDER BY d.start,d.asset""",(now-14*86400,now-300))
            else:
                rows = db.execute("""SELECT m.asset,m.start,s.payload,NULL,NULL,m.winner,m.known_ts
                    FROM markets m JOIN snapshots s USING(asset,start)
                    LEFT JOIN depth15 d USING(asset,start)
                    WHERE d.start IS NULL AND m.start BETWEEN ? AND ?
                      AND s.minute=CAST(m.start/60 AS INTEGER)+5
                      AND s.received_ms BETWEEN (m.start+300)*1000 AND (m.start+305)*1000
                    ORDER BY m.start,m.asset""",(now-14*86400,now-900))
            for asset,start,side,cost,supported,winner,known in rows:
                checked += 1
                if not forward:
                    try:
                        data = json.loads(side)
                        choice = signal(start,data["first"],data["after"],data["fee"])
                    except (KeyError,ValueError,TypeError):
                        continue
                    if not choice:
                        continue
                    side,cost,supported = choice
                if not side:
                    continue
                if winner not in SIDES or not known or not start+900 <= known <= now:
                    pending += 1
                    continue
                control.add({side:cost},winner)
                if supported:
                    filtered.add({side:cost},winner)
                    assets[asset].add({side:cost},winner)
            lines += ["", "После обновления" if forward else "Архив до обновления",
                      f"Замеров {checked} · кандидатов без исхода {pending}",
                      control.line("База"), filtered.line("Перевес 2:1")]
            if filtered.traded:
                lines += [f"Разница с базой ${filtered.net-control.net:+.2f}",
                          f"BTC ${assets['BTC'].net:+.2f} · ETH ${assets['ETH'].net:+.2f}"]
    lines.append("Сигнал фиксируется до исхода. Прибыльность не подтверждена.")
    return "\n".join(lines)
