"""Forward-only paired observation for two independent PAPER simulations."""
import asyncio
from collections import Counter
from contextlib import closing
from datetime import datetime
import logging
from pathlib import Path
import sqlite3
import time

from . import adaptive5, bounce5, reverse5_alerts, reverse5_sessions, vol5

START = int(datetime(2026, 12, 22, tzinfo=vol5.LOCAL).timestamp())
END = bounce5.END
GRACE = 86400
ASSETS = ("BTC", "ETH")
log = logging.getLogger(__name__)


def portfolio(rows, now, asset):
    # For BTC preserve its existing virtual balance and decision history.
    start = bounce5.START if asset == "BTC" else START
    return adaptive5.replay(rows, now, adaptive=True, dynamic=True, protected=True,
                            start_at=start, end_at=END, adaptive_entry=bounce5.entry,
                            market_asset=asset, collect_events=True)


def read_rows(path, now):
    if now < START or now >= bounce5.START+13*86400:
        return []
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=3)) as db:
        raw = list(vol5._windows(db, now, since=bounce5.START+300,
                                until=min(END+300, now+301), include_known=True))
    return raw


def paired(rows, now):
    # Identical feature/book gate to BTC's existing /bounce5 report.
    return [r for r in rows if bounce5.feature_for(r[2], r[1], now) is not None]


def day(stamp):
    return datetime.fromtimestamp(stamp/1000,vol5.LOCAL).strftime("%d.%m")


def totals(results, now):
    days = Counter()
    opened = {a: set() for a in ASSETS}
    for asset, r in results.items():
        for e in r.events:
            if not START*1000 <= e.start < END*1000:
                continue
            if e.kind == "open":
                opened[asset].add(e.start)
                days[day(e.entered),asset] += 1
    overlap = Counter(map(day, opened["ETH"] & opened["BTC"]))
    labels = sorted({d for d,_ in days} | {day(min(now, END-1)*1000)})
    return [(d,days[d,"BTC"],days[d,"ETH"],overlap[d]) for d in labels]


def report(path, now):
    lines = ["ETH 5m · отскок + сравнение с BTC · PAPER",
             "22.12 00:00 – 26.12 12:00 Челябинск; только новые окна ETH.",
             "Те же сигнал, подтверждение 5–12 с, комиссия, +2¢, предел 70¢, защита 6%.",
             "ETH: виртуальные $300, ставка 3%, одна позиция. BTC ведётся отдельно."]
    if now < START:
        return "\n".join(lines + ["Новые окна ещё не начались."])
    if now >= bounce5.START+13*86400:
        return "\n".join(lines + ["Журнал мог быть очищен; итоги недоступны."])
    raw = read_rows(path, now)
    data = paired(raw,now)
    available = {a: {r[1] for r in data if r[0] == a and r[1] >= START*1000} for a in ASSETS}
    results = {a: portfolio(data,now,a) for a in ASSETS}
    eth = results["ETH"]
    total_eth = sum(r[0]=="ETH" and r[1]>=START*1000 for r in raw)
    lines += [f"Окон ETH {total_eth}; с парой и признаками {len(available['ETH'])}. "
              f"Синхронных окон BTC/ETH с парой: {len(available['ETH'] & available['BTC'])}.",
              f"ETH: {adaptive5.summary(eth.closed)} · свободно ${eth.balance:.2f} · "
              f"открыто {int(eth.opened is not None)} · просадка ${eth.dd:.2f}."]
    if eth.skips:
        lines.append("Пропуски ETH: "+", ".join(f"{k}: {v}" for k,v in eth.skips.most_common(4)))
    lines.append("Входы по времени начала сделки (Челябинск; цель 30 вместе):")
    lines += [f"  {d}: BTC {b} + ETH {e} = {b+e}; в одном 5m окне у обоих: {j}."
              for d,b,e,j in totals(results,now)]
    lines += ["Новые входы завершены." if now >= END else "Принимаются новые окна.",
              "Отдельные журналы, не общий портфель. Реальных ордеров нет."]
    return "\n".join(lines)


def events_since(path, now, since_ms):
    data = paired(read_rows(path, now),now)
    events = [(asset,e) for asset in ASSETS for e in portfolio(data,now,asset).events
              if since_ms <= e.stamp <= now*1000 and START*1000 <= e.start < END*1000]
    return sorted(events,key=lambda item:(item[1].stamp,item[1].kind!="close",item[0]))


async def notify_recent(path, ledger, ui, now, since_ms):
    if not ui.admin_id():
        return
    for asset,e in await asyncio.to_thread(events_since,path,now,since_ms):
        if await asyncio.to_thread(reverse5_alerts.claim,ledger,f"{asset}:{e.key}"):
            link = f"https://polymarket.com/event/{asset.lower()}-updown-5m-{e.start//1000}"
            await ui.notify(f"{asset} 5m · новый отскок · PAPER\n"+reverse5_sessions.fmt_event(e),link)


async def run_alerts(path, ui):
    main = Path(path).resolve()
    ledger = main.with_name("eth_btc_bounce5_notices.sqlite3")
    if ledger.resolve() == main:
        log.error("PAPER отскок: совпадают пути журнала уведомлений и базы")
        return
    # Short restart lookback to catch a close during rebuild, with persistent dedupe.
    since_ms = max(START*1000, int((time.time()-180)*1000))
    while (now := int(time.time())) < END + GRACE:
        if now*1000 >= since_ms:
            try:
                await notify_recent(main,ledger,ui,now,since_ms)
                since_ms = max(since_ms,(now-180)*1000)
            except sqlite3.Error:
                log.warning("PAPER отскок: журнал временно недоступен",exc_info=True)
        await asyncio.sleep(40)
