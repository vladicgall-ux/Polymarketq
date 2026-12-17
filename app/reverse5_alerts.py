"""Private Telegram notices for newly observed 3% PAPER events; no order access."""
import asyncio
from contextlib import closing
import logging
from pathlib import Path
import sqlite3
import time

from . import reverse5_sessions as sessions

log = logging.getLogger(__name__)


def claim(path, key):
    """Claim before transport: an uncertain delivery is not sent twice."""
    with closing(sqlite3.connect(path, timeout=3)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS sent (event_key TEXT PRIMARY KEY)")
        return db.execute("INSERT OR IGNORE INTO sent VALUES (?)", (key,)).rowcount == 1


def recent_events(path, now, since_ms):
    rows = sessions.rows_for(path, now)
    events, *_ = sessions.replay(rows, now, dynamic=True)
    return [e for e in events if since_ms <= e.stamp <= now * 1000]


async def notify_recent(path, ledger, ui, now, since_ms):
    if not ui.admin_id():
        return
    for event in await asyncio.to_thread(recent_events, path, now, since_ms):
        if await asyncio.to_thread(claim, ledger, event.key):
            link = f"https://polymarket.com/event/btc-updown-5m-{event.start // 1000}"
            await ui.notify("BTC 5m · PAPER · ставка 3%\n" + sessions.fmt_event(event), link)


async def run(path, ui):
    since_ms = max(sessions.START * 1000, int(time.time() * 1000))
    ledger = Path(path).resolve().with_name("reverse5_alerts.sqlite3")
    if ledger == Path(path).resolve():
        log.error("BTC 5m PAPER: пути базы и журнала уведомлений совпадают")
        return
    while (now := int(time.time())) < sessions.END + 86400:
        if now * 1000 >= since_ms:
            try:
                await notify_recent(path, ledger, ui, now, since_ms)
                # Allow delayed visibility of journal rows without duplicate sends.
                since_ms = max(since_ms, (now - 180) * 1000)
            except sqlite3.Error:
                log.warning("BTC 5m PAPER: журнал временно недоступен", exc_info=True)
        await asyncio.sleep(20)
