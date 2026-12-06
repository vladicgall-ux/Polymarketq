"""ETH PAPER source health. Read-only and independent of the trade loop."""
import asyncio
import json
import logging
import time

from . import edge

log = logging.getLogger(__name__)
CHECK_EVERY = 30
PERSIST = 120
BOOK_MAX_AGE = 60
RESOLUTION_AGE = 900


def journal_issues(db, now):
    issues = {}
    with db._ro() as c:
        rows = c.execute(
            "SELECT observed_ms,snapshot FROM market_log WHERE asset='ETH' AND end_ts BETWEEN ? AND ? "
            "AND observed_ms BETWEEN ? AND ? ORDER BY observed_ms DESC",
            (now - BOOK_MAX_AGE, now + edge.WINDOW_SECONDS, (now - BOOK_MAX_AGE) * 1000, now * 1000),
        ).fetchall()
        pending = c.execute(
            "SELECT COUNT(DISTINCT l.slug) FROM market_log l WHERE l.asset='ETH' AND l.end_ts BETWEEN ? AND ? "
            "AND NOT EXISTS (SELECT 1 FROM market_log_outcomes o WHERE o.slug=l.slug)",
            (now - 3600, now - RESOLUTION_AGE),
        ).fetchone()[0]
    if not rows:
        issues["journal"] = "В журнале ETH нет новых снимков больше минуты."
    else:
        def good(row):
            snapshot = {"observed_ms": row["observed_ms"], "features": json.loads(row["snapshot"])}
            return all(edge.quote_is_fresh(snapshot, side) and edge.levels(snapshot, side)
                       for side in ("up", "down"))
        if not any(map(good, rows)):
            issues["book"] = "За последнюю минуту не записан свежий стакан ETH с обеих сторон."
    if pending >= 3:
        issues["outcomes"] = f"У {pending} недавних окон ETH нет исхода уже больше 15 минут."
    return issues


class FeedHealth:
    def __init__(self, db, flow, settings, notify):
        self.db, self.flow, self.settings, self.notify = db, flow, settings, notify
        self.since = {}
        self.alerted = {}
        self.latest = None

    async def check(self, now):
        if "ETH" not in self.settings.get("assets").split(","):
            self.latest, self.since, self.alerted = None, {}, {}
            return
        current = await asyncio.to_thread(journal_issues, self.db, int(now))
        if not self.flow.recent(now):
            current["flow"] = "Нет свежих сделок ETH из Binance."
        self.latest = current
        self.since = {key: self.since.get(key, now) for key in current}
        new = {key: msg for key, msg in current.items()
               if key not in self.alerted and now - self.since[key] >= PERSIST}
        recovered = [key for key, msg in self.alerted.items()
                     if key not in current and not (key == "book" and "journal" in current)]
        if not new and not recovered:
            return
        lines = ["ETH PAPER · состояние данных"]
        lines += [f"⚠️ {msg}" for msg in new.values()]
        labels = {"flow": "поток Binance", "journal": "запись журнала", "book": "стакан ETH", "outcomes": "запись исходов"}
        lines += [f"✅ Восстановлено: {labels[key]}." for key in recovered]
        if await self.notify("\n".join(lines)):
            self.alerted.update(new)
            for key in recovered:
                del self.alerted[key]

    def report(self):
        if self.latest is None:
            return "ETH PAPER · мониторинг ещё не проверял данные или ETH выключен."
        if self.latest:
            return "ETH PAPER · данные\n" + "\n".join(self.latest.values())
        return "ETH PAPER · свежие стаканы и сделки Binance поступают, задержки исходов выше порога не выявлены."

    async def run(self):
        while True:
            try:
                await self.check(time.time())
            except Exception:
                log.exception("Не удалось проверить источники ETH PAPER")
            await asyncio.sleep(CHECK_EVERY)
