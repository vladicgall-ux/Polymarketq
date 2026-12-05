"""Bounded in-memory snapshots and a shadow replay for confirmed PAPER signals."""
import asyncio
import json
import logging
import time
from collections import defaultdict, deque

from .execution import simulate_buy

log = logging.getLogger(__name__)
DELAYS = (250, 1000, 5000)
CAPTURE_AFTER = 6.0
CAPTURE_BEFORE = 1.0


def distribution(values):
    seq = sorted(values)
    if not seq:
        return "—"
    def at(pct):
        return seq[max(0, (len(seq) * pct + 99) // 100 - 1)]
    return f"{at(50):.0f}/{at(95):.0f} мс (n={len(seq)})"


class LatencyTracker:
    def __init__(self, db):
        self.db = db
        self.metrics = defaultdict(lambda: defaultdict(lambda: deque(maxlen=400)))
        self.books = defaultdict(lambda: deque(maxlen=32))
        self.last_frame = {}
        self.active = {}
        self.tasks = set()
        self._closed = False

    def observe(self, asset, name, millis):
        if millis is not None and millis >= 0:
            self.metrics[asset][name].append(millis)

    def metrics_snapshot(self):
        return {asset: {name: tuple(values) for name, values in groups.items()}
                for asset, groups in self.metrics.items()}

    def needs_frame(self, asset, now):
        return now - self.last_frame.get(asset, -1000) >= .050

    def add_frame(self, asset, stamp, mapping):
        self.last_frame[asset] = stamp
        ring = self.books[asset]
        ring.append((stamp, mapping))
        active = self.active.get(asset)
        if active and active["ts"] <= stamp <= active["ts"] + CAPTURE_AFTER:
            if active["token"] in mapping and len(active["frames"]) < 150:
                seen, levels = mapping[active["token"]]
                ms = round((seen - active["ts"]) * 1000)
                if ms >= 0 and (not active["frames"] or ms > active["frames"][-1][0]):
                    active["frames"].append((ms, levels))

    def capture(self, t, stamp, token, dec, cfg, stake):
        if self._closed or t["asset"] in self.active:
            return
        asset = t["asset"]
        frames = [(round((book[token][0]-stamp)*1000), book[token][1])
                  for arrival, book in self.books[asset]
                  if stamp-CAPTURE_BEFORE <= arrival < stamp and token in book]
        cap = dict(ts=stamp, token=token, frames=frames,
                   fee_schedule=cfg.get("fee_schedule"), slippage=cfg["slippage"],
                   probability=dec.p, needed=dec.need, max_price=cfg["max_price"], stake=stake,
                   entry=t["entry"])
        self.active[asset] = cap
        task = asyncio.create_task(self._finish(t, cap))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _finish(self, trade, cap):
        asset = trade["asset"]
        try:
            await asyncio.sleep(CAPTURE_AFTER)
        finally:
            self.active.pop(asset, None)
        try:
            payload = {k: v for k, v in cap.items() if k not in ("ts", "token")}
            await asyncio.to_thread(self.db.log_signal_frames, trade["id"], int(time.time()), json.dumps(
                payload, separators=(",", ":"), allow_nan=False))
        except Exception:
            log.exception("Не удалось сохранить быстрый журнал PAPER-сигнала")

    async def stop(self):
        self._closed = True
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def replay_fill(data, delay):
    # First captured frame at or after the simulated delay. Never skip to a better later quote.
    selected = next(((ms, asks) for ms, asks in data["frames"] if ms >= delay), None)
    if not selected or selected[0] > delay + 500 or data["fee_schedule"] is None:
        return None
    sim = simulate_buy(selected[1], data["stake"], 0, data["slippage"], data["fee_schedule"])
    if (sim and sim["entry"] <= data["max_price"]
            and data["probability"] - sim["break_even"] >= data["needed"]):
        return sim


def report(rows, metrics, assets):
    out = ["Задержка PAPER · медиана / p95"]
    labels = {"queue": "очередь события", "data": "данные", "model": "расчёт модели",
              "db": "запись сделки", "event_entry": "событие → запись входа PAPER", "result": "конец → подтверждённый итог",
              "telegram": "итог → приём Telegram"}
    for asset in assets:
        out.append(asset)
        for key, title in labels.items():
            items = metrics.get(asset, {}).get(key)
            if items:
                out.append(f"  {title}: {distribution(items)}")
    out.append("\nБыстрые снимки вокруг подтверждённых виртуальных входов · 7 дней")
    if not rows:
        out.append("Пока нет записанных входов. Задержка до экрана телефона не измеряется.")
        return "\n".join(out)
    captures = [(row, json.loads(row["frames"])) for row in rows]
    settled = [(row, data) for row, data in captures if row["status"] == "CLOSED"]
    out.append(f"Записей {len(captures)} · с итогом {len(settled)}")
    for delay in DELAYS:
        filled = []
        for row, data in settled:
            sim = replay_fill(data, delay)
            if sim:
                won = row["side"].casefold() == row["outcome"].casefold()
                filled.append((sim["shares"] if won else 0) - data["stake"])
        out.append(f"{delay} мс: {len(filled)}/{len(settled)} исполнений" +
                   (f" · P/L ${sum(filled):+.2f}" if filled else ""))
    out.append("Нет свежего обновления или комиссии → вход не засчитан. Это модель, не реальные исполнения.")
    return "\n".join(out)
