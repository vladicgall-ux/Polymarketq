"""Bounded in-memory snapshots and a shadow replay for confirmed PAPER signals."""
import asyncio
import json
import logging
import time
from collections import defaultdict, deque

from .execution import simulate_buy
from .feeds import AGG_TRADE_SOURCE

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

    async def measure(self, asset, source, request, *args):
        started = time.monotonic()
        result = await request(*args)
        self.observe(asset, source, (time.monotonic() - started) * 1000)
        return result

    async def measure_spot(self, asset, request):
        started = time.monotonic()
        candles = await request(asset)
        millis = (time.monotonic() - started) * 1000
        self.observe(asset, "spot_candles", millis)
        if candles:
            suffix = "agg" if candles[-1].get("source") == AGG_TRADE_SOURCE else "kline"
            self.observe(asset, f"spot_candles_{suffix}", millis)
        return candles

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
    labels = {"queue": "очередь события (прежняя смешанная метрика)",
              "queue_first": "первое событие → обработка",
              "queue_first_agg": "первый aggTrade → обработка",
              "queue_first_book": "первый стакан → обработка",
              "queue_first_kline": "первый kline → обработка",
              "queue_first_chainlink": "первый Chainlink → обработка",
              "queue_first_other": "первое прочее событие → обработка",
              "queue_latest": "последнее наблюдаемое событие → обработка",
              "queue_first_entry_window": "первое событие → обработка (окно 70–95с)",
              "queue_latest_entry_window": "последнее событие → обработка (окно 70–95с)",
              "cycle_dispatch": "старт цикла → обработка актива", "data": "данные",
              "lane_cycle": "цикл независимого актива (включая ожидание данных)",
              "market_meta": "рынок/метаданные (Gamma или кэш)", "spot_candles": "свечи/спот",
              "spot_candles_agg": "свечи/спот · aggTrade",
              "spot_candles_kline": "свечи/спот · kline (включая REST)",
              "book_up": "стакан Up", "book_down": "стакан Down",
              "oracle_cache": "Chainlink (чтение из памяти)", "model": "расчёт модели",
              "db": "запись сделки", "event_entry": "событие → запись входа PAPER", "result": "конец → подтверждённый итог",
              "telegram": "итог → приём Telegram"}
    for asset in assets:
        out.append(asset)
        for key, title in labels.items():
            items = metrics.get(asset, {}).get(key)
            if items:
                out.append(f"  {title}: {distribution(items)}")
    if any("queue_first" in metrics.get(asset, {}) for asset in assets):
        out.append("Первое/последнее событие — разные границы объединённых сигналов; "
                   "не время исполнения. Последнее включает принятые coalesced aggTrade.")
    if any("spot_candles" in metrics.get(asset, {}) for asset in assets):
        out.append("Свечи и два стакана запрашиваются параллельно; их времена не суммируются.")
    out.append("\nБыстрые снимки вокруг подтверждённых виртуальных входов · 7 дней")
    if not rows:
        out.append("Пока нет записанных входов. Задержка до экрана телефона не измеряется.")
        return "\n".join(out)
    captures = [(row, json.loads(row["frames"])) for row in rows]
    settled = [(row, data) for row, data in captures if row["status"] == "CLOSED"]
    out.append(f"Записей {len(captures)} · с итогом {len(settled)}")
    comparisons = []
    for row, data in settled:
        won = row["side"].casefold() == row["outcome"].casefold()
        pnls = {}
        for delay in DELAYS:
            sim = replay_fill(data, delay)
            if sim:
                pnls[delay] = (sim["shares"] if won else 0) - data["stake"]
        comparisons.append((data["stake"], pnls))

    for delay in DELAYS:
        filled = [pnls[delay] for _, pnls in comparisons if delay in pnls]
        out.append(f"{delay} мс: {len(filled)}/{len(settled)} исполнений" +
                   (f" · P/L ${sum(filled):+.2f}" if filled else ""))

    common = [(stake, pnls) for stake, pnls in comparisons if len(pnls) == len(DELAYS)]
    out.append(f"\nОдни и те же сигналы · исполнены на всех трёх задержках: {len(common)}/{len(settled)}")
    if common:
        staked = sum(stake for stake, _ in common)
        for delay in DELAYS:
            total = sum(pnls[delay] for _, pnls in common)
            out.append(f"{delay} мс: P/L ${total:+.2f} · ROI {total / staked:+.1%}")
        out.append("Сопоставимая выборка для сравнения цены. Пропущенные сигналы в неё не входят.")
    else:
        out.append("Нет общей выборки для сравнения цены.")
    out.append("Нет свежего обновления или комиссии → вход не засчитан. Это модель, не реальные исполнения.")
    return "\n".join(out)
