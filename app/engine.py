"""Движок: данные → модель → paper-сделки → расчёт по итогу рынка Polymarket."""
from __future__ import annotations

import asyncio
import html
import sqlite3
import logging
import math
import time
from dataclasses import dataclass

from . import protected_resume5, protection_fix5, adaptive5, chart5, config, eth_bounce5, risk, loss_guard5, vol5, fresh5, fast_chart5, bid_quality5, eth_chart_relax5, btc_fresh_reversal5, btc_fresh_resume5, eth_fresh_reversal5, paired_chart5, proxy_chart5, smart_window5
from .calibration import comparison_report
from .execution import simulate_buy, valid_fee_schedule
from .feeds import sigma_per_sec, window_open
from .market_data import slug_for, window_epoch
from .latency import LatencyTracker
from .research import RETENTION_SECONDS, TimingExperiment
from .strategy import REGIME_RU, Snapshot, classify
from .trade_card import outcome_ru, render_trade_card

log = logging.getLogger("engine")
PROBE_BUCKETS = (60, 150, 210)
EVENT_INTERVAL = 0.10
ENTRY_EVENT_INTERVAL = 0.05
ENTRY_WINDOW_START = 70
ENTRY_WINDOW_END = 95
VOID_AFTER = 3600  # если рынок не разрешился за час — ставка возвращается


@dataclass(slots=True)
class PendingUpdate:
    # Preserve the pre-existing scheduling timestamp separately from diagnostic
    # first/latest arrival. Coalesced agg ticks must not change poll suppression.
    stamp: float
    first_at: float
    first_source: str
    latest_at: float
    latest_source: str


def _local(ts: float) -> str:
    return time.strftime("%H:%M", time.gmtime(ts + config.DAY_UTC_OFFSET * 3600))


class Engine:
    def __init__(self, db, settings, md, feed, strategy, notifier, rt, chainlink=None, groq=None, eth_fast=None, eth_flow=None, twap5=None):
        self.db, self.settings, self.md, self.feed = db, settings, md, feed
        self.strategy, self.notifier, self.rt = strategy, notifier, rt
        self.chainlink = chainlink
        self.twap5 = twap5
        self.groq = groq
        self.eth_fast = eth_fast
        self.eth_flow = eth_flow
        self._updates = asyncio.Event()
        self._lane_wakes = {}
        self._lane_errors = {}
        self._entry_messages = asyncio.Queue()
        self._report_ready = asyncio.Event()
        self._report_confirmed_at = {}
        self.latency = LatencyTracker(db)
        self._fast_next_check = {}
        self._report_retry_delay = 2
        self._pending_updates = {}
        self._active_assets = None  # initialized/refreshed on each scheduler step
        self._last_market_event = {}
        self._fast_mode = False
        self._next_check: dict = {}
        self._entry_candidates: dict[str, tuple] = {}
        self._comparison_candidates: dict[str, tuple] = {}
        self._comparison_epoch = None
        self._probe_epoch = None
        self._saved_probes = set()
        self._comparison_entered = set()
        self._reports_retry_at = 0.0
        self._summary_retry_at = 0.0
        self._err_since = 0.0
        self._last_alert = 0.0
        self._next_log_cleanup = 0.0
        self._timing = TimingExperiment(db, strategy, self.confirmed)
        self._smart5 = smart_window5.Sampler()
        self.kraken_shadow = None
        self.kraken_bbo = None

    def market_updated(self, asset, source="other"):
        if self._active_assets is not None and asset not in self._active_assets:
            return
        stamp = time.monotonic()
        pending = self._pending_updates.get(asset)
        if pending is None:
            self._pending_updates[asset] = PendingUpdate(stamp, stamp, source, stamp, source)
        else:
            pending.stamp = pending.latest_at = stamp
            pending.latest_source = source
        wake = self._lane_wakes.get(asset)
        if wake is not None:
            wake.set()
        else:
            self._updates.set()

    def fast_spot_updated(self, asset):
        # Do not let the additional fast-trigger path turn missing order books
        # or Gamma metadata into network retries. Existing polling remains.
        if self._active_assets is not None and asset not in self._active_assets:
            return
        pending = self._pending_updates.get(asset)
        if pending is not None:
            # Already queued: observe the coalesced arrival, do not alter
            # the original scheduling timestamp or redo market readiness.
            pending.latest_at = time.monotonic()
            pending.latest_source = "agg"
            return
        if self.md.fast_path_ready(asset):
            self.market_updated(asset, "agg")

    def book_updated(self, asset):
        self.market_updated(asset, "book")
        stamp = time.monotonic()
        if self.latency.needs_frame(asset, stamp):
            mapping = self.md.cached_book_frame(asset)
            if mapping:
                self.latency.add_frame(asset, stamp, mapping)

    def event_interval(self, now, asset=None):
        """Use a shorter PAPER coalescing floor only near sampled entries.

        Require the selected lane to have warm spot and book paths (all
        assets in legacy shared mode). Never accelerate fallback REST.
        Freshness is still checked independently at actual dispatch.
        """
        phase = now - window_epoch(now)
        assets = frozenset({asset}) if asset is not None else self._active_assets
        if (not config.PAPER_FAST_ENTRY_CADENCE or not assets
                or not assets <= {"BTC", "ETH"}
                or not ENTRY_WINDOW_START <= phase < ENTRY_WINDOW_END):
            return EVENT_INTERVAL
        book_ready = getattr(self.md, "fast_path_ready", None)
        spot_ready = getattr(getattr(self, "feed", None), "fast_path_ready", None)
        if book_ready and spot_ready and all(book_ready(a) and spot_ready(a, now) for a in assets):
            return ENTRY_EVENT_INTERVAL
        return EVENT_INTERVAL

    async def run(self):
        self._fast_mode = True
        next_full_cycle = 0.0
        while True:
            started = time.monotonic()
            full_cycle = started >= next_full_cycle
            updates, self._pending_updates = self._pending_updates, {}
            self._updates.clear()
            self._last_market_event.update({asset: event.stamp for asset, event in updates.items()})
            if full_cycle:
                next_full_cycle = started + config.POLL_SECONDS
            try:
                # Paired wall/monotonic anchor immediately before entering step.
                # Settings reads and dispatch delays must not backdate decisions.
                cycle_wall, cycle_mono = time.time(), time.monotonic()
                await self.step(cycle_wall, updates=updates, full_cycle=full_cycle,
                                cycle_started=cycle_mono)
            except asyncio.CancelledError:
                raise
            except sqlite3.Error as e:
                log.exception("Ошибка хранилища")
                self.rt.blocked = "SQLite: входы остановлены до восстановления базы"
                self.rt.last_error, self.rt.last_error_ts = str(e), time.time()
                if time.time() - self._last_alert > 300:
                    self._last_alert = time.time()
                    await self.notifier.notify("⚠️ " + self.rt.blocked)
            except Exception as e:  # noqa: BLE001
                log.exception("Ошибка цикла")
                self.rt.last_error, self.rt.last_error_ts = f"{type(e).__name__}: {e}", time.time()
            interval = self.event_interval(time.time())
            await asyncio.sleep(max(0, interval - (time.monotonic() - started)))
            try:
                async with asyncio.timeout(max(0, next_full_cycle - time.monotonic())):
                    await self._updates.wait()
            except TimeoutError:
                pass

    async def run_isolated(self):
        """One bounded scheduler per active market; no cross-asset I/O barrier.

        All workers remain on the same event loop/SQLite risk ledger. Each lane
        executes at most one step at a time; removing an asset cancels its
        in-flight reads. The ordinary periodic poll is retained per asset.
        """
        self._fast_mode = True
        lanes = {}
        try:
            while True:
                try:
                    assets = tuple(self.settings.all()["assets"].split(","))
                except sqlite3.Error:
                    self.rt.blocked = "SQLite: входы остановлены до восстановления базы"
                    await asyncio.sleep(.5)
                    continue
                self._active_assets = frozenset(assets)
                for asset in tuple(lanes):
                    if asset not in assets:
                        task = lanes.pop(asset)
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        self._lane_wakes.pop(asset, None)
                        self._pending_updates.pop(asset, None)
                        self._lane_errors.pop(asset, None)
                        self._entry_candidates.pop(asset, None)
                        self._comparison_candidates.pop(asset, None)
                        self._last_market_event.pop(asset, None)
                    elif lanes[asset].done():
                        # Unexpected errors belong to the existing supervisor.
                        lanes[asset].result()
                        raise RuntimeError(f"PAPER lane stopped: {asset}")
                for asset in assets:
                    if asset not in lanes:
                        wake = self._lane_wakes[asset] = asyncio.Event()
                        lanes[asset] = asyncio.create_task(self._run_lane(asset, wake),
                                                          name=f"paper-lane-{asset}")
                await asyncio.sleep(.5)
        finally:
            for task in lanes.values():
                task.cancel()
            await asyncio.gather(*lanes.values(), return_exceptions=True)
            self._lane_wakes.clear()

    async def _run_lane(self, asset, wake):
        next_full_cycle = 0.0
        while True:
            started = time.monotonic()
            full_cycle = started >= next_full_cycle
            event = self._pending_updates.pop(asset, None)
            wake.clear()
            updates = {asset: event} if event is not None else {}
            if event is not None:
                self._last_market_event[asset] = event.stamp
            if full_cycle:
                next_full_cycle = started + config.POLL_SECONDS
            try:
                cycle_wall, cycle_mono = time.time(), time.monotonic()
                await self.step(cycle_wall, updates=updates, full_cycle=full_cycle,
                                cycle_started=cycle_mono, only_asset=asset)
            except asyncio.CancelledError:
                raise
            except sqlite3.Error as exc:
                log.exception("Ошибка хранилища PAPER: %s", asset)
                self.rt.blocked = "SQLite: входы остановлены до восстановления базы"
                self.rt.last_error, self.rt.last_error_ts = str(exc), time.time()
                if time.time() - self._last_alert > 300:
                    self._last_alert = time.time()
                    self._entry_messages.put_nowait(("⚠️ " + self.rt.blocked, None))
            except Exception as exc:
                log.exception("Ошибка PAPER-цикла: %s", asset)
                self.rt.last_error = f"{asset}: {type(exc).__name__}: {exc}"
                self.rt.last_error_ts = time.time()
            self.latency.observe(asset, "lane_cycle", (time.monotonic()-started)*1000)
            interval = self.event_interval(time.time(), asset)
            await asyncio.sleep(max(0, interval - (time.monotonic() - started)))
            try:
                async with asyncio.timeout(max(0, next_full_cycle - time.monotonic())):
                    await wake.wait()
            except TimeoutError:
                pass

    async def send_entry_messages(self):
        while True:
            text, url = await self._entry_messages.get()
            try:
                await self.notifier.notify(text, url)
            except Exception:
                log.exception("Ошибка уведомления об открытии")

    async def run_reports(self):
        while True:
            try:
                now = time.time()
                await self.settle(now, self.settings.all(), background=True)
                await self.daily_summary(now)
            except Exception:
                log.exception("Ошибка очереди отчётов")
            await asyncio.sleep(2)

    async def run_fast_settlement(self):
        """Check user-visible open PAPER trades independently from historical work."""
        while True:
            try:
                await self.check_open_trades(time.time())
            except Exception:
                log.exception("Ошибка приоритетного расчёта сделок")
            await asyncio.sleep(0.5)

    async def check_open_trades(self, now):
        trades = self.db.open_trades()
        current = {t["id"] for t in trades}
        self._fast_next_check = {k: v for k, v in self._fast_next_check.items() if k in current}
        due = [t for t in trades if t["end_ts"] <= now and self._fast_next_check.get(t["id"], 0) <= now]
        if not due:
            return
        cfg = self.settings.all()

        async def check(t):
            age = now - t["end_ts"]
            self._fast_next_check[t["id"]] = now + (2 if age < 120 else 5 if age < 600 else 10)
            try:
                async with asyncio.timeout(3):
                    win = await self.md.resolve(t["slug"])
            except Exception as exc:
                log.debug("Приоритетный расчёт: %s (%s)", t["slug"], type(exc).__name__)
                return
            checked_at = max(now, time.time())
            if win:
                known=math.ceil(checked_at)
                self.db.finalize_market_log(t["slug"],t["end_ts"],known,win)
                self.db.settle_comparison(t["slug"],win,known)
                self.db.settle_probes(t["slug"],1 if win.lower()=="up" else 0)
                await self._close(t, win, checked_at, cfg)
            elif checked_at > t["end_ts"] + VOID_AFTER:
                if self.db.void_trade(t["id"], int(checked_at)):
                    self._entry_messages.put_nowait((
                        f"⚪ Сделка #{t['id']} аннулирована: официальный итог недоступен больше часа. "
                        f"Виртуальная ставка ${t['stake']:.2f} возвращена.", t["url"]))

        await asyncio.gather(*(check(t) for t in due))

    async def run_trade_outbox(self):
        """Wake at durable closure; recover pending reports after a restart."""
        while True:
            self._report_ready.clear()
            try:
                count = await self.flush_trade_reports(time.time())
                if count == 5:
                    continue
            except Exception:
                log.exception("Ошибка доставки результата сделки")
            timeout = max(0.1, self._reports_retry_at - time.time()) if self._reports_retry_at > time.time() else 2
            try:
                async with asyncio.timeout(timeout):
                    await self._report_ready.wait()
            except TimeoutError:
                pass

    async def step(self, now: float, *, updates=None, full_cycle=True, cycle_started=None, only_asset=None):
        cfg = self.settings.all()
        self.rt.last_cycle = now
        if full_cycle and not self._fast_mode:
            await self.settle(now, cfg)
            await self.flush_trade_reports(now)
            await self.daily_summary(now)
        assets = cfg["assets"].split(",")
        if only_asset is None:
            self._active_assets = frozenset(assets)
        else:
            if only_asset not in assets:
                return
            assets = [only_asset]
        if not full_cycle:
            assets = [asset for asset in assets if asset in updates]
        epoch, errors = window_epoch(now), []
        if epoch != self._probe_epoch:
            self._probe_epoch = epoch
            self._saved_probes.clear()
        if epoch != self._comparison_epoch:
            self._comparison_epoch = epoch
            self._comparison_entered.clear()
        self.rt.blocked = ""
        attempted = False
        async def analyze(asset):
            nonlocal attempted
            event = (updates or {}).get(asset)
            # Float is accepted for offline deterministic Engine.step callers.
            received = event.stamp if isinstance(event, PendingUpdate) else event
            dispatch = time.monotonic()
            if isinstance(event, PendingUpdate):
                self.latency.observe(asset, "queue_first", (dispatch-event.first_at)*1000)
                self.latency.observe(asset, "queue_first_"+event.first_source, (dispatch-event.first_at)*1000)
                self.latency.observe(asset, "queue_latest", (dispatch-event.latest_at)*1000)
                if asset in ("BTC", "ETH") and ENTRY_WINDOW_START <= now-epoch < ENTRY_WINDOW_END:
                    self.latency.observe(asset, "queue_first_entry_window", (dispatch-event.first_at)*1000)
                    self.latency.observe(asset, "queue_latest_entry_window", (dispatch-event.latest_at)*1000)
            if self._fast_mode and received is None and dispatch - self._last_market_event.get(asset, -100) < 2:
                return
            actual_now = now if cycle_started is None else now+max(0., dispatch-cycle_started)
            if cycle_started is not None:
                self.latency.observe(asset, "cycle_dispatch", max(0.,dispatch-cycle_started)*1000)
                if window_epoch(actual_now) != epoch:
                    self.rt.skip[asset] = "окно сменилось до начала обработки"
                    return
            attempted = True
            previous = self._entry_candidates.pop(asset, None)
            comparison_previous = self._comparison_candidates.pop(asset, None)
            try:
                async with asyncio.timeout(max(5, config.POLL_SECONDS)):
                    await self.process_asset(asset, epoch, actual_now, cfg, previous, comparison_previous, received)
            except TimeoutError:
                errors.append(f"{asset}: превышено время ожидания данных")
                self.rt.skip[asset] = "данные пришли поздно для входа"
            except sqlite3.Error:
                raise
            except Exception as e:  # noqa: BLE001
                errors.append(f"{asset}: {type(e).__name__}: {e}")
                self.rt.snap[asset] = "⚠️ ошибка данных"

        tasks = [asyncio.create_task(analyze(asset)) for asset in assets]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        if only_asset is not None:
            # Use completion time, not the timestamp before possibly slow I/O.
            checked_at = time.time()
            if errors:
                self._lane_errors[only_asset] = (checked_at, errors[0])
                self.rt.last_error, self.rt.last_error_ts = errors[0][:300], checked_at
            elif attempted:
                self._lane_errors.pop(only_asset, None)
            failed = [self._lane_errors.get(a) for a in self._active_assets or ()]
            if failed and all(x is not None and 0 <= checked_at-x[0] <= max(15, 3*config.POLL_SECONDS)
                              for x in failed):
                self.rt.last_error = "; ".join(x[1] for x in failed)[:300]
                self.rt.last_error_ts = checked_at
                self._err_since = self._err_since or checked_at
                if checked_at-self._err_since > 180 and checked_at-self._last_alert > 1800:
                    self._last_alert = checked_at
                    self._entry_messages.put_nowait(("⚠️ <b>Нет данных больше 3 минут</b>\n" +
                                                    html.escape(self.rt.last_error), None))
            else:
                self._err_since = 0.0
            return
        if full_cycle and errors and len(errors) == len(assets):
            self.rt.last_error, self.rt.last_error_ts = "; ".join(errors)[:300], now
            self._err_since = self._err_since or now
            if now - self._err_since > 180 and now - self._last_alert > 1800:
                self._last_alert = now
                await self.notifier.notify("⚠️ <b>Нет данных больше 3 минут</b>\n" + html.escape(self.rt.last_error))
        elif full_cycle:
            self._err_since = 0.0

    # ---------- обработка рынка ----------
    async def process_asset(self, asset, epoch, now, cfg, previous_candidate=None, comparison_previous=None, received=None):
        self.rt.skip.pop(asset, None)
        started = time.monotonic()
        if received is not None:
            self.latency.observe(asset, "queue", (started - received) * 1000)
        slug = slug_for(asset, epoch)
        meta = await self.latency.measure(asset, "market_meta", self.md.event, slug)
        if not meta or meta["closed"]:
            self.rt.snap[asset] = "рынок текущего окна не найден"
            return
        if meta.get("tradable") is False:
            self.rt.snap[asset] = "рынок ещё не принимает заявки"
            return
        labels = [o.lower() for o in meta["outcomes"]]
        if "up" not in labels:
            self.rt.snap[asset] = "не удалось определить исход Up"
            return
        ui = labels.index("up")
        di = 1 - ui
        elapsed, left = now - epoch, epoch + config.WINDOW_SECONDS - now
        if left <= 1:
            return
        up_tok, dn_tok = meta["tokens"][ui], meta["tokens"][di]
        book_seen = getattr(self.md, "book_seen_ms", lambda _token: None)
        bid_reader = getattr(self.md, "book_bids_snapshot", None)
        async def capture_book(metric, token):
            asks = await self.latency.measure(asset, metric, self.md.book_asks, token)
            # No await between returning levels and capturing their metadata.
            # A different source/task can refresh the token while gather waits.
            return asks, book_seen(token), bid_reader(token) if bid_reader is not None else None
        kl, up_frame, dn_frame = await asyncio.gather(
            self.latency.measure_spot(asset, self.feed.klines),
            capture_book("book_up", up_tok),
            capture_book("book_down", dn_tok),
        )
        up_asks, up_seen, up_bid = up_frame
        dn_asks, dn_seen, down_bid = dn_frame
        data_age = time.monotonic() - started
        self.latency.observe(asset, "data", data_age * 1000)
        elapsed += data_age
        left -= data_age
        if data_age > max(5, config.POLL_SECONDS) or left <= 0:
            self.rt.skip[asset] = "данные пришли поздно для входа"
            return
        if not kl or not -5 <= now + data_age - kl[-1]["t"] <= 120:
            self.rt.skip[asset] = "нет свежей спот-цены"
            return
        cfg = {**cfg, "fee_schedule": meta.get("fee_schedule")}
        oracle = None
        if self.chainlink and meta.get("chainlink"):
            oracle_started = time.monotonic()
            oracle = self.chainlink.prices(asset, epoch, now + data_age)
            self.latency.observe(asset, "oracle_cache", (time.monotonic() - oracle_started) * 1000)
        current_spot = getattr(self.feed, "has_current_spot", None)
        if not oracle and current_spot and not current_spot(kl, now+data_age):
            self.rt.skip[asset] = "нет текущей минутной свечи Binance/спот"
            return
        op, price = oracle or (window_open(kl, epoch), kl[-1]["c"])
        sigma = sigma_per_sec(kl)
        if op is None or sigma is None or not all(0 < x < math.inf for x in (op,price,sigma)):
            self.rt.snap[asset] = "нет цены открытия окна / мало истории"
            return
        up_ask = up_asks[0][0] if up_asks else None
        dn_ask = dn_asks[0][0] if dn_asks else None
        p_up = self.strategy.prob_up(op, price, sigma, left, cfg["model_confidence"])
        if not math.isfinite(p_up) or not 0 <= p_up <= 1:
            self.rt.skip[asset] = "некорректная вероятность модели"
            return
        regime = classify([k["c"] for k in kl])
        move = (price / op - 1) * 100
        self.rt.snap[asset] = (f"Δ{move:+.3f}% · p(Up) {p_up:.0%} · Up {up_ask or '—'} / Down {dn_ask or '—'} "
                               f"· {left:.0f}с · {REGIME_RU.get(regime, regime)}"
                               f" · {'Chainlink' if oracle else kl[-1].get('source', 'спот REST')}"
                               f" · комиссия {'Gamma' if cfg['fee_schedule'] is not None else 'неизвестна: новые входы запрещены'}")

        snap = Snapshot(asset, slug, p_up, elapsed, left, regime, meta["outcomes"][ui], up_tok, up_ask,
                        meta["outcomes"][di], dn_tok, dn_ask)
        fingerprint = (op, price, tuple(up_asks), tuple(dn_asks)) if self._fast_mode else None
        blocked = not oracle and abs(move) * 100 < cfg["spot_deadband_bps"]
        details = {"open_price": op, "spot": price, "sigma": sigma,
                   "source": "Chainlink" if oracle else kl[-1].get("source", "spot REST"),
                   "up_asks": up_asks, "down_asks": dn_asks, "acquisition_ms": round(data_age * 1000),
                   "book_seen_ms": {"up": up_seen, "down": dn_seen},
                   "event_ms": None if received is None else round((time.monotonic() - received) * 1000)}
        if up_bid is not None or down_bid is not None:
            details["bid_snapshot"]={"up":up_bid,"down":down_bid}
        observed = now + (time.monotonic() - started)
        if window_epoch(observed) != epoch:
            self.rt.skip[asset] = "окно сменилось до наблюдения"
            return
        if not oracle and current_spot and not current_spot(kl, observed):
            self.rt.skip[asset] = "нет текущей минутной свечи Binance/спот"
            return
        pair_reader = getattr(self.md,"book_pair_fresh",None)
        book_pair_ok = pair_reader((up_seen,dn_seen),observed) if pair_reader else True
        if (asset in ("BTC", "ETH") and 70 <= observed-epoch < 95
                and meta.get("resolution_source") == f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"):
            reader = getattr(self.md, "reference_opening", None)
            gamma = reader(asset, epoch, observed) if reader else None
            twap = self.twap5.research_snapshot(asset, epoch, observed) if self.twap5 else {}
            # Only data known at sampling time. Do not mix the official TWAP
            # with Binance features or replace the frozen PAPER candidate rules.
            details["reference5"] = {"gamma_opening": gamma,
                                     "twap_opening": twap.get("opening"),
                                     "twap_decision": twap.get("decision")}
        # Optional input snapshot at the causal observation time. No await,
        # no strategy gate, no extra DB write/table and no official outcome use.
        if self.kraken_shadow is not None and asset == "BTC" and 75 <= observed-epoch < 92:
            try:
                v = self.kraken_shadow.snapshot(observed)
                details["kraken_shadow"] = {key: v.get(key) for key in (
                    "source", "status", "observed_at", "source_timestamp", "received_at",
                    "coverage_seconds", "latest_spot_usd", "proxy_twap60_usd", "proxy_only")}
            except Exception:
                log.exception("Kraken PAPER shadow snapshot unavailable")
        if self.kraken_bbo is not None and asset == "BTC" and 75 <= observed-epoch < 92:
            try:
                v = self.kraken_bbo.snapshot(observed)
                details["kraken_bbo"] = {key: v.get(key) for key in (
                    "source", "price_kind", "status", "observed_at", "source_timestamp",
                    "received_at", "coverage_seconds", "latest_spot_usd",
                    "proxy_twap60_usd", "proxy_only", "state_coverage_s", "state_twap60_usd", "state_method")}
            except Exception:
                log.exception("Kraken BBO PAPER shadow snapshot unavailable")
        # Only the existing sparse sample, no extra write or network request.
        # Calculate before any await so observation never consumes a future tick.
        if (proxy_chart5.enrolled(epoch, asset) and 75 <= observed-epoch < 92
                and (slug,int((observed-epoch)//5)) not in self._timing.samples
                and meta.get("resolution_source") == f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"):
            proxy = getattr(getattr(self.feed,"stream",None),"proxy60",None)
            if proxy is not None:
                try:
                    details["binance_proxy60"] = proxy.snapshot(asset,epoch,observed)
                    kline = getattr(self.feed.stream,"kline60",None)
                    if kline is not None:
                        try:
                            details["binance_proxy60"]["kline1s"] = kline.snapshot(asset,epoch,observed)
                        except Exception:
                            kline.reject(asset,"snapshot_error")
                            log.exception("Binance Kline60 snapshot failed: %s",asset)
                except Exception:
                    proxy.reject(asset,"snapshot_error")
                    log.exception("Binance Proxy60 snapshot failed: %s",asset)
        if (asset in ("BTC", "ETH") and 75 <= observed-epoch < 80
                and (slug,15) not in self._timing.samples):
            flow = getattr(getattr(self.feed,"stream",None),"market_flow5",None)
            if flow is not None:
                try:
                    details["market_flow5"] = flow.snapshot(asset, observed)
                except Exception:
                    log.exception("PAPER flow observation failed: %s", asset)
        # Bounded forward-only slots, captured before any await. The existing
        # entry logic and journal are not gated by this observational experiment.
        smart_slot=smart_payload=None
        if (hasattr(self.db,"log_smart5") and smart_window5.observation_enrolled(epoch,asset)
                and meta.get("resolution_source")==f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
                and getattr(self.feed,"uses_binance",lambda _:False)(asset)):
            smart_slot=self._smart5.due(slug,asset,epoch,observed)
            if smart_slot is not None:
                try:
                    legacy={"up_asks":up_asks[:10],"down_asks":dn_asks[:10],
                            "book_seen_ms":{"up":up_seen,"down":dn_seen},
                            "bid_snapshot":{"up":up_bid,"down":down_bid}}
                    reader=getattr(self.md,"verified_smart_book",None)
                    verified=reader(asset,up_tok,dn_tok,observed) if reader else None
                    smart_payload={"v":1,"legacy":legacy,"verified":verified,"fee":cfg["fee_schedule"],
                                   "features":self._smart5.feature_for(slug,epoch,kl),
                                   "probabilities":{"point":p_up,"twap_proxy":None,"book_mid":None}}
                    stream=getattr(self.feed,"stream",None)
                    kline=getattr(stream,"kline60",None)
                    if kline is not None:
                        k=kline.snapshot(asset,epoch,observed)
                        if (k.get("status") in ("ok","neutral") and k["opening"].get("coverage")==60
                                and k.get("decision",{}).get("coverage")==60):
                            smart_payload["probabilities"]["twap_proxy"]=smart_window5.p_twap_proxy(
                                kl[-1]["c"],k["opening"]["price"],sigma,epoch+300-observed)
                    f=smart_window5.select_frame(smart_payload,int(observed*1000),0,True)
                    if f is not None:
                        up_mid=(f["up"][0][0][0]+f["up"][1][0][0])/2
                        dn_mid=(f["down"][0][0][0]+f["down"][1][0][0])/2
                        smart_payload["probabilities"]["book_mid"]=up_mid/(up_mid+dn_mid)
                    flow=getattr(stream,"market_flow5",None)
                    if flow is not None and hasattr(flow,"snapshot_contiguous"):
                        smart_payload["flow2"]=flow.snapshot_contiguous(asset,observed)
                except Exception:
                    log.exception("Smart Window PAPER observation failed: %s",asset)
                    smart_payload=None
        # Commit eligible PAPER entries before the research-only writes.
        if not blocked and book_pair_ok:
            await self.try_paper_entry(meta, snap, op, epoch, observed, cfg, previous_candidate,
                                       fingerprint, up_asks, dn_asks, received)

        if (asset in ("BTC", "ETH") and 75 <= observed-epoch < 80
                and ((slug, 15) not in self._timing.samples or
                     ((fresh5.START <= epoch < fresh5.END or fast_chart5.enrolled(epoch, asset) or bid_quality5.enrolled(epoch, asset) or btc_fresh_reversal5.enrolled(epoch, asset) or btc_fresh_resume5.enrolled(epoch, asset) or eth_fresh_reversal5.enrolled(epoch,asset))
                      and (slug, int(observed-epoch)) not in self._timing.fresh5_samples))
                and meta.get("resolution_source") == f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
                and getattr(self.feed, "uses_binance", lambda _: False)(asset)):
            details["vol5_signal"] = vol5.signal(kl, epoch)
            if ((asset == "BTC" and (adaptive5.START <= epoch < adaptive5.END or protection_fix5.enrolled(epoch) or protected_resume5.enrolled(epoch) or btc_fresh_reversal5.enrolled(epoch,asset) or btc_fresh_resume5.enrolled(epoch,asset)))
                    or (asset == "ETH" and (eth_bounce5.START <= epoch < eth_bounce5.END or eth_fresh_reversal5.enrolled(epoch,asset)))):
                details["adaptive5_signal"] = adaptive5.features(kl, epoch)
            if (chart5.START <= epoch < chart5.END or bid_quality5.enrolled(epoch, asset)
                    or fast_chart5.enrolled(epoch, asset) or eth_chart_relax5.enrolled(epoch,asset)
                    or btc_fresh_reversal5.enrolled(epoch,asset) or btc_fresh_resume5.enrolled(epoch,asset) or eth_fresh_reversal5.enrolled(epoch,asset) or paired_chart5.enrolled(epoch,asset) or proxy_chart5.enrolled(epoch,asset)):
                details["chart5_signal"] = chart5.features(kl, epoch)

        if asset == "ETH" and self.eth_flow is not None:
            details["binance_flow"] = self.eth_flow.snapshot(observed)
            impulse = getattr(self.feed, "btc_impulse", None)
            if details["binance_flow"] is not None and impulse is not None:
                details["btc_impulse_bps"] = impulse(observed)

        for b in reversed(PROBE_BUCKETS):
            if b <= elapsed < b + 40:
                key = (slug, b)
                if key not in self._saved_probes:
                    self.db.record_probe({"slug": slug, "asset": asset, "bucket": b, "ts": int(observed),
                                          "end_ts": epoch + config.WINDOW_SECONDS, "p_up": p_up,
                                          "up_ask": up_ask, "down_ask": dn_ask})
                    self._saved_probes.add(key)
                break

        self._timing.observe(snap, cfg, {up_tok: up_asks, dn_tok: dn_asks}, epoch, observed,
                             (op, price, tuple(up_asks), tuple(dn_asks)), blocked, details,
                             execution_ready=book_pair_ok)
        if smart_slot is not None and smart_payload is not None:
            try:
                self._smart5.record(self.db,slug,asset,epoch,smart_slot,observed,smart_payload)
            except Exception:
                # A research failure must not stop or change existing PAPER rules.
                self._smart5.seen.add((slug,smart_slot))
                log.exception("Smart Window PAPER journal failed: %s",asset)
        if self.eth_fast is not None and asset == "ETH":
            try:
                self.eth_fast.observe(snap, cfg, epoch + config.WINDOW_SECONDS, observed, blocked, details)
            except Exception:
                log.exception("Ошибка наблюдения ETH PAPER")
        if blocked:
            self.rt.skip[asset] = "спот слишком близок к открытию окна"
            return
        if not book_pair_ok:
            self.rt.skip[asset] = "стаканы: отсутствуют или устарели к моменту оценки"
            return
        groq_context = None
        if self.groq is not None:
            groq_context = {
                "price_source": "CHAINLINK" if oracle else "SPOT",
                "distance_from_open_bps": round(move * 100, 4),
            }
        self.compare_entry(snap, cfg, up_asks, dn_asks, epoch, observed, comparison_previous,
                           fingerprint, groq_context=groq_context)

    async def try_paper_entry(self, meta, snap, op, epoch, now, cfg, previous_candidate,
                              fingerprint, up_asks, dn_asks, received):
        asset, slug = snap.asset, snap.slug
        if self.db.state()["paused"] or self.db.has_trade(slug):
            return
        block = risk.check(self.db, cfg, now)
        if block:
            self.rt.blocked = block
            return
        model_started = time.monotonic()
        dec = self.strategy.evaluate(snap, cfg)
        self.latency.observe(asset, "model", (time.monotonic() - model_started) * 1000)
        if received is not None:
            self.rt.signal_ms[asset] = round((time.monotonic() - received) * 1000)
        if dec.action != "BUY":
            self.rt.skip[asset] = dec.reason
            return
        asks = up_asks if dec.token == snap.up_token else dn_asks
        await self.open_paper(meta, asset, dec, asks, op, epoch, now, cfg, previous_candidate, fingerprint,
                              received=received)

    def compare_entry(self, snap, cfg, up_asks, dn_asks, epoch, now, previous_candidate, fingerprint=None, *, groq_context=None):
        if not valid_fee_schedule(cfg.get("fee_schedule")):
            return  # Do not silently substitute a configured percentage for an unknown venue tariff.
        for variant, options in (("baseline", {**cfg, "min_model_probability": 0.0}), ("filtered", cfg)):
            key = (snap.slug, variant)
            if key in self._comparison_entered:
                continue
            decision = self.strategy.evaluate(snap, options)
            if decision.action != "BUY":
                continue
            asks = up_asks if decision.token == snap.up_token else dn_asks
            fill = simulate_buy(asks, 10.0, cfg["fee_pct"], cfg["slippage"], cfg.get("fee_schedule"),
                                band=(cfg["min_price"], cfg["max_price"]))
            if not fill or fill["entry"] > cfg["max_price"] or decision.p - fill["break_even"] < decision.need:
                continue
            if variant == "filtered" and not self.confirmed(previous_candidate, snap.slug, decision.token, now, fingerprint):
                self._comparison_candidates[snap.asset] = (snap.slug, decision.token, now, fingerprint)
                continue
            end = epoch + config.WINDOW_SECONDS
            added = self.db.record_comparison(snap.slug, variant, snap.asset, end,
                                             decision.side, fill["shares"], 10.0, forward=(now, decision, asks, cfg) if variant == "filtered" else None)
            self._comparison_entered.add(key)
            if variant == "filtered" and added and groq_context is not None:
                seen = getattr(self.md, "book_seen_ms", lambda _token: None)(decision.token)
                age = round(time.time() * 1000 - seen) if seen is not None else None
                self.groq.observe({
                    **groq_context, "market_id": snap.slug, "asset": snap.asset,
                    "candidate_side": "UP" if decision.token == snap.up_token else "DOWN",
                    "seconds_left": round(snap.left, 3), "volatility_regime": snap.regime,
                    "quote_age_ms": age, "market_fee_known": cfg.get("fee_schedule") is not None,
                    "p_model": decision.p, "break_even": fill["break_even"], "depth_ok": True,
                    "edge_after_costs": decision.p - fill["break_even"],
                    "expected_roi_model": decision.p / fill["break_even"] - 1,
                    "simulated_entry": fill["entry"], "simulated_fee_usd": fill["fee"],
                    "simulated_stake_usd": 10.0, "slippage": cfg["slippage"],
                    "thresholds": {"min_probability": cfg["min_model_probability"],
                                   "min_edge": decision.need, "min_seconds_left": cfg["min_seconds_left"]},
                }, end, local={"token": decision.token, "stake": 10.0, "entry": fill["entry"],
                               "fee_schedule": cfg.get("fee_schedule"), "slippage": cfg["slippage"],
                               "min_price": cfg["min_price"], "max_price": cfg["max_price"]})

    @staticmethod
    def confirmed(previous, slug, token, now, fingerprint=None, *, entry_confirm=1):
        if entry_confirm == 0:
            return True
        return (previous is not None and previous[:2] == (slug, token)
                and 0 < now - previous[2] <= max(15, 3 * config.POLL_SECONDS)
                and (fingerprint is None or previous[3] != fingerprint))

    async def open_paper(self, meta, asset, dec, asks, open_price, epoch, now, cfg, previous_candidate=None, fingerprint=None, *,
                         received=None):
        if not valid_fee_schedule(cfg.get("fee_schedule")):
            self.rt.skip[asset] = "официальная комиссия не подтверждена"
            return
        balance = self.db.state()["balance"]
        stake = balance * cfg["stake_percent"] / 100.0
        if stake < cfg["min_stake_usd"] or stake > balance:
            self.rt.skip[asset] = f"ставка ${stake:.2f} ниже минимума ${cfg['min_stake_usd']:.2f}"
            return
        sim = simulate_buy(asks, stake, cfg["fee_pct"], cfg["slippage"], cfg.get("fee_schedule"),
                           band=(cfg.get("min_price", .20), cfg["max_price"]))
        if not sim:
            self.rt.skip[asset] = "не хватает глубины в пределах лимита 20–70¢ с расходами"
            return
        if sim["entry"] > cfg["max_price"]:
            self.rt.skip[asset] = f"цена исполнения {sim['entry']:.3f} выше лимита {cfg['max_price']:.3f}"
            return
        real_edge = dec.p - sim["break_even"]
        if real_edge < dec.need:
            self.rt.skip[asset] = f"после симуляции исполнения edge {real_edge:+.1%} < {dec.need:.1%}"
            return
        if not self.confirmed(previous_candidate, meta["slug"], dec.token, now, fingerprint,
                              entry_confirm=cfg.get("entry_confirm", 1)):
            self._entry_candidates[asset] = (meta["slug"], dec.token, now, fingerprint)
            self.rt.skip[asset] = "ждём повторного подтверждения входа"
            return
        block = risk.check(self.db, cfg, now, next_stake=stake)
        if block:
            self.rt.blocked = block
            self.rt.skip[asset] = block
            return
        self.rt.skip.pop(asset, None)
        signal_at = time.monotonic()
        tid = self.db.open_trade({
            "slug": meta["slug"], "url": meta["url"], "asset": asset, "side": dec.side, "token": dec.token,
            "entry": sim["entry"], "shares": sim["shares"], "stake": stake, "fee": sim["fee"],
            "p_model": dec.p, "edge": real_edge, "regime": dec.regime, "open_price": open_price,
            "opened_ts": int(now), "end_ts": epoch + config.WINDOW_SECONDS}, max_open=cfg["max_open_trades"])
        self.latency.observe(asset, "db", (time.monotonic() - signal_at) * 1000)
        if not tid:
            return
        if received is not None:
            self.latency.observe(asset, "event_entry", (time.monotonic() - received) * 1000)
        if self._fast_mode:
            self.latency.capture({"id": tid, "asset": asset, "entry": sim["entry"]},
                                 signal_at, dec.token, dec, cfg, stake)
        message = (
            f"🟢 <b>Сделка #{tid} · PAPER</b>\n{asset} · {dec.side} (до {_local(epoch + config.WINDOW_SECONDS)})\n"
            f"Вход: {sim['entry']:.3f} · Ставка: ${stake:.2f} ({cfg['stake_percent']:g}%) · Комиссия: ${sim['fee']:.3f}\n"
            f"Модель: {dec.p:.0%} · Edge: {real_edge:+.1%} · Режим: {REGIME_RU.get(dec.regime, dec.regime)}"
        )
        if self._fast_mode:
            self._entry_messages.put_nowait((message, meta["url"]))
        else:
            await self.notifier.notify(message, meta["url"])

    # ---------- расчёт ----------
    async def settle(self, now: float, cfg: dict, *, background=False):
        pending = {}
        open_pending = set()
        active_trades = self.db.open_trades()
        for t in active_trades:
            if not background and t["end_ts"] <= now - 5:
                pending[t["slug"]] = t["end_ts"]
                open_pending.add(t["slug"])
        for slug, end in self.db.pending_probe_slugs(int(now) - 20, VOID_AFTER):
            pending.setdefault(slug, end)
        for slug, end in self.db.pending_comparison(int(now) - 5, VOID_AFTER):
            pending.setdefault(slug, end)
        for slug, end in self.db.pending_market_logs(int(now) - (5 if background else 20), 86400):
            pending.setdefault(slug, end)
        if now >= self._next_log_cleanup:
            self.db.prune_market_log(int(now) - RETENTION_SECONDS,
                                     eth_cutoff=int(now) - config.ETH_TRAIN_SECONDS)
            self._next_log_cleanup = now + 3600
        self.db.expire_probes(int(now) - VOID_AFTER)
        if background:
            for trade in active_trades:
                pending.pop(trade["slug"], None)
        due=[]
        for slug,end in sorted(pending.items(),key=lambda kv:(kv[0] not in open_pending,-kv[1])):
            if len(due)>=8:break
            if self._next_check.get(slug,0)>now:continue
            self._next_check[slug]=now+10
            due.append((slug,end))

        async def resolve_one(slug,end):
            try:
                if background:
                    async with asyncio.timeout(3):
                        win=await self.md.resolve(slug)
                else:
                    win=await self.md.resolve(slug)
            except Exception as e:
                log.warning("resolve %s: %s",slug,e)
                return
            if win:
                # All paths use actual response receipt, never the loop start.
                checked_at = max(now, time.time())
                known = math.ceil(checked_at)
                self.db.finalize_market_log(slug,end,known,win)
                self.db.settle_comparison(slug,win,known)
                self.db.settle_probes(slug,1 if win.lower()=="up" else 0)
                if not background:
                    for t in [t for t in active_trades if t["slug"]==slug]:
                        await self._close(t,win,checked_at,cfg)
                self._next_check.pop(slug,None)
            elif not background and now>end+VOID_AFTER:
                for t in [t for t in self.db.open_trades() if t["slug"]==slug]:
                    if self.db.void_trade(t["id"],int(now)):
                        await self.notifier.notify(f"⚪ Сделка #{t['id']} аннулирована (рынок не разрешился за час), виртуальная ставка ${t['stake']:.2f} возвращена.")
        if background:
            # At most two in flight, same maximum eight attempts per pass.
            # One slow request no longer blocks the other current market.
            sem=asyncio.Semaphore(2)
            async def bounded(slug,end):
                async with sem:
                    await resolve_one(slug,end)
            await asyncio.gather(*(bounded(slug,end) for slug,end in due))
        else:
            for slug,end in due:
                await resolve_one(slug,end)
        if len(self._next_check) > 500:
            self._next_check = {k: v for k, v in self._next_check.items() if v > now}

    async def _close(self, t, win, now, cfg):
        won = t["side"].lower() == win.lower()
        if not self.db.close_trade(t["id"], win, won, int(now), queue_report=True):
            return
        if self._fast_mode:
            self._report_confirmed_at[t["id"]] = now
        self.latency.observe(t["asset"], "result", (now - t["end_ts"]) * 1000)
        self._report_ready.set()
        warning = None
        if now >= loss_guard5.START:
            daily = risk.main_loss_guard(self.db, now)
            if daily.triggered_at == int(now)*1000:
                warning = "⏸ <b>Дневная защитная пауза:</b> 5 убыточных закрытий подряд. Новые PAPER-входы до завтра остановлены."
        # Default five-loss protection now clears next local day. Preserve any
        # separately configured legacy loss-streak threshold and manual pause.
        if (now < loss_guard5.START or cfg['max_loss_streak'] != 5) and risk.loss_streak_hit(self.db, cfg):
            self.db.pause(True)
            warning = (f"⏸ <b>Авто-пауза:</b> {cfg['max_loss_streak']} убытков подряд. "
                       "Проверьте /calibration и настройки, затем /resume.")
        if warning:
            if self._fast_mode:
                self._entry_messages.put_nowait((warning, None))
            else:
                await self.notifier.notify(warning)

    async def flush_trade_reports(self, now):
        if now < self._reports_retry_at:
            return 0
        count = 0
        for t in self.db.pending_trade_reports():
            win, pnl, bal = t["outcome"], t["pnl"], t["report_balance"]
            won = t["side"].casefold() == win.casefold()
            try:
                photo = await asyncio.to_thread(render_trade_card, t, win, pnl, bal)
            except Exception:
                log.exception("Не удалось сформировать карточку сделки #%s", t["id"])
                photo = None
            sent = await self.notifier.notify(
                f"{'✅' if won else '❌'} <b>Сделка №{t['id']} · симуляция · {'ПРИБЫЛЬ' if won else 'УБЫТОК'}</b>\n"
                f"{t['asset']} · {html.escape(outcome_ru(t['side']))} → итог Polymarket: {html.escape(outcome_ru(win))}\n"
                f"Вход: {t['entry']:.3f} · Ставка: ${t['stake']:.2f}\n"
                f"Результат: <b>${pnl:+.2f}</b> · Баланс: ${bal:.2f}",
                t["url"], photo=photo,
            )
            if not sent:
                self._reports_retry_at = (time.time() if self._fast_mode else now) + self._report_retry_delay
                self._report_retry_delay = min(30, self._report_retry_delay * 2)
                return count
            confirmed_at = self._report_confirmed_at.pop(t["id"], None)
            if confirmed_at is not None:
                self.latency.observe(t["asset"], "telegram", (time.time() - confirmed_at) * 1000)
            self.db.mark_trade_report_sent(t["id"])
            self._report_retry_delay = 2
            self._reports_retry_at = 0
            count += 1
        return count

    async def daily_summary(self, now: float):
        if now < self._summary_retry_at:
            return
        today = (int(now) + config.DAY_UTC_OFFSET * 3600) // 86400
        stored = self.db.get_setting("_summary_day")
        if stored is None:
            self.db.put_setting("_summary_day", today)
            return
        if int(stored) >= today:
            return
        b = today * 86400 - config.DAY_UTC_OFFSET * 3600
        a = b - 86400
        s = self.db.range_stats(a, b)
        rows = self.db.comparison_rows(a, b)
        lines = [f"📅 <b>Итоги дня · PAPER</b>\nСделок: {s['n']} · Побед: {s['wins']} · "
                 f"P/L: ${s['pnl']:+.2f}\nEquity: ${self.db.equity():.2f}"]
        lines.append(comparison_report(rows))
        if await self.notifier.notify("\n\n".join(lines)):
            self.db.put_setting("_summary_day", today)
        else:
            self._summary_retry_at = now + 60
