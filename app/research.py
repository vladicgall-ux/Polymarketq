"""Observational market log and isolated PAPER timing experiment."""
from __future__ import annotations

import json

from .config import WINDOW_SECONDS
from .execution import simulate_buy, valid_fee_schedule

SAMPLE_SECONDS = 5
RETENTION_SECONDS = 14 * 86400
SHADOW_STAKE = 10.0


def pack_snapshot(*, open_price, spot, sigma, source, up_asks, down_asks, cfg,
                  elapsed, acquisition_ms, event_ms, blocked, book_seen_ms=None, binance_flow=None, btc_impulse_bps=None, regime=None, vol5_signal=None, adaptive5_signal=None, chart5_signal=None, bid_snapshot=None, reference5=None, kraken_shadow=None, kraken_bbo=None, binance_proxy60=None, market_flow5=None):
    # Store only top ten levels per side; shadow fills still use the full book.
    payload = {
        "open_price": open_price, "spot": spot, "sigma_per_sec": sigma, "source": source,
        "up_asks": up_asks[:10], "down_asks": down_asks[:10],
        "fee_schedule": cfg.get("fee_schedule"), "fallback_fee_pct": cfg["fee_pct"],
        "slippage": cfg["slippage"], "elapsed": elapsed, "acquisition_ms": acquisition_ms,
        "event_ms": event_ms, "spot_guard": blocked, "book_seen_ms": book_seen_ms,
    }
    if bid_snapshot is not None:
        payload["bid_snapshot"] = bid_snapshot
    if reference5 is not None:
        payload["reference5"] = reference5
    if kraken_shadow is not None:
        payload["kraken_shadow"] = kraken_shadow
    if kraken_bbo is not None:
        payload["kraken_bbo"] = kraken_bbo
    if binance_proxy60 is not None:
        payload["binance_proxy60"] = binance_proxy60
    if market_flow5 is not None:
        payload["market_flow5"] = market_flow5
    if vol5_signal is not None:
        payload["vol5"] = vol5_signal
    if adaptive5_signal is not None:
        payload["adaptive5"] = adaptive5_signal
    if chart5_signal is not None:
        payload["chart5"] = chart5_signal
    if regime is not None:
        payload["regime"] = regime
    if binance_flow is not None:
        payload["binance_flow"] = binance_flow
    if btc_impulse_bps is not None:
        payload["btc_impulse_bps"] = btc_impulse_bps
    return json.dumps(payload, separators=(",", ":"))


class TimingExperiment:
    def __init__(self, db, strategy, confirmed):
        self.db, self.strategy, self.confirmed = db, strategy, confirmed
        self.epoch = None
        self.recorded = set()
        self.pending = {}
        self.samples = set()
        self.fresh5_samples = set()

    def advance(self, epoch):
        if epoch != self.epoch:
            self.epoch = epoch
            self.recorded.clear()
            self.pending.clear()
            self.samples.clear()
            self.fresh5_samples.clear()

    def observe(self, snap, cfg, asks, epoch, observed, fingerprint, blocked, details, *, execution_ready=True):
        elapsed = observed - epoch
        if not 0 <= elapsed < WINDOW_SECONDS:
            return  # Defensive: never label a crossed-boundary frame as this window.
        self.advance(epoch)
        end = epoch + WINDOW_SECONDS
        bucket = int(elapsed // SAMPLE_SECONDS)
        sample = (snap.slug, bucket)
        if sample not in self.samples:
            payload = pack_snapshot(cfg=cfg, elapsed=elapsed, blocked=blocked, regime=snap.regime, **details)
            self.db.log_market(snap.slug, snap.asset, end, bucket, int(observed * 1000), snap.p_up, payload)
            self.samples.add(sample)

        # Extra bounded first-fresh-per-second journal for independent PAPER
        # comparison; original market_log snapshots remain untouched.
        from . import fresh5, vol5, fast_chart5, bid_quality5, btc_fresh_reversal5, btc_fresh_resume5, eth_fresh_reversal5
        sec = int(observed - epoch)
        fresh_key = (snap.slug, sec)
        fast = (fast_chart5.enrolled(epoch, snap.asset) or bid_quality5.enrolled(epoch, snap.asset)
                or btc_fresh_reversal5.enrolled(epoch,snap.asset) or btc_fresh_resume5.enrolled(epoch,snap.asset) or eth_fresh_reversal5.enrolled(epoch,snap.asset))
        if ((fresh5.START <= epoch < fresh5.END and snap.asset in ("BTC", "ETH") or fast)
                and 75 <= sec <= 91 and fresh_key not in self.fresh5_samples):
            payload = pack_snapshot(cfg=cfg, elapsed=observed-epoch, blocked=blocked,
                                    regime=snap.regime, **details)
            item = json.loads(payload)
            if (vol5._frame(item, int(observed*1000)) and item.get("fee_schedule")
                    and (sec >= 80 or (item.get("chart5") is not None if fast else item.get("adaptive5") is not None))):
                self.db.log_fresh5(snap.slug, snap.asset, end, sec, int(observed*1000), payload)
                self.fresh5_samples.add(fresh_key)

        for variant, seconds in (("early", min(cfg["early_entry_seconds"], cfg["min_elapsed"])),
                                 ("standard", cfg["min_elapsed"])):
            key = (snap.slug, variant)
            if key in self.recorded:
                continue
            previous = self.pending.pop(key, None)
            if blocked or not execution_ready or not valid_fee_schedule(cfg.get("fee_schedule")):
                continue
            dec = self.strategy.evaluate(snap, {**cfg, "min_elapsed": seconds})
            if dec.action != "BUY":
                continue
            fill = simulate_buy(asks[dec.token], SHADOW_STAKE, cfg["fee_pct"], cfg["slippage"],
                                cfg.get("fee_schedule"))
            if not fill or fill["entry"] > cfg["max_price"] or dec.p - fill["break_even"] < dec.need:
                continue
            if not self.confirmed(previous, snap.slug, dec.token, observed, fingerprint):
                self.pending[key] = (snap.slug, dec.token, observed, fingerprint)
                continue
            self.db.log_timing(snap.slug, variant, snap.asset, end, elapsed, seconds, dec.side, fill,
                               SHADOW_STAKE)
            self.recorded.add(key)


def timing_report(rows, total_windows, resolved_windows, samples, early, standard):
    lines = ["Сравнение времени входа · PAPER · последние 7 дней",
             f"Снимки: {samples} · рынки с итогом: {resolved_windows}/{total_windows}",
             f"Текущие пороги: от {min(early, standard)} с / от {standard} с. Ставка $10 на сигнал.",
             "Без лимитов общего портфеля; один вход на рынок в каждом варианте."]
    if early >= standard:
        lines.append("Сейчас пороги совпадают: для эксперимента задайте early_entry_seconds ниже min_elapsed.")
    for variant, label in (("early", "Ранний"), ("standard", "Обычный")):
        selected = [r for r in rows if r["variant"] == variant]
        settled = [r for r in selected if r["pnl"] is not None]
        pnl = sum(r["pnl"] for r in settled)
        staked = sum(r["stake"] for r in settled)
        wins = sum(r["won"] for r in settled)
        thresholds = ", ".join(str(x) for x in sorted({r["threshold_sec"] for r in selected}))
        extra = (f" · победы {wins} · ROI {pnl / staked:+.1%} · P/L ${pnl:+.2f} · "
                 f"средний вход {sum(r['entry_sec'] for r in settled) / len(settled):.1f} с") if staked else ""
        lines.append(f"{label}: {len(settled)} расчётных · {len(selected) - len(settled)} без итога{extra}")
        if thresholds:
            lines.append(f"  Пороги записанных входов: {thresholds} с")
    return "\n".join(lines)
