"""Read-only 15-minute sampler; has no engine, settings, or order access."""
from __future__ import annotations

import asyncio
from contextlib import closing
from datetime import datetime, timezone
import json
import logging
import math
from pathlib import Path
import sqlite3
import time

import httpx

from . import maker15
from .market_data import CLOB, GAMMA, _jl, market_fee, parse_asks

ASSETS = ("BTC", "ETH")
WINDOW = 900
CADENCE = 60
LAG_MS = 5000
MAX_LAG_MS = 12000
KEEP = 14 * 86400
DECISION_SEC = 300
BINANCE_AGG_TRADES = "https://data-api.binance.vision/api/v3/aggTrades"
IMPULSE_MINUTES = (7, 8, 9, 10)
log = logging.getLogger(__name__)


def slug_for(asset, start):
    return f"{asset.lower()}-updown-15m-{start}"


def official_threshold(event, market, start, source):
    """Use only the open market's announced threshold and matching rules."""
    description = market.get("description")
    resolution = market.get("resolutionSource") or event.get("resolutionSource")
    if (market.get("closed") is not False or not isinstance(resolution, str)
            or resolution.rstrip("/") != source or not isinstance(description, str)
            or "60-second time-weighted average price (TWAP)" not in description
            or 'at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to "Down".' not in description):
        return None
    try:
        expiry = datetime.fromisoformat(market["endDate"].replace("Z", "+00:00"))
        if expiry.tzinfo is None or expiry.timestamp() != start+WINDOW:
            return None
        raw = event["eventMetadata"]["priceToBeat"]
        value = float(raw)
        return value if not isinstance(raw, bool) and math.isfinite(value) and value > 0 else None
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError, OSError):
        return None


def metadata(events, asset, start):
    """Accept exact series and advertised Chainlink 60-second TWAP, not 5m spot."""
    slug = slug_for(asset, start)
    source = f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
    for event in events if isinstance(events, list) else ():
        if event.get("slug") != slug:
            continue
        for market in event.get("markets") or ():
            if market.get("slug") != slug:
                continue
            declared = market.get("resolutionSource") or event.get("resolutionSource") or ""
            if declared.rstrip("/") != source:
                return None
            sides = [str(x).lower() for x in _jl(market.get("outcomes"), [])]
            tokens = [str(x) for x in _jl(market.get("clobTokenIds"), [])]
            if len(sides) != 2 or len(tokens) != 2 or set(sides) != {"up", "down"} or len(set(tokens)) != 2:
                return None
            result = None
            prices = _jl(market.get("outcomePrices"), [])
            if market.get("closed") is True and len(prices) == 2:
                try:
                    values = [float(p) for p in prices]
                    if sorted(values) == [0., 1.]:
                        result = sides[values.index(1.)]
                except (TypeError, ValueError):
                    pass
            return {"tokens": dict(zip(sides, tokens)), "fee": market_fee(market),
                    "source": source, "closed": market.get("closed") is True, "winner": result,
                    "official_threshold": official_threshold(event, market, start, source)}
    return None


def compact_book(raw):
    try:
        stamp = int(raw["timestamp"])
    except (KeyError, TypeError, ValueError, OverflowError):
        stamp = None
    asks = parse_asks(raw)[:12]
    bids = sorted(parse_asks({"asks": raw.get("bids")}), reverse=True)[:12]
    return {"stamp_ms": stamp, "asks": [(p, n) for p, n in asks if math.isfinite(n)],
            "bids": [(p, n) for p, n in bids if math.isfinite(n)]}


def pair_ready(first, second, fee):
    if second is None or fee is None:
        return False
    gap = second["received_ms"] - first["received_ms"]
    if not LAG_MS <= gap <= MAX_LAG_MS:
        return False
    for side in ("up", "down"):
        for frame in (first, second):
            book = frame["books"].get(side)
            if not book or book["stamp_ms"] is None or not book["asks"]:
                return False
            age = frame["received_ms"] - book["stamp_ms"]
            if not 0 <= age <= 2000:
                return False
        if second["books"][side]["stamp_ms"] < first["received_ms"] + LAG_MS:
            return False
    return True


class Research15:
    def __init__(self, main_db, spot_tick=None, *, enabled=True, chainlink_tick=None, twap_tick=None):
        self.path = Path(main_db).with_name("research15.sqlite3")
        self.spot_tick = spot_tick
        self.binance_rest_retry_after = 0.
        self.chainlink_tick = chainlink_tick
        self.twap_tick = twap_tick
        self.enabled = enabled
        self.cache = {}
        self.errors = dict.fromkeys(ASSETS)
        self.last_cycle = None
        self.wallet = None
        self.lag_wallet = None
        self.late = None
        self.lag_prior = {}

    def connect(self):
        db = sqlite3.connect(self.path, timeout=2)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def setup(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS rest_checks (
                    stamp INTEGER NOT NULL, status TEXT NOT NULL, book_error TEXT);
                CREATE TABLE IF NOT EXISTS markets (
                    asset TEXT, start INT, source TEXT, winner TEXT, known_ts INT,
                    retry_at INT NOT NULL, PRIMARY KEY(asset, start));
                CREATE TABLE IF NOT EXISTS depth15 (
                    asset TEXT, start INT, side TEXT, cost REAL, supported INT,
                    PRIMARY KEY(asset,start),
                    FOREIGN KEY(asset,start) REFERENCES markets(asset,start) ON DELETE CASCADE);
                CREATE TABLE IF NOT EXISTS snapshots (
                    asset TEXT, start INT, minute INT, received_ms INT,
                    ready INT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY(asset, start, minute),
                    FOREIGN KEY(asset,start) REFERENCES markets(asset,start) ON DELETE CASCADE);
            """)

            if self.late:
                self.late.setup(db)

    def save(self, asset, start, minute, meta, first, second):
        ready = pair_ready(first, second, meta["fee"])
        payload = json.dumps({"fee": meta["fee"], "first": first, "after": second}, separators=(",", ":"))
        with closing(self.connect()) as db, db:
            db.execute("INSERT OR IGNORE INTO markets(asset,start,source,retry_at) VALUES (?,?,?,?)",
                       (asset, start, meta["source"], start + WINDOW))
            inserted = db.execute("""INSERT OR IGNORE INTO snapshots
                          (asset,start,minute,received_ms,ready,payload) VALUES (?,?,?,?,?,?)""",
                       (asset, start, minute, first["received_ms"], ready, payload))
            if inserted.rowcount == 1:
                maker15.remember(db,asset,start,first,second,meta["fee"])
            return inserted.rowcount == 1

    def pending(self, now):
        try:
            protected = {key for w in (self.wallet, self.lag_wallet, self.late) if w for key in w.open_markets()}
        except sqlite3.Error:
            protected = None
            log.warning("15m: ledger unavailable, deferring cleanup", exc_info=True)
        with closing(self.connect()) as db, db:
            db.execute("DELETE FROM rest_checks WHERE stamp<?", (now-KEEP,))
            if protected is not None:
                db.execute("CREATE TEMP TABLE protected(asset TEXT, start INTEGER, PRIMARY KEY(asset,start))")
                db.executemany("INSERT INTO protected VALUES (?,?)", protected)
                # Restore a missing lookup key after old versions pruned the market.
                # Only normal metadata validation may supply its actual outcome.
                for asset, start in protected:
                    if asset in ASSETS and start % WINDOW == 0:
                        source = f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
                        db.execute("INSERT OR IGNORE INTO markets(asset,start,source,retry_at) VALUES (?,?,?,?)",
                                   (asset, start, source, start+WINDOW))
                db.execute("""DELETE FROM markets WHERE start<? AND NOT EXISTS
                              (SELECT 1 FROM protected p WHERE p.asset=markets.asset AND p.start=markets.start)""",
                           (now-KEEP,))
            return db.execute("""SELECT asset,start FROM markets
                                 WHERE winner IS NULL AND retry_at<=? ORDER BY retry_at LIMIT 4""", (now,)).fetchall()

    def update_result(self, asset, start, winner, observed):
        if observed < start + WINDOW:
            return
        age = observed - start - WINDOW
        retry = 60 if age < 900 else 600 if age < 3600 else 3600
        with closing(self.connect()) as db, db:
            db.execute("""UPDATE markets SET winner=?,known_ts=?,retry_at=?
                          WHERE asset=? AND start=? AND winner IS NULL""",
                       (winner, observed if winner else None, observed+retry, asset, start))

    async def get_meta(self, client, asset, start):
        r = await client.get(f"{GAMMA}/events", params={"slug": slug_for(asset, start)})
        r.raise_for_status()
        return metadata(r.json(), asset, start)

    async def impulse_spot_backup(self, client, asset):
        """One bounded, public read. Use the exchange trade timestamp, never HTTP receipt time."""
        now = time.time()
        if now < self.binance_rest_retry_after:
            return None, "backoff"
        try:
            async with asyncio.timeout(.6):
                response = await client.get(BINANCE_AGG_TRADES, params={"symbol": asset+"USDT", "limit": 1})
            if response.status_code in (418, 429):
                try:
                    wait = float(response.headers.get("Retry-After", ""))
                except (TypeError, ValueError):
                    wait = 120 if response.status_code == 418 else 60
                if not math.isfinite(wait):
                    wait = 120
                self.binance_rest_retry_after = now + max(60., wait)
                return None, "rate_limit"
            response.raise_for_status()
            raw = response.json()[0]
            ts, price = int(raw["T"])/1000, float(raw["p"])
            if not math.isfinite(price) or price <= 0:
                return None, "invalid"
            age = time.time()-ts
            if age < 0:
                return None, "future"
            if age > 2:
                return None, "stale"
            return {"source": "Binance aggTrade", "transport": "REST", "ts": ts, "price": price}, "fresh"
        except (TimeoutError, httpx.TimeoutException):
            return None, "timeout"
        except httpx.HTTPStatusError:
            return None, "http"
        except httpx.HTTPError:
            return None, "network"
        except (ValueError, TypeError, KeyError, IndexError, OverflowError):
            return None, "invalid"

    def record_rest(self, now, status, error=None):
        try:
            with closing(self.connect()) as db, db:
                db.execute("INSERT INTO rest_checks VALUES(?,?,?)", (now, status, error))
            return True
        except sqlite3.Error:
            log.warning("15m: REST diagnostics unavailable", exc_info=True)
            return False

    async def frame(self, client, asset, meta):
        async def get(side, token):
            r = await client.get(f"{CLOB}/book", params={"token_id": token})
            r.raise_for_status()
            raw = r.json()
            if str(raw.get("asset_id")) != token:
                raise ValueError("unexpected book token")
            return side, compact_book(raw)
        books = dict(await asyncio.gather(*(get(s, t) for s, t in meta["tokens"].items())))
        now = time.time()
        tick = self.spot_tick(asset) if self.spot_tick else None
        reference = {"source": "Binance aggTrade", "ts": tick[0], "price": tick[1]} if tick and 0 <= now-tick[0] <= 2 else None
        return {"received_ms": int(now*1000), "books": books, "reference_spot": reference}

    async def sample(self, client, asset, now, *, batch=None):
        start = now // WINDOW * WINDOW
        if now >= start + WINDOW - 15:
            return
        entry = self.cache.get(asset)
        meta = entry[1] if entry and entry[0] == start else None
        if meta is None:
            meta = await self.get_meta(client, asset, start)
            if meta is None or meta["closed"]:
                self.errors[asset] = "нет открытого рынка с правилами Chainlink TWAP"
                return
            if meta["fee"] is not None:
                self.cache[asset] = (start, meta)
        lag = self.lag_wallet
        try:
            lag_active = lag and await asyncio.to_thread(lag.collecting, now)
        except sqlite3.Error:
            lag_active = False
            log.warning("15m lag: ledger unavailable", exc_info=True)
        late = self.late if self.late and self.late.enabled else None
        try:
            probe_active = (late and late.probe and 420 <= now-start < 840
                            and await asyncio.to_thread(late.probe_collecting, now))
        except sqlite3.Error:
            probe_active = False
            log.warning("Late15 TWAP: state unavailable", exc_info=True)
        try:
            timing_active = bool(late and 300 <= now-start <= 780
                                 and await asyncio.to_thread(late.timing_collecting, start))
        except sqlite3.Error:
            timing_active = False
            log.warning("Late15 timing: state unavailable", exc_info=True)
        if (lag_active or late) and (300 if timing_active else 420 if probe_active else 600) <= now-start < 840 and meta.get("official_threshold") is None:
            # The opening event cache may predate the official threshold publication.
            # Failure must not break the existing collector.
            try:
                response = await client.get(f"{GAMMA}/events/slug/{slug_for(asset,start)}")
                response.raise_for_status()
                refreshed = metadata([response.json()], asset, start)
                if (refreshed and refreshed["tokens"] == meta["tokens"]
                        and refreshed["official_threshold"] is not None):
                    meta = {**meta, "official_threshold": refreshed["official_threshold"]}
                    self.cache[asset] = (start, meta)
            except Exception:
                log.debug("15m lag: official threshold unavailable for %s", asset)
        # Fetch a reserve only for the ETH impulse experiment, before observing the book.
        # Keep it separate from reference_spot so Lag15 and the original wallet see no fallback.
        track_backup = asset == "ETH" and (now-start)//CADENCE in IMPULSE_MINUTES
        backup = None
        reserve_status = "not_needed"
        if track_backup:
            spot_now = time.time()
            tick = self.spot_tick(asset) if self.spot_tick else None
            # Leave half a second for CLOB. WS is still preferred at receipt.
            if not tick or not 0 <= spot_now-tick[0] <= 1.5:
                backup, reserve_status = await self.impulse_spot_backup(client, asset)
        attempted = reserve_status not in ("not_needed", "backoff")
        try:
            first = await self.frame(client, asset, meta)
        except Exception as exc:
            if attempted:
                await asyncio.to_thread(self.record_rest, now, reserve_status, type(exc).__name__)
            raise
        if attempted:
            first["rest_recorded"] = await asyncio.to_thread(self.record_rest, now, reserve_status)
        if not start * 1000 <= first["received_ms"] < (start + WINDOW) * 1000:
            return
        if track_backup and (first["received_ms"]//1000-start)//CADENCE in IMPULSE_MINUTES:
            first["impulse_rest_status"] = reserve_status
            if first.get("reference_spot"):
                first["impulse_spot_source"] = "WS"
            elif backup and 0 <= first["received_ms"]/1000-backup["ts"] <= 2:
                first["impulse_spot_source"] = "REST"
                first["impulse_spot_backup"] = backup
            else:
                first["impulse_spot_source"] = "missing"
                if reserve_status == "not_needed":
                    first["impulse_rest_status"] = "ws_expired"
                elif reserve_status == "fresh":
                    first["impulse_rest_status"] = "rest_expired"
        if asset == "ETH" and DECISION_SEC <= first["received_ms"]/1000-start < DECISION_SEC+CADENCE:
            observed = first["received_ms"]/1000
            if self.chainlink_tick:
                first["chainlink_probe"] = self.chainlink_tick(asset, start, observed)
            if self.twap_tick:
                first["chainlink_twap60"] = self.twap_tick(asset, start, observed)
        previous = self.lag_prior.get(asset)
        prior = previous[1] if previous and previous[0] == start else None
        if lag_active:
            self.lag_prior[asset] = (start, first)
        second = None
        error = None
        plan = None
        stamp = first["received_ms"]
        wallet_ready = stamp
        timing_first = None
        if timing_active:
            try:
                timing_first = late.inputs(asset, start, first, meta, first=True, probe=True, timing=True)
            except Exception:
                log.exception("Late15 timing inputs failed")
        if self.wallet and asset == "ETH" and 300 <= stamp/1000-start < 360:
            try:
                plan = await asyncio.to_thread(self.wallet.prepare, asset, start, first, meta["fee"])
                wallet_ready = math.ceil(time.time()*1000)
            except Exception:
                error = "ошибка расчёта ETH15"
                log.exception("15m: forecast failed")
        late_plans = {}
        if late:
            # Capture both variants without yielding so they see the same stream state.
            snapshots = {}
            for probe in ((False, True) if probe_active else (False,)):
                try:
                    inputs = late.inputs(asset, start, first, meta, first=True, probe=probe)
                    if inputs is not None:
                        snapshots[probe] = inputs
                except Exception:
                    log.exception("Late15 inputs failed (probe=%s)", probe)
            for probe, inputs in snapshots.items():
                try:
                    forecast = await asyncio.to_thread(
                        late.prepare, asset, start, stamp, inputs, probe)
                    late_plans[probe] = forecast, math.ceil(time.time()*1000)
                except Exception:
                    log.exception("Late15 forecast failed (probe=%s)", probe)
        timing_plan = None
        timing_ready = first["received_ms"]
        if timing_first:
            try:
                timing_plan = await asyncio.to_thread(late.prepare_timing, asset, start, first, timing_first)
                timing_ready = math.ceil(time.time()*1000)
            except Exception:
                log.exception("Late15 timing prediction failed")
        # Share the confirmation snapshot, not each strategy's readiness timestamp.
        # An expired forecast must not move the confirmation for valid forecasts.
        readiness = [stamp]
        if plan and plan.choice:
            readiness.append(wallet_ready)
        readiness.extend(ready for (signal, _, _), ready in late_plans.values() if signal)
        if timing_plan and timing_plan[0]:
            readiness.append(timing_ready)
        due_ms = max(ready for ready in readiness if stamp <= ready <= stamp + 2000) + LAG_MS
        await asyncio.sleep(max(0., due_ms/1000-time.time()))
        if time.time() < start + WINDOW:
            try:
                second = await self.frame(client, asset, meta)
                if second["received_ms"] >= (start + WINDOW)*1000:
                    second = None
            except Exception as exc:
                error = type(exc).__name__
        confirmations = {}
        for probe, (forecast, ready) in late_plans.items():
            if forecast[0] and second:
                try:
                    confirmations[probe] = late.inputs(asset, start, second, meta, first=False, probe=probe)
                except Exception:
                    log.exception("Late15 confirmation failed (probe=%s)", probe)
        timing_second = None
        if timing_first and timing_first[0] and second:
            try:
                timing_second = late.inputs(asset, start, second, meta, first=False, probe=True, timing=True)
            except Exception:
                log.exception("Late15 timing confirmation failed")
        inserted = await asyncio.to_thread(self.save, asset, start, first["received_ms"]//60000, meta, first, second)
        if inserted and plan:
            await asyncio.to_thread(self.wallet.observe, plan, wallet_ready, first, second, meta["fee"])
        if inserted and lag_active:
            observation = (asset, start, meta, prior, first, second)
            if batch is not None:
                batch.append(observation)
            else:
                await asyncio.to_thread(lag.observe, *observation)
        if inserted:
            for probe, (forecast, ready) in late_plans.items():
                try:
                    await asyncio.to_thread(late.observe, asset, start, first, second, meta["fee"],
                                            forecast, ready, confirmations.get(probe), probe)
                except Exception:
                    log.exception("Late15 observation failed (probe=%s)", probe)
        if inserted and timing_plan:
            try:
                await asyncio.to_thread(late.observe, asset, start, first, second, meta["fee"],
                                        timing_plan, timing_ready, timing_second, probe=True, timing=True)
            except Exception:
                log.exception("Late15 timing observation failed")
        self.errors[asset] = error

    async def run(self):

        async def collect(client, asset, now, batch):
            try:
                await self.sample(client, asset, now, batch=batch)
            except Exception as exc:
                self.errors[asset] = type(exc).__name__

        async def settle(client, asset, start):
            result = None
            try:
                meta = await self.get_meta(client, asset, start)
                result = meta["winner"] if meta else None
            except Exception as exc:
                log.debug("15m resolution: %s", type(exc).__name__)
            await asyncio.to_thread(self.update_result, asset, start, result, int(time.time()))

        async with httpx.AsyncClient(timeout=4, limits=httpx.Limits(max_connections=6),
                                     headers={"User-Agent": "gallyam-ai-poly/15m-research"}) as client:
            while True:
                now = int(time.time())
                try:
                    await asyncio.to_thread(self.setup)
                    batch = []
                    await asyncio.gather(*(collect(client, asset, now, batch) for asset in ASSETS))
                    if batch:
                        try:
                            await asyncio.to_thread(self.lag_wallet.observe_batch, batch)
                        except sqlite3.Error:
                            log.warning("15m lag: observation not saved", exc_info=True)
                    await asyncio.gather(*(settle(client, asset, start) for asset, start in
                                           await asyncio.to_thread(self.pending, int(time.time()))))
                    if self.wallet:
                        await asyncio.to_thread(self.wallet.settle)
                    if self.lag_wallet:
                        try:
                            await asyncio.to_thread(self.lag_wallet.settle)
                        except sqlite3.Error:
                            log.warning("15m lag: settlement unavailable", exc_info=True)
                    if self.late:
                        await asyncio.to_thread(self.late.settle, int(time.time()))
                    self.last_cycle = now
                except Exception as exc:
                    log.warning("15m research: %s", type(exc).__name__)
                await asyncio.sleep(max(1., (now//CADENCE+1)*CADENCE-time.time()))

    def report(self, now=None):
        now = int(time.time()) if now is None else now
        mode = "сбор включён" if self.enabled else "сбор выключен"
        lines = [f"BTC + ETH · 15-минутные рынки · {mode} · PAPER",
                 "Два замера стаканов: исходный и через ≥5 с, комиссия, метки времени, исход Polymarket. Binance — справочная цена, не источник исхода."]
        rows = {}
        impulse_spot_counts = {"WS": 0, "REST": 0, "missing": 0}
        reserve_labels = {
            "ws_expired": "WS устарел при чтении стакана", "rest_expired": "REST устарел до снимка",
            "stale": "REST вернул старую цену", "future": "метка REST в будущем",
            "timeout": "таймаут", "http": "ошибка HTTP", "network": "ошибка сети",
            "invalid": "некорректный ответ", "rate_limit": "лимит Binance", "backoff": "пауза после лимита",
        }
        missing_reasons = {}
        attempts = book_errors = 0
        attempted = opening = decision = paired = matched = 0
        try:
            uri = self.path.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                rows = {asset: (markets, closed, samples, usable) for asset, markets, closed, samples, usable in
                        db.execute("""SELECT m.asset,COUNT(DISTINCT m.start),
                                             COUNT(DISTINCT CASE WHEN m.winner IS NOT NULL THEN m.start END),
                                             COUNT(*), SUM(s.ready)
                                      FROM snapshots s JOIN markets m USING(asset,start)
                                      WHERE s.received_ms>=? GROUP BY m.asset""", ((now-86400)*1000,))}
                probes = db.execute("""SELECT s.payload, s.ready, m.winner
                    FROM snapshots s JOIN markets m USING(asset,start)
                    WHERE s.asset='ETH' AND s.received_ms>=?
                      AND s.received_ms-s.start*1000>=? AND s.received_ms-s.start*1000<?""",
                    ((now-86400)*1000, DECISION_SEC*1000, (DECISION_SEC+CADENCE)*1000))
                counted = set()
                for raw, ready, winner in probes:
                    first = json.loads(raw)["first"]
                    probe = first.get("chainlink_probe")
                    start = first["received_ms"]//(WINDOW*1000)
                    if probe is None or start in counted:
                        continue
                    counted.add(start)
                    attempted += 1
                    opening += probe["opening"] is not None
                    decision += probe["decision"] is not None
                    has_pair = probe["opening"] is not None and probe["decision"] is not None
                    paired += has_pair
                    matched += has_pair and bool(ready) and winner in ("up", "down")
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='rest_checks'").fetchone():
                    attempts, book_errors = db.execute("""SELECT COUNT(*),COUNT(book_error)
                        FROM rest_checks WHERE stamp>=?""", (now-86400,)).fetchone()
                refs = db.execute("""SELECT payload FROM snapshots
                    WHERE asset='ETH' AND received_ms>=?
                      AND received_ms-start*1000>=420000 AND received_ms-start*1000<660000""",
                    ((now-86400)*1000,))
                for (raw,) in refs:
                    try:
                        first = json.loads(raw)["first"]
                        source = first.get("impulse_spot_source")
                        status = first.get("impulse_rest_status")
                    except (ValueError, KeyError, AttributeError, TypeError):
                        continue
                    if isinstance(source, str) and source in impulse_spot_counts:
                        impulse_spot_counts[source] += 1
                        if not first.get("rest_recorded") and isinstance(status, str) and status in {"fresh", *reserve_labels.keys()} - {"ws_expired", "backoff"}:
                            attempts += 1
                        if source == "missing":
                            label = reserve_labels.get(status, "причина не записана") if isinstance(status, str) else "причина не записана"
                            missing_reasons[label] = missing_reasons.get(label, 0) + 1
        except sqlite3.OperationalError:
            if self.path.exists():
                lines.append("Журнал пока недоступен.")
        for asset in ASSETS:
            markets, closed, count, usable = rows.get(asset, (0, 0, 0, 0))
            lines.append(f"{asset} · 24 ч: рынков {markets}, исходов {closed}, замеров {count}, пригодных пар {usable}.")
            if self.errors[asset]:
                lines.append(f"  Последний сбой: {self.errors[asset]}.")
        if self.chainlink_tick or attempted:
            lines.append(f"ETH Chainlink · 24 ч: старт {opening}/{attempted}, "
                         f"на отметке 5 минут {decision}/{attempted}, обе цены {paired}/{attempted}; "
                         f"с исходом, комиссией и парой стаканов: {matched}.")
            lines.append("Chainlink здесь справочный поток; исход берётся у Polymarket. Старые окна не дополняются.")
        else:
            lines.append("ETH Chainlink: сбор справочных точек не подключён.")
        if attempts or sum(impulse_spot_counts.values()):
            ws, rest, missing = (impulse_spot_counts[key] for key in ("WS","REST","missing"))
            lines.append(f"ETH импульс · новые снимки за 24 ч: WebSocket {ws}, резерв REST {rest}, "
                         f"без свежей цены {missing}. Не сделки.")
            if attempts or missing_reasons:
                lines.append(f"  Запросов REST с новым учётом: {attempts}.")
                if book_errors:
                    lines.append(f"  Ошибок первого стакана после запроса REST: {book_errors}.")
                if missing_reasons:
                    lines.append("  Причины пропусков: " + "; ".join(f"{key}: {value}" for key, value in sorted(missing_reasons.items())) + ".")
        if self.last_cycle:
            stamp = datetime.fromtimestamp(self.last_cycle, timezone.utc).strftime("%d.%m %H:%M:%S UTC")
            lines.append(f"Последний цикл: {stamp}.")
        lines += ["Пригодная пара: свежие обе стороны до и после задержки, известна комиссия. Это не исполнение.",
                  "Журнал отдельный, хранение 14 дней и до расчёта открытых позиций. Счета, пауза и 5-минутная стратегия не меняются."]
        return "\n".join(lines)
