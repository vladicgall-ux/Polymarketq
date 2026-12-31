import asyncio
import logging
import os
from pathlib import Path

from .chainlink_feed import ChainlinkFeed
from .kraken_shadow import KrakenShadow
from .kraken_bbo import KrakenBBOShadow
from .health import Health, worker_finished, supervise_critical

from . import alt15, btc_control_resume5, btc_turn5, config, cross_asset_adaptive5, eth_bounce5, reverse5_alerts, triple5
from .bot import BINANCE_WARNING, TelegramUI
from .adaptive_eth import AdaptiveEth
from .db import DB
from .engine import Engine
from .eth_fast import EthFast
from .eth_wallet import EthWallet
from .binance_flow import BinanceFlow
from .feed_health import FeedHealth
from .feeds import BinanceCandles, PriceFeed
from .market_data import MarketData
from .paper_learning import PaperLearner
from .groq_review import GroqReviewer
from .research15 import Research15
from .eth15_wallet import Eth15Wallet
from .lag15 import Lag15Wallet
from .late15 import Late15
from .pair15_ws import Pair15WS
from .runtime import Runtime
from .settings import Settings
from .strategy_lab import StrategyLab
from .strategy import AdaptiveStrategy


def announce_price_source(ui, chainlink):
    if chainlink is None:
        logging.warning(BINANCE_WARNING)
        ui.price_source = BINANCE_WARNING
    else:
        ui.price_source = "Источник цены: Chainlink настроен; наличие свежих данных проверяется отдельно. При отсутствии используется Binance PAPER."


def optional_chainlink(enabled, *, twap_15_enabled, reference_5_enabled, late_enabled):
    """Subscription opt-out leaves official Gamma outcome lookup unchanged."""
    if not enabled:
        # Do not even read optional private subscription credentials.
        return {}, "", None, None
    credentials = {
        "apiKey": os.getenv("POLYBOLT_CLOB_API_KEY", "").strip(),
        "secret": os.getenv("POLYBOLT_CLOB_API_SECRET", "").strip(),
        "passphrase": os.getenv("POLYBOLT_CLOB_API_PASSPHRASE", "").strip(),
    }
    chainlink_key = os.getenv("POLYBOLT_CHAINLINK_API_KEY", "").strip()
    chainlink = ChainlinkFeed(credentials, chainlink_key) if chainlink_key and all(credentials.values()) else None
    twap = (ChainlinkFeed(credentials, chainlink_key, twap=True, include_btc=late_enabled or reference_5_enabled)
            if chainlink and (twap_15_enabled or reference_5_enabled) else None)
    return credentials, chainlink_key, chainlink, twap


async def main():
    config.validate()
    logging.basicConfig(level=config.LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # не светим URL-ы в логах
    logging.info("SQLite: %s", Path(config.DB_PATH).resolve())
    db = DB(config.DB_PATH, config.START_BALANCE)
    cross_asset_adaptive5.register_trial(db)
    btc_turn5.register_trial(db, btc_control_resume5.END)
    settings, rt = Settings(db), Runtime()
    md = MarketData()
    ui = TelegramUI(db, settings, rt)
    learner = PaperLearner(db.path, settings)
    ui.learner = learner
    adaptive = AdaptiveEth(db)
    eth_fast = EthFast(db, learner, md.cached_book_frame, adaptive)
    ui.eth_fast = eth_fast
    ui.eth_wallet = EthWallet(db)
    ui.eth_wallet4 = EthWallet(db, parallel=True)
    ui.eth_wallet2 = EthWallet(db, band=True)
    late_enabled = os.getenv("PAPER_LATE15", "1").strip() != "0"
    twap_15_enabled = os.getenv("PAPER_15M_TWAP", "1").strip() != "0"
    reference_5_enabled = os.getenv("PAPER_5M_REFERENCE", "1").strip() != "0"
    chainlink_enabled = os.getenv("PAPER_CHAINLINK_ENABLED", "1").strip() == "1"
    credentials, chainlink_key, chainlink, twap = optional_chainlink(
        chainlink_enabled, twap_15_enabled=twap_15_enabled,
        reference_5_enabled=reference_5_enabled, late_enabled=late_enabled)
    ui.chainlink_explicitly_disabled = not chainlink_enabled
    if not chainlink_enabled:
        logging.info("Optional Chainlink subscriptions disabled: PAPER_CHAINLINK_ENABLED=0; official outcome rules unchanged")
    spot_stream = BinanceCandles(proxy60_enabled=config.MODE == "paper" and os.getenv("PAPER_BINANCE_PROXY60", "1").strip() == "1")
    logging.info("Binance Proxy60 PAPER observation: %s", "enabled BTC/ETH" if spot_stream.proxy60 else "disabled")
    logging.info("Binance Kline60 PAPER observation: %s", "enabled BTC/ETH" if spot_stream.kline60 else "disabled")
    # Independent public read-only diagnostics: never feed order or settlement logic.
    ui.binance_spot_stream = spot_stream
    ui.kraken_shadow = (KrakenShadow() if config.MODE == "paper" and
                        os.getenv("PAPER_KRAKEN_SHADOW", "0").strip() == "1" else None)
    ui.kraken_bbo = (KrakenBBOShadow() if config.MODE == "paper" and
                     os.getenv("PAPER_KRAKEN_BBO_SHADOW", "0").strip() == "1" else None)
    ui.research15 = Research15(db.path, spot_stream.last_trade.get,
                               chainlink_tick=chainlink.research_snapshot if chainlink else None,
                               twap_tick=twap.research_snapshot if twap and twap_15_enabled else None,
                               enabled=os.getenv("PAPER_15M_COLLECT", "1").strip() != "0")
    alt_enabled = ui.research15.enabled and os.getenv("PAPER_ALT15", "0").strip() == "1"
    if alt_enabled and Path(db.path).resolve() == ui.research15.path.with_name("alt15.sqlite3").resolve():
        logging.warning("SOL и DOGE отключены из-за совпадения путей SQLite")
        alt_enabled = False
    alt_feed = alt15.AltFeed(credentials, chainlink_key) if alt_enabled and twap and twap_15_enabled else None
    ui.alt15 = alt15.Observer(ui.research15.path, enabled=alt_enabled, feed=alt_feed)
    ui.research15.wallet = Eth15Wallet(ui.research15)
    ui.research15.lag_wallet = Lag15Wallet(ui.research15)
    ui.research15.late = Late15(ui.research15, spot_stream.pressure, spot_stream.late_sigma,
                                enabled=late_enabled, probe=True)
    ui.pair15_ws = Pair15WS(ui.research15, enabled=ui.research15.enabled and
                            os.getenv("PAPER_15M_WS", "1").strip() != "0")
    eth_flow = BinanceFlow()
    ui.feed_health = FeedHealth(db, eth_flow, settings, ui.notify)
    groq_key = os.getenv("GROQ_API_KEY", "").strip()
    groq_enabled = os.getenv("GROQ_SHADOW", "").strip() == "1"
    groq = GroqReviewer(db, groq_key, frame=md.cached_book_frame) if groq_enabled and groq_key else None
    if groq_enabled and not groq:
        logging.warning("Groq PAPER: GROQ_API_KEY не задан, наблюдение выключено")
    engine = Engine(db, settings, md, PriceFeed(md.client, stream=spot_stream),
                    AdaptiveStrategy(), ui, rt, chainlink, groq=groq, eth_fast=eth_fast, eth_flow=eth_flow, twap5=twap if reference_5_enabled else None)
    engine.kraken_shadow = ui.kraken_shadow
    engine.kraken_bbo = ui.kraken_bbo
    announce_price_source(ui, engine.chainlink)
    ui.groq = groq
    md.on_update = engine.book_updated
    spot_stream.on_update = lambda asset: engine.market_updated(asset, "kline")
    spot_stream.on_trade_update = engine.fast_spot_updated
    ui.latency = engine.latency
    ui.chainlink_feed = chainlink
    ui.twap_feed = twap
    ui.market_data = md
    logging.info("PAPER scheduler: %s", "isolated lanes" if config.PAPER_ISOLATED_LANES else "shared cycle")
    critical = [asyncio.create_task(engine.run_isolated() if config.PAPER_ISOLATED_LANES else engine.run(), name="paper-engine"),
                asyncio.create_task(engine.run_reports(), name="paper-research-settlement"),
                asyncio.create_task(engine.run_fast_settlement(), name="paper-open-settlement"),
                asyncio.create_task(engine.run_trade_outbox(), name="paper-report-outbox")]
    tasks = [*critical,
             asyncio.create_task(engine.send_entry_messages()), asyncio.create_task(spot_stream.run()),
             asyncio.create_task(md.prefetch_next(settings)), asyncio.create_task(learner.run()), asyncio.create_task(adaptive.run())]
    if os.getenv("PAPER_REVERSE5_ALERTS", "1").strip() == "1":
        tasks.append(asyncio.create_task(reverse5_alerts.run(db.path, ui)))
    if os.getenv("PAPER_BOUNCE5_ALERTS", "1").strip() == "1":
        tasks.append(asyncio.create_task(eth_bounce5.run_alerts(db.path, ui)))
    if os.getenv("PAPER_TRIPLE5_ALERTS", "1").strip() == "1":
        tasks.append(asyncio.create_task(triple5.run_alerts(db.path, ui)))
    tasks.extend(asyncio.create_task(wallet.run()) for wallet in (ui.eth_wallet, ui.eth_wallet4, ui.eth_wallet2))
    if "ETH" in settings.get("assets").split(","):
        tasks.extend(asyncio.create_task(coro) for coro in (eth_flow.run(), ui.feed_health.run()))
    if ui.research15.enabled:
        tasks.append(asyncio.create_task(ui.research15.run()))
    if twap and (reference_5_enabled or ui.research15.enabled):
        tasks.append(asyncio.create_task(twap.run()))
    if ui.alt15.enabled:
        tasks.append(asyncio.create_task(ui.alt15.run()))
        if alt_feed:
            tasks.append(asyncio.create_task(alt_feed.run()))
    if ui.pair15_ws.enabled:
        tasks.append(asyncio.create_task(ui.pair15_ws.run()))
    if groq:
        tasks.append(asyncio.create_task(groq.run()))
        if "ETH" in settings.get("assets").split(",") and os.getenv("GROQ_LAB", "1").strip() != "0":
            ui.lab = StrategyLab(db, groq_key, ui.notify)
            tasks.append(asyncio.create_task(ui.lab.run()))
    if ui.kraken_shadow is not None:
        tasks.append(asyncio.create_task(ui.kraken_shadow.run()))
    if ui.kraken_bbo is not None:
        tasks.append(asyncio.create_task(ui.kraken_bbo.run()))
    if chainlink:
        chainlink.on_update = lambda asset: engine.market_updated(asset, "chainlink")
        tasks.append(asyncio.create_task(chainlink.run()))
    # Optional isolated report API; never changes the trading workers or Telegram poller.
    if os.getenv("PAPER_MCP_ENABLED", "0") == "1":
        from . import paper_mcp
        tasks.append(asyncio.create_task(paper_mcp.run(ui), name="paper2-mcp-read-only"))
    ui.health = Health()
    tasks.append(asyncio.create_task(ui.health.run()))
    for task in tasks:
        task.add_done_callback(worker_finished)
    try:
        await supervise_critical(ui.run(), critical)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await eth_fast.stop()
        await engine.latency.stop()
        await md.close()
        await ui.bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
