import asyncio
import logging

from . import config
from .bot import TelegramUI
from .db import DB
from .engine import Engine
from .feeds import PriceFeed
from .market_data import MarketData
from .runtime import Runtime
from .settings import Settings
from .strategy import AdaptiveStrategy


async def main():
    config.validate()
    logging.basicConfig(level=config.LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # не светим URL-ы в логах
    db = DB(config.DB_PATH, config.START_BALANCE)
    settings, rt = Settings(db), Runtime()
    md = MarketData()
    ui = TelegramUI(db, settings, rt)
    engine = Engine(db, settings, md, PriceFeed(md.client), AdaptiveStrategy(), ui, rt)
    task = asyncio.create_task(engine.run())
    try:
        await ui.run()
    finally:
        task.cancel()
        await md.close()
        await ui.bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
