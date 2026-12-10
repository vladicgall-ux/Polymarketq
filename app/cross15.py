"""One-shot PAPER price check for nested markets; no storage or execution."""
import asyncio
from datetime import datetime
import math
import time

import httpx

from . import pair15
from .execution import fee_per_share
from .market_data import CLOB, GAMMA, _jl, market_fee
from .research15 import compact_book, LAG_MS, MAX_LAG_MS
from .unified15 import SLIPPAGE


def parse(event, asset, duration, end):
    slug = f"{asset.lower()}-updown-{duration}m-{end-duration*60}"
    source = f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
    if event.get("slug") != slug:
        return None
    for m in event.get("markets") or ():
        if m.get("slug") != slug or m.get("closed") is not False:
            continue
        description = m.get("description") or ""
        if ((m.get("resolutionSource") or "").rstrip("/") != source
                or "60-second time-weighted average price (TWAP)" not in description
                or 'at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to "Down".' not in description):
            return None
        try:
            expiry = datetime.fromisoformat(m["endDate"].replace("Z", "+00:00")).timestamp()
            threshold = float(event["eventMetadata"]["priceToBeat"])
        except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
            return None
        if expiry != end or not math.isfinite(threshold) or threshold <= 0:
            return None
        sides = [str(x).lower() for x in _jl(m.get("outcomes"), [])]
        tokens = [str(x) for x in _jl(m.get("clobTokenIds"), [])]
        fee = pair15.schedule(market_fee(m))
        if set(sides) != {"up", "down"} or len(sides) != 2 or len(set(tokens)) != 2 or len(tokens) != 2 or fee is None:
            return None
        return threshold, dict(zip(sides,tokens)), fee
    return None


def cost(book, fee):
    levels = ((p+SLIPPAGE+fee_per_share(p+SLIPPAGE, fee), q)
              for p, q in book["asks"] if 0 < p+SLIPPAGE < 1 and q > 0)
    return pair15.fill(levels, pair15.LOT)


async def inspect(client, asset, end):
    async def meta(duration):
        slug = f"{asset.lower()}-updown-{duration}m-{end-duration*60}"
        r = await client.get(f"{GAMMA}/events/slug/{slug}")
        r.raise_for_status()
        return parse(r.json(), asset, duration, end)

    try:
        a, b = await asyncio.gather(meta(5), meta(15))
        if not a or not b:
            return f"{asset}: не подтверждены правила, пороги или комиссии обоих открытых рынков."
        low, high = sorted((a,b), key=lambda x:x[0])
        legs = [(low[1]["up"],low[2]), (high[1]["down"],high[2])]

        async def books(min_stamp=None):
            async def book(token):
                r = await client.get(f"{CLOB}/book", params={"token_id": token})
                r.raise_for_status()
                raw = r.json()
                if str(raw.get("asset_id")) != token:
                    raise ValueError("unexpected token")
                return compact_book(raw)
            rows = await asyncio.gather(*(book(token) for token, _ in legs))
            stamp = int(time.time()*1000)
            if stamp >= end*1000 or any(r["stamp_ms"] is None or not 0 <= stamp-r["stamp_ms"] <= 2000
                    or (min_stamp is not None and r["stamp_ms"] < min_stamp) for r in rows):
                return stamp, None
            costs = [cost(r, fee) for r, (_, fee) in zip(rows, legs)]
            return stamp, sum(costs)+pair15.RESERVE if all(c is not None for c in costs) else None

        start_stamp, initial = await books()
        if initial is None:
            return f"{asset}: пороги известны, но нет двух свежих стаканов с нужной глубиной."
        line = f"{asset}: пороги {low[0]:.4f}/{high[0]:.4f}; {pair15.LOT} пар стоят ${initial:.3f} после расходов."
        if initial >= pair15.LOT - pair15.EPS:
            return line + " Выгоды нет."
        await asyncio.sleep(LAG_MS/1000)
        end_stamp, later = await books(start_stamp+LAG_MS)
        if later is None or not LAG_MS <= end_stamp-start_stamp <= MAX_LAG_MS:
            return line + " После задержки цена не подтверждена."
        return line + f" После задержки: ${later:.3f}. " + ("Ниже $9 на обоих снимках." if later < pair15.LOT-pair15.EPS else "Выгода исчезла.")
    except (httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
        return f"{asset}: проверка недоступна ({type(exc).__name__})."


async def report():
    now = time.time()
    end = (int(now)//900+1)*900
    if not end-300 <= now < end-15:
        return "Связка 5m/15m PAPER: проверка доступна с начала последних пяти минут 15m-окна, не позднее 15 с до закрытия."
    async with httpx.AsyncClient(timeout=3) as client:
        lines = await asyncio.gather(*(inspect(client, asset, end) for asset in ("BTC", "ETH")))
    return "\n".join(["Связка 5m/15m · PAPER · разовый замер",
                      "UP нижнего порога и DOWN верхнего. Две комиссии, +2¢ на каждую сторону и резерв $0,05.",
                      *lines, "Это снимки цен, не исполнение. Если исполнится только одна сторона, выплата пары не гарантирована."])
