"""One-shot public diagnostics. Never call trading methods or warm market caches."""
import asyncio
import json
import re
import time

import httpx

from .market_data import CLOB, GAMMA, parse_asks, parse_event, slug_for, window_epoch

GEO = "https://polymarket.com/api/geoblock"
TIMEOUT = 3.0


async def _get(client, url, **params):
    start = time.monotonic()
    try:
        async with asyncio.timeout(TIMEOUT):
            async with client.stream("GET", url, params=params) as response:
                status = f"HTTP {response.status_code}"
                data = None
                if response.status_code == 200:
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(body) + len(chunk) > 512 * 1024:
                            raise ValueError
                        body.extend(chunk)
                    data = json.loads(body)
    except (TimeoutError, httpx.TimeoutException):
        status, data = "таймаут", None
    except httpx.HTTPError:
        status, data = "ошибка сети", None
    except (ValueError, RecursionError):
        status, data = "некорректный ответ", None
    return data, f"{status} · {(time.monotonic()-start)*1000:.0f} мс"


async def _geo(client):
    data, status = await _get(client, GEO)
    result = "статус неизвестен"
    if isinstance(data, dict) and type(data.get("blocked")) is bool:
        country = data.get("country")
        code = country if isinstance(country, str) and re.fullmatch("[A-Z]{2}", country) else None
        if data["blocked"]:
            result = f"{code or 'страна неизвестна'} · blocked=true · IP заблокирован"
        elif code:
            result = f"{code} · blocked=false · блокировки по IP не обнаружено"
    return f"Геофильтр · {result} · {status}"


async def _clock(client):
    stamp, status = await _get(client, f"{CLOB}/time")
    valid = type(stamp) is int and 1_000_000_000 <= stamp < 10_000_000_000
    return f"CLOB /time · {status} · " + ("OK" if valid else "время не получено")


async def _book(client, token):
    data, status = await _get(client, f"{CLOB}/book", token_id=token)
    if not isinstance(data, dict) or str(data.get("asset_id")) != token:
        return f"{status} · стакан не подтверждён"
    try:
        asks = parse_asks(data)
        bids = parse_asks({"asks": data.get("bids")})
        if not asks or not bids:
            return f"{status} · нет корректной пары bid/ask"
        if bids[-1][0] >= asks[0][0]:
            return f"{status} · bid ≥ ask"
        stamp = data.get("timestamp")
        if not isinstance(stamp, (int, str)) or not re.fullmatch(r"[1-9][0-9]{12}", str(stamp)):
            return f"{status} · нет корректной метки времени"
        age = int(time.time()*1000) - int(stamp)
        if age < 0:
            return f"{status} · метка из будущего"
        return f"{status} · возраст {age} мс" + (" · устарел" if age > 2000 else "")
    except (TypeError, ValueError, OverflowError):
        return f"{status} · неверные данные стакана"


async def _market(client, asset, epoch):
    slug = slug_for(asset, epoch)
    events, status = await _get(client, f"{GAMMA}/events", slug=slug)
    title = f"{asset} 5m · Gamma · {status}"
    matches = [e for e in events if isinstance(e, dict) and e.get("slug") == slug] if isinstance(events, list) else []
    try:
        meta = parse_event(matches[0]) if len(matches) == 1 else None
    except (TypeError, ValueError, OverflowError, AttributeError, RecursionError):
        meta = None
    if not meta or not all(re.fullmatch(r"[1-9][0-9]{0,77}", t) for t in meta["tokens"]):
        return title + " · рынок не подтверждён, стаканы пропущены"
    if not meta["tradable"]:
        return title + " · активность рынка не подтверждена, стаканы пропущены"
    books = await asyncio.gather(*(_book(client, token) for token in meta["tokens"]))
    sides = dict(zip((o.lower() for o in meta["outcomes"]), books))
    return f"{title}\n  CLOB Up · {sides['up']}\n  CLOB Down · {sides['down']}"


def _streams(md):
    if md is None:
        return "WebSocket · нет сведений"
    stats = md.sequence_health()
    snapshots = stats["tracked"] + stats["unsequenced"]
    return (f"WebSocket · снимков {snapshots}, ожидание {stats['awaiting']}, "
            f"восстановление {stats['pending']} (включая предзагрузку)")


class ApiCheck:
    def __init__(self, transport=None):
        self._transport = transport
        self._next = 0.0

    async def report(self, md=None):
        now = time.monotonic()
        if now < self._next:
            return "Проверка API доступна раз в 30 секунд."
        self._next = now + 30
        start = time.time()
        epoch = window_epoch(start)
        lines = [time.strftime("Polymarket · %d.%m %H:%M:%S UTC", time.gmtime(start))]
        # Loading TLS trust roots synchronously would stall the market feed.
        client = await asyncio.to_thread(httpx.AsyncClient, transport=self._transport, timeout=TIMEOUT,
                                         follow_redirects=False, headers={"Cache-Control": "no-cache"})
        async with client:
            lines.extend(await asyncio.gather(_geo(client), _clock(client),
                                              _market(client, "BTC", epoch), _market(client, "ETH", epoch)))
        if epoch != window_epoch():
            lines.append("За время проверки сменилось окно 5m. Повторите замер.")
        lines.append(_streams(md))
        lines.append("Только публичные данные. Доступ аккаунта и выставление ордеров не проверялись.")
        return "\n".join(lines)
