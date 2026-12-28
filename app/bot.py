"""Telegram-интерфейс. Доступ только администратору, всё остальное молча игнорируется."""
from __future__ import annotations

import hmac
import asyncio
import html
import logging
import math
import time
from collections import defaultdict, deque

from aiogram import F, BaseMiddleware, Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    BotCommand, BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, LinkPreviewOptions, Message, ReplyKeyboardMarkup, ReplyParameters,
)

from .api_check import ApiCheck
from . import impulse15, impulse15_audit, late15_capacity, maker15, vol5, cal5, reverse5, reverse5_sessions, adaptive5, bounce5, calm5, calm5_audit, eth_bounce5, mirror5, mirror5wide, chart5, fill5audit, combined5, fresh5, reportall, diagnostics5, triple5
from . import adaptive_eth, btc_band, btc_filters, calibration, config, cross15, edge, eth15_chainlink, eth15_exit, eth15_exit_fixed, eth15_forward, eth_depth, eth_fast, eth_models, eth_pace, eth_prices, eth_thresholds, groq_review, latency, paper_candidate, paper_combo, paper_signal, pair15, unified15
from .research import timing_report
from .report_worker import collect_isolated
from .settings import SPECS, Settings, parse

log = logging.getLogger("bot")
BINANCE_WARNING = "Источник цены: Binance (рынок решает Chainlink, у границы окна возможны ложные сигналы)"
LOSS_STREAK_WARNING = "Авто-пауза по серии убытков включена. Исследовательский сбор 15m продолжается на паузе."


COMMANDS = [("status", "Состояние и рынки"), ("balance", "Баланс и equity"), ("stats", "Статистика"),
            ("trades", "Последние сделки"), ("open", "Открытые позиции"), ("calibration", "Качество модели"),
            ("timing", "Ранний и обычный вход"), ("edge", "Проверка доходности PAPER"), ("latency", "Скорость данных и уведомлений"),
            ("adapt", "Фильтр риска ETH PAPER"), ("ethfast", "Тест ETH после задержки"), ("learn", "Самообучение стратегии PAPER"), ("groq", "Сравнение с фильтром Groq"), ("lab", "Эксперименты Groq PAPER"), ("ai", "Проверка обучаемой модели"), ("settings", "Настройки"), ("set", "Изменить настройку"), ("setstake", "Размер ставки, %"),
            ("ethpaper", "Отдельный виртуальный счёт ETH"), ("ethpaper_start", "Запустить отдельный счёт ETH"),
            ("ethpaper2", "Тест ETH +2 п.п. с ценой 40–60¢"),
            ("ethpaper2_trades", "Последние виртуальные сделки ETH +2"),
            ("ethpaper4", "Параллельный тест ETH +4 п.п."),
            ("feeds", "Состояние источников ETH PAPER"),
            ("papercombo", "Общая проверка BTC и ETH PAPER"),
            ("papercombocost", "Влияние задержки и цены BTC и ETH PAPER"),
            ("papersignal", "Точность модели и стакана на сигналах PAPER"),
            ("papercandidate", "Два новых кандидата BTC и ETH PAPER"),
            ("paper15", "Сбор 15-минутных рынков BTC и ETH"),
            ("paper15model", "Единая модель BTC и ETH 15m PAPER"),
            ("eth15", "Виртуальный счёт ETH 15m"),
            ("eth15_start", "Запустить ETH 15m PAPER"),
            ("eth15_stop", "Остановить ETH 15m PAPER"),
            ("eth15_forward", "Сравнение моделей ETH 15m PAPER"),
            ("eth15_twap", "Расчётная цена Chainlink ETH 15m PAPER"),
            ("eth15_chainlink", "Проверка Chainlink ETH 15m PAPER"),
            ("late15", "BTC и ETH 15m · гипотезы 20–70¢ PAPER"),
            ("alt15", "SOL и DOGE 15m · добавочные окна"),
            ("vol5", "BTC и ETH 5m · импульс и волатильность"),
            ("cal5", "BTC и ETH 5m · поправка цены стакана PAPER"),
            ("adaptive5", "BTC 5m · адаптивный PAPER"),
            ("bounce5", "BTC 5m · отдельный отскок PAPER"),
            ("mirror5", "BTC 5m · зеркальный разворот · PAPER"),
            ("chart5", "BTC/ETH · свечи 5m · PAPER"),
            ("fill5audit", "BTC/ETH · исполнение и глубина PAPER"),
            ("combined5", "BTC · единый портфель PAPER"),
            ("quality5", "BTC/ETH · качество исполнения PAPER"),
            ("reportall", "Все активные тесты BTC/ETH PAPER"),
            ("ordercheck", "Самопроверка симулятора ордеров"),
            ("apicheck", "Геофильтр и доступ к API Polymarket"),
            ("triple5", "BTC · три контроля · общий PAPER"),
            ("diagnostics5", "BTC/ETH · качество данных PAPER"),
            ("source5", "BTC/ETH · проверка источников данных PAPER"),
            ("mirror5wide", "BTC 5m · зеркало 27–70¢ · PAPER"),
            ("ethbounce5", "ETH 5m · отскок и сравнение с BTC · PAPER"),
            ("btcreverse5", "BTC 5m · виртуальный портфель разворота"),
            ("calm5", "BTC 5m PAPER · фильтр низкой волатильности"),
            ("calm5audit", "BTC 5m PAPER · сверка сделок и расходов"),
            ("btc5sessions", "BTC 5m PAPER · сессии, защита и ставка 3%"),
            ("depth15", "BTC и ETH 15m · перевес в стакане 2:1"),
            ("late15_book", "TWAP и стакан · новые входы и архив"),
            ("late15_timing", "PAPER · сравнение с 5-й и 7-й минуты"),
            ("late15_timing_start", "Включить сравнение и фильтр стакана"),
            ("late15_timing_stop", "Остановить сравнение и фильтр стакана"),
            ("late15_capacity", "PAPER 15m · доступные входы по минутам"),
            ("late15_start", "Запустить отдельные счета Late15 PAPER"),
            ("late15_stop", "Остановить новые входы Late15 PAPER"),
            ("late15_twap_start", "Включить отдельный TWAP PAPER"),
            ("late15_twap_stop", "Остановить отдельный TWAP PAPER"),
            ("lag15", "BTC + ETH 15m: итог PAPER"),
            ("impulse15", "Краткий импульс BTC + ETH 15m PAPER"),
            ("impulse15_audit", "Почему ETH 15m пропускал окна"),
            ("impulse15_two", "Две цены Binance BTC + ETH 15m PAPER"),
            ("lag15_start", "Запустить 48 ч PAPER: BTC + ETH"),
            ("lag15_stop", "Остановить PAPER: BTC + ETH"),
            ("eth15_audit", "Разбор сделок ETH 15m PAPER"),
            ("cross15", "Разовый замер связки 5m и 15m"),
            ("eth15_exit_fixed", "Выход за пять минут до закрытия ETH 15m"),
            ("eth15_exit", "Сравнение раннего выхода ETH 15m"),
            ("paper15arb", "Парный арбитраж BTC и ETH 15 минут PAPER"),
            ("paper15ws", "Парные котировки BTC и ETH через WebSocket PAPER"),
            ("btcfilters", "Проверка четырёх фильтров BTC PAPER"),
            ("btcpapercheck", "Проверка BTC +2 на истории"),
            ("ethdepth", "Проверка глубины стакана ETH"),
            ("ethpace", "Частота входов ETH PAPER"),
            ("ethprices", "Результат по ценам входа ETH PAPER"),
            ("ethmodels", "Фиксированные и обновляемые веса ETH"),
            ("eththresholds", "Сравнение порогов ETH PAPER"), ("ethpaper_stop", "Остановить новые входы ETH"),
            ("pause", "Остановить торговлю"), ("resume", "Возобновить торговлю"), ("help", "Справка")]


MENU_LABELS = {
    "status": "Статус", "balance": "Баланс",
    "open": "Открытые позиции", "trades": "Сделки",
    "stats": "Статистика", "calibration": "Калибровка",
    "settings": "Настройки", "help": "Справка",
}
MAIN_MENU = ReplyKeyboardMarkup(
    keyboard=[
        [KeyboardButton(text=MENU_LABELS[left]), KeyboardButton(text=MENU_LABELS[right])]
        for left, right in (("status", "balance"), ("open", "trades"),
                            ("stats", "calibration"), ("settings", "help"))
    ],
    resize_keyboard=True,
    is_persistent=True,
)


def _local(ts):
    return time.strftime("%d.%m %H:%M", time.gmtime(ts + config.DAY_UTC_OFFSET * 3600))


class Guard(BaseMiddleware):
    """Только личка, только админ, антиспам. Чужим — тишина (не раскрываем, что бот живой)."""

    def __init__(self, ui):
        self.ui = ui

    async def __call__(self, handler, event, data):
        if not isinstance(event, Message) or not event.from_user or event.chat.type != "private":
            return None
        uid = event.from_user.id
        admin = self.ui.admin_id()
        # Telegram bot-to-bot is permitted only for this dedicated, read-only route.
        # Do not let a bot pass through the normal owner command dispatcher.
        if event.from_user.is_bot:
            if (admin and config.MODE == "paper" and
                    config.PAPER_REPORT_BRIDGE_ID == config.GALLYAM_CONNECT_BOT_ID == uid and
                    uid != admin and event.chat.id == uid and event.text == "/reportall" and
                    not event.forward_origin and not event.via_bot and
                    self.ui.bridge_report_rate_ok()):
                return await self.ui.report_all(event, bridge=True)
            return None
        if admin:
            if uid != admin:
                return None
        elif not (event.text or "").startswith("/start"):
            return None
        if not self.ui.rate_ok(uid):
            return None
        return await handler(event, data)


class TelegramUI:
    def __init__(self, db, settings: Settings, rt):
        self.db, self.settings, self.rt = db, settings, rt
        self.latency = None
        self.chainlink_feed = None
        self.twap_feed = None
        self.market_data = None
        self.api_check = ApiCheck()
        self.kraken_shadow = None
        self.kraken_bbo = None
        self.binance_spot_stream = None
        self.groq = None
        self.lab = None
        self.learner = None
        self.eth_fast = None
        self.eth_wallet = None
        self.eth_wallet4 = None
        self.eth_wallet2 = None
        self.feed_health = None
        self.research15 = None
        self.alt15 = None
        self.pair15_ws = None
        self.health = None
        self._active_report = None
        self._reportall_busy = False
        self._last_bridge_request = None
        self._last_prune = 0.
        self.price_source = BINANCE_WARNING
        self.bot = Bot(config.TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML,
                                                                  link_preview_is_disabled=True))
        self.dp = Dispatcher()
        self._hits = defaultdict(lambda: deque(maxlen=20))
        self._fails = defaultdict(list)
        self.dp.message.outer_middleware(Guard(self))
        self.register()

    @property
    def _thresholds_running(self):
        return self._active_report is not None and not self._active_report.done()

    async def _history_report(self, fn, *args, isolated=False, **kwargs):
        # A cancelled Telegram handler does not stop a running report worker.
        if self._thresholds_running:
            return "Отчёт уже рассчитывается. Дождитесь завершения и повторите команду."
        task = asyncio.create_task(fn(*args, **kwargs) if isolated else asyncio.to_thread(fn, *args, **kwargs))
        self._active_report = task

        def release(done):
            if self._active_report is done:
                self._active_report = None
            if not done.cancelled():
                done.exception()

        task.add_done_callback(release)
        return await asyncio.shield(task)

    def _source5_text(self, now):
        lines = ["BTC/ETH 5m · источники данных · PAPER",
                 "Binance и официальный Chainlink TWAP — разные источники; правила не меняются."]
        for title, feed in (("Chainlink spot", self.chainlink_feed), ("Chainlink TWAP 60s", self.twap_feed)):
            if feed is None:
                if getattr(self,"chainlink_explicitly_disabled",False):
                    lines.append(title + ": отключён (PAPER_CHAINLINK_ENABLED=0); данные не собираются")
                else:
                    lines.append(title + ": не настроен")
                continue
            health = feed.health(now)
            fresh = ", ".join(f"{a} {age:.2f}с" for a, age in sorted(health["fresh"].items())) or "нет"
            lines.append(f"{title}: {health['state']} · свежие: {fresh} · обновлений с запуска {health['count']} · "
                         f"переподключений {health['reconnects']}; последняя ошибка {health['last_error'] or 'нет'}")
        proxy60 = getattr(getattr(self,"binance_spot_stream",None),"proxy60",None)
        if proxy60 is None:
            lines.append("Binance Proxy60 BTC/ETH · выключено")
        else:
            for asset in ("BTC","ETH"):
                d = proxy60.health(asset,now); c=d['counts']
                lines.append(f"Binance {asset}/USDT Proxy60 · покрытие {d['coverage']}/60, фактических секунд {d['actual']}/60; "
                             f"возраст {d['age_ms']}мс, доставка {d['transport_ms']}мс; принято {c.get('accepted',0)}, "
                             f"отброшено {c.get('stale_invalid_or_duplicate',0)+c.get('invalid',0)+c.get('unordered',0)}, "
                             f"из них несвежие/будущие {c.get('stale_or_future',0)}, дубликаты ID {c.get('duplicate_id',0)}, нарушенный порядок {c.get('source_order',0)}, неверные {c.get('invalid_trade',0)}; "
                             f"разрывы ID {c.get('sequence_gap',0)}, сбросы {c.get('stream_reset',0)}, ошибки {c.get('internal_error',0)+c.get('snapshot_error',0)}.")
            lines.append(f"Некорректные сообщения aggTrade: {proxy60.parse_errors} (все символы, без отнесения к конкретному активу).")
            lines.append("Proxy60 — среднее закрытых 1с цен USDT, удержание только до 3с; не официальный USD Chainlink и не расчёт рынка.")
        kl60 = getattr(getattr(self,"binance_spot_stream",None),"kline60",None)
        if kl60 is not None:
            for asset in ("BTC","ETH"):
                d=kl60.health(asset,now);c=d['counts']
                lines.append(f"Binance {asset} Kline60 · покрытие {d['coverage']}/60, REST {d['rest_seconds']}/60; возраст {d['age_ms']}мс; "
                             f"WS {c.get('ws',0)}, REST {c.get('rest',0)}, пропуски {60-d['coverage']}, "
                             f"ошибки REST {c.get('rest_error',0)+c.get('rest_invalid',0)}, лимиты {c.get('rest_rate_limit',0)}, "
                             f"конфликты {c.get('conflict',0)}, устарело WS {c.get('stale_ws',0)}, разрывы соединения {c.get('disconnects',0)}.")
            lines.append(f"Kline60 · только закрытые 1s свечи, без заполнения; ошибки разбора {kl60.parse_errors}; не официальный Chainlink.")
        shadow = getattr(self, "kraken_shadow", None)
        if shadow is None:
            lines.append("Kraken BTC/USD · независимое наблюдение: выключено")
        else:
            obs = shadow.snapshot(now)
            spot = obs.get("latest_spot_usd")
            proxy = obs.get("proxy_twap60_usd")
            age = obs.get("source_age_s")
            transport = obs.get("transport_age_s")
            counts = obs.get("counts", {})
            # Report-only values, separate quote currencies and proxy limitations.
            lines.append(f"Kraken BTC/USD · {obs['status']} · свежая цена "
                         f"{spot:.2f} USD" if spot is not None else
                         f"Kraken BTC/USD · {obs['status']} · свежей цены нет")
            lines.append("  возраст источника " + (f"{age*1000:.0f}мс" if age is not None else "нет") +
                         "; получение − timestamp " + (f"{transport*1000:.0f}мс" if transport is not None else "нет") +
                         f"; принято {counts.get('ticks_accepted',0)}; соединений {counts.get('connection_attempts',0)}")
            lines.append(f"  Proxy 60с: {obs['coverage_seconds']}/60 секунд с наблюдениями; " +
                         (f"{proxy:.2f} USD" if proxy is not None else "недостаточно данных") +
                         "; это не официальный Chainlink TWAP и не вход.")
            source = getattr(self, "binance_spot_stream", None)
            tick = source.last_trade.get("BTC") if source is not None else None
            kraken_stamp = obs.get("source_timestamp")
            if (tick and spot is not None and kraken_stamp is not None and
                    0 <= now-tick[0] < 2 and abs(kraken_stamp-tick[0]) <= 1 and tick[1] > 0):
                lines.append(f"  Binance BTC/USDT {tick[1]:.2f}; разница USD/USDT "
                             f"{10000*(spot/tick[1]-1):+.2f} б.п.; только сопоставление близких меток.")
            else:
                lines.append("  Binance/Kraken: нет двух свежих сопоставимых цен.")
        bbo = getattr(self, "kraken_bbo", None)
        if bbo is None:
            lines.append("Kraken BBO midpoint · отдельный PAPER shadow: выключено")
        else:
            obs = bbo.snapshot(now)
            spot, proxy = obs.get("latest_spot_usd"), obs.get("proxy_twap60_usd")
            counts, age, lag = obs["counts"], obs["source_age_s"], obs["transport_age_s"]
            lines.append(f"Kraken BBO midpoint · {obs['status']} · " +
                         (f"{spot:.2f} USD" if spot is not None else "свежей цены нет"))
            lines.append(f"  BBO Proxy 60с: {obs['coverage_seconds']}/60 наблюдений; " +
                         (f"{proxy:.2f} USD" if proxy is not None else "недостаточно данных") +
                         "; без заполнения пропусков, не официальный Chainlink TWAP и не вход.")
            state_proxy=obs.get("state_twap60_usd")
            lines.append(f"  BBO Proxy состояния (новая метрика): {obs.get('state_coverage_s',0.):.1f}/60.0с; " +
                         (f"{state_proxy:.2f} USD" if state_proxy is not None else "недостаточно данных") +
                         "; время получения и удержание котировки максимум до 3с возраста, не 60 реальных обновлений и не Chainlink.")
            lines.append("  возраст " + (f"{age*1000:.0f}мс" if age is not None else "нет") +
                         "; доставка " + (f"{lag*1000:.0f}мс" if lag is not None else "нет") +
                         f"; принято {counts.get('ticks_accepted',0)}; соединений {counts.get('connection_attempts',0)}; "
                         f"разрывов {counts.get('disconnects',0)}; пропуски времени {counts.get('temporal_gaps',0)}; "
                         f"устарело {counts.get('stale_source',0)}; ошибочных {counts.get('malformed',0)}")
        if self.market_data is not None:
            health = self.market_data.sequence_health()
            lines.append(f"Стакан WS: с seq {health['tracked']} исходов, без seq {health.get('unsequenced',0)}, "
                         f"ожидают снимка {health.get('awaiting',health['pending'])} "
                         f"(восстановление {health['pending']}); обнаружено разрывов {health.get('gap',0)}, "
                         f"восстановлено {health.get('recovered',0)}, старых/повторных {health.get('duplicate',0)}. "
                         "До первого seq разрывы не обнаруживаются.")
            epoch=int(now)//300*300
            for asset in ("BTC", "ETH"):
                row=self.market_data.reference_opening(asset,epoch,now)
                value=f"{row[0]:.6f} (известен через {row[1]-epoch:.1f}с)" if row else "нет подтверждённого значения"
                lines.append(f"{asset} · официальный старт Gamma: {value}")
        lines.append("Состояние источников не является результатом стратегии. Реальных ордеров нет.")
        return "\n".join(lines)

    async def _latency_text(self, now):
        if self.latency is None:
            return "Сбор задержек ещё не запущен."
        rows = await asyncio.to_thread(self.db.signal_frame_rows, now - 7 * 86400)
        assets = self.settings.get("assets").split(",")
        return await asyncio.to_thread(latency.report, rows, self.latency.metrics_snapshot(), assets)

    # ---------- безопасность ----------
    def admin_id(self) -> int:
        return config.ADMIN_ID or int(self.db.state()["admin_id"] or 0)

    def rate_ok(self, uid: int) -> bool:
        now = time.time()
        if now-self._last_prune >= 60:
            self._last_prune = now
            for cache, ttl in ((self._hits, 10), (self._fails, 900)):
                for key in list(cache):
                    if not cache[key] or now - cache[key][-1] > ttl:
                        del cache[key]
        q = self._hits[uid]
        while q and now - q[0] > 10:
            q.popleft()
        if len(q) >= 6:
            return False
        q.append(now)
        return True

    def _setup_allowed(self, uid: int) -> bool:
        now = time.time()
        self._fails[uid] = [t for t in self._fails[uid] if now - t < 900]
        return len(self._fails[uid]) < 5

    async def notify(self, text: str, url: str | None = None, *, photo: bytes | None = None):
        admin = self.admin_id()
        if not admin:
            return False
        kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Открыть на Polymarket", url=url)]]) \
            if url else None
        if photo:
            try:
                await self.bot.send_photo(admin, BufferedInputFile(photo, filename="trade-report.png"),
                                          caption=text, reply_markup=kb)
                return True
            except Exception:
                log.exception("Не удалось отправить карточку сделки")
        try:
            await self.bot.send_message(admin, text, reply_markup=kb)
            return True
        except Exception:  # noqa: BLE001
            log.exception("Не удалось отправить уведомление")
            return False

    def bridge_report_rate_ok(self):
        now = time.monotonic()
        if self._last_bridge_request is not None and now - self._last_bridge_request < 300:
            return False
        self._last_bridge_request = now
        return True

    async def report_all(self, m: Message, *, bridge=False):
        # Only the direct peer needs exact reply correlation; human output is unchanged.
        reply = {"reply_parameters": ReplyParameters(message_id=m.message_id)} if bridge else {}
        if self._reportall_busy:
            return await m.answer("Сводный отчёт уже рассчитывается или отправляется.", **reply)
        self._reportall_busy = True
        try:
            now = int(time.time())
            report_started = time.monotonic()
            try:
                sections = await self._history_report(collect_isolated, self.db.path, now, isolated=True)
            except (OSError,ValueError,RuntimeError,asyncio.TimeoutError):
                log.exception("PAPER isolated report failed")
                return await m.answer("Сводный отчёт недоступен: ошибка расчёта. Данные не подставлены.", **reply)
            report_seconds = time.monotonic() - report_started
            if isinstance(sections, str):  # another report is still running
                return await m.answer(html.escape(sections), **reply)
            try:
                sections.append(("source5", "Текущее состояние после расчёта.\n" + self._source5_text(time.time())))
            except Exception:
                log.exception("PAPER report section failed: source5")
                sections.append(("source5", "Раздел недоступен: ошибка расчёта."))
            try:
                sections.append(("latency", f"Текущее состояние после расчёта. Сводный расчёт: {report_seconds:.2f}с "
                                 "(не задержка сделки).\n" + await self._latency_text(int(time.time()))))
            except Exception:
                log.exception("PAPER report section failed: latency")
                sections.append(("latency", "Раздел недоступен: ошибка расчёта."))
            for part in reportall.messages(sections, now):
                try:
                    await m.answer(part, **reply)
                except TelegramRetryAfter as exc:
                    # Telegram explicitly rejected this individual part. Never
                    # resend accepted parts or automatically retry other errors.
                    if not 0 <= exc.retry_after <= 60:
                        raise
                    await asyncio.sleep(exc.retry_after + 0.1)
                    await m.answer(part, **reply)
        finally:
            self._reportall_busy = False

    # ---------- команды ----------
    def register(self):
        d = self.dp

        @d.message(Command("start"))
        async def start(m: Message, command: CommandObject):
            uid = m.from_user.id
            if not self.admin_id():
                code = (command.args or "").strip()
                if (self._setup_allowed(uid) and config.ADMIN_SETUP_CODE and
                        hmac.compare_digest(code.encode(), config.ADMIN_SETUP_CODE.encode())):
                    self.db.set_admin(uid)
                    try:
                        await m.delete()  # убираем код из чата
                    except Exception:  # noqa: BLE001
                        pass
                    await m.answer("✅ Вы назначены администратором. Для надёжности закрепите ID в "
                                   f"TELEGRAM_ADMIN_ID: <code>{uid}</code>", reply_markup=MAIN_MENU)
                else:
                    self._fails[uid].append(time.time())
                return
            await m.answer("🧠 <b>Gallyam AI Poly</b> · режим PAPER, реальные ордера отключены.", reply_markup=MAIN_MENU)

        @d.message(Command("help"))
        @d.message(F.text == MENU_LABELS["help"])
        async def help_(m: Message):
            help_text = ("\n".join(f"/{c} — {t}" for c, t in COMMANDS) +
                           "\n\n/set ключ значение — любая настройка (см. /settings)\n"
                           "/papertest 300 3 — задать PAPER-баланс и ставку\n"
                           "/reset CONFIRM — обнулить paper-счёт")
            for part in reportall.split(help_text):
                await m.answer(html.escape(part), reply_markup=MAIN_MENU)

        @d.message(Command("status"))
        @d.message(F.text == MENU_LABELS["status"])
        async def status(m: Message):
            s, cfg = self.db.state(), self.settings.all()
            ago = time.time() - self.rt.last_cycle if self.rt.last_cycle else None
            lines = ["<b>Состояние:</b> " + ("⏸ ПАУЗА (сбор данных идёт)" if s["paused"] else "▶️ торговля активна") + " · PAPER",
                     f"Цикл: {f'{ago:.0f} с назад' if ago is not None else 'ещё не запускался'}",
                     f"Открыто: {len(self.db.open_trades())}/{cfg['max_open_trades']}",
                     self.price_source]
            if self.health and self.health.latest:
                lines.append(html.escape(self.health.latest))
            if cfg["max_loss_streak"] > 0:
                lines.append(LOSS_STREAK_WARNING)
            if self.rt.blocked:
                lines.append(f"Блок входов: {html.escape(self.rt.blocked)}")
            if self.rt.last_error and time.time() - self.rt.last_error_ts < 600:
                lines.append(f"⚠️ {html.escape(self.rt.last_error[:200])}")
            for a, v in self.rt.snap.items():
                lines.append(f"<b>{a}</b>: {html.escape(v)}")
            for a, ms in self.rt.signal_ms.items():
                lines.append(f"{a}: событие → решение {ms} мс")
            for a, v in self.rt.skip.items():
                lines.append(f"{a} пропуск: {html.escape(v)}")
            await m.answer("\n".join(lines))

        @d.message(Command("balance"))
        @d.message(F.text == MENU_LABELS["balance"])
        async def balance(m: Message):
            s = self.db.state()
            eq = self.db.equity()
            start = float(self.db.get_setting("_paper_test_start") or self.db.start_balance)
            await m.answer(f"Свободно: ${s['balance']:.2f}\nEquity: ${eq:.2f}\nСтарт: ${start:.2f} "
                           f"({eq - start:+.2f}$)")

        @d.message(Command("stats"))
        @d.message(F.text == MENU_LABELS["stats"])
        async def stats(m: Message):
            s = self.db.stats()
            n = s["n"]
            wr = s["wins"] / n * 100 if n else 0
            roi = s["pnl"] / s["staked"] * 100 if s["staked"] else 0
            await m.answer(f"Сделок: {n}\nПобед: {s['wins']} · Поражений: {s['losses']}\nWin rate: {wr:.1f}%\n"
                           f"P/L: ${s['pnl']:+.2f} · ROI на оборот: {roi:+.1f}%")

        @d.message(Command("trades"))
        @d.message(F.text == MENU_LABELS["trades"])
        async def trades(m: Message):
            rows = self.db.trades(10)
            out = []
            for x in rows:
                icon = {"OPEN": "🟡", "VOID": "⚪"}.get(x["status"], "✅" if (x["pnl"] or 0) > 0 else "❌")
                pnl = f"{x['pnl']:+.2f}$" if x["pnl"] is not None else "…"
                out.append(f"{icon} #{x['id']} {_local(x['opened_ts'])} {x['asset']} {x['side']} @ {x['entry']:.3f} → {pnl}")
            await m.answer("\n".join(out) or "Сделок пока нет.")

        @d.message(Command("open"))
        @d.message(F.text == MENU_LABELS["open"])
        async def open_(m: Message):
            rows = self.db.open_trades()
            await m.answer("\n".join(
                f"🟡 #{x['id']} {x['asset']} {x['side']} @ {x['entry']:.3f}, ${x['stake']:.2f}, "
                f"осталось {max(0, x['end_ts'] - time.time()):.0f} с" for x in rows) or "Открытых позиций нет.")

        @d.message(Command("calibration"))
        @d.message(F.text == MENU_LABELS["calibration"])
        async def calib(m: Message):
            await m.answer("<pre>" + html.escape(calibration.report(self.db.settled_probes(), self.settings.all())) + "</pre>")

        @d.message(Command("ai"))
        async def ai(m: Message):
            await m.answer(calibration.learning_report(self.db.settled_probes()))

        @d.message(Command("timing"))
        async def timing(m: Message):
            now = int(time.time())
            cfg = self.settings.all()
            data = self.db.timing_report_data(now - 7 * 86400, now + 300)
            text = timing_report(*data, cfg["early_entry_seconds"], cfg["min_elapsed"])
            await m.answer(text)

        @d.message(Command("edge"))
        async def edge_report(m: Message):
            assets = self.settings.get("assets").split(",")
            output = await self._history_report(edge.report, self.db.path, int(time.time()), assets)
            chunk = ""
            for line in output.splitlines(keepends=True):
                escaped = html.escape(line)
                if chunk and len(chunk) + len(escaped) > 3700:
                    await m.answer(chunk)
                    chunk = ""
                chunk += escaped
            if chunk:
                await m.answer(chunk)

        @d.message(Command("adapt"))
        async def adaptive_report(m: Message):
            rows = await asyncio.to_thread(self.db.eth_fast_rows, int(time.time()) - config.ETH_TRAIN_SECONDS)
            model = self.eth_fast.adaptive if self.eth_fast else None
            training = model.training_status() if model else "Обучение не запущено."
            output = "\n".join([training, *adaptive_eth.summary(rows, edge.STAKE)])
            await m.answer(html.escape(output))

        @d.message(Command("ethfast"))
        async def eth_fast_report(m: Message):
            if self.eth_fast is None:
                return await m.answer("Замер ETH не запущен.")
            rows = await asyncio.to_thread(self.db.eth_fast_rows, int(time.time()) - 7 * 86400)
            output = eth_fast.report(rows, self.eth_fast.windows, self.learner.eth_weights() is not None)
            await m.answer(html.escape(output))

        @d.message(Command("learn"))
        async def learn_report(m: Message):
            if self.learner is None:
                return await m.answer("Самообучение не запущено.")
            chunk = ""
            for line in self.learner.report().splitlines(keepends=True):
                escaped = html.escape(line)
                if chunk and len(chunk) + len(escaped) > 3700:
                    await m.answer(chunk)
                    chunk = ""
                chunk += escaped
            if chunk:
                await m.answer(chunk)

        @d.message(Command("groq"))
        async def groq_report(m: Message):
            since = int(time.time()) - 7 * 86400
            rows, *older = await asyncio.gather(*(
                asyncio.to_thread(self.db.groq_review_rows, since, version, groq_review.MODEL)
                for version in (groq_review.VERSION, *groq_review.LEGACY_VERSIONS)
            ))
            output = groq_review.report(rows, self.groq is not None,
                                        self.groq.dropped if self.groq else 0, legacy_count=sum(map(len, older)))
            chunk = ""
            for line in output.splitlines(keepends=True):
                escaped = html.escape(line)
                if chunk and len(chunk) + len(escaped) > 3700:
                    await m.answer(chunk)
                    chunk = ""
                chunk += escaped
            if chunk:
                await m.answer(chunk)

        @d.message(Command("paper15"))
        async def paper15_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await asyncio.to_thread(self.research15.report)
            await m.answer(html.escape(output))

        @d.message(Command("paper15model"))
        async def paper15model_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(unified15.report, self.research15.path)
            await m.answer(html.escape(output))

        @d.message(Command("impulse15", "impulse15_two"))
        async def impulse15_report(m: Message, command: CommandObject):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(impulse15.report, self.research15.path,
                                             endpoints=command.command == "impulse15_two")
            await m.answer(html.escape(output))

        @d.message(Command("impulse15_audit"))
        async def impulse15_audit_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(impulse15_audit.report, self.research15.path)
            await m.answer(html.escape(output))

        @d.message(Command("late15_book", "late15_timing", "late15_timing_start", "late15_timing_stop"))
        async def late15_timing_handler(m: Message, command: CommandObject):
            late = getattr(self.research15, "late", None)
            if late is None:
                return await m.answer("Сравнение Late15 недоступно.")
            if command.command == "late15_book":
                output = await self._history_report(late.book_report)
            elif command.command == "late15_timing":
                output = await self._history_report(late.timing_report)
            else:
                if (not m.from_user or m.chat.type != "private" or m.from_user.id != self.admin_id()):
                    return
                output = await asyncio.to_thread(late.toggle_timing, command.command.endswith("_start"))
            await m.answer(html.escape(output))

        @d.message(Command("alt15"))
        async def alt15_report(m: Message):
            if self.alt15 is None:
                return await m.answer("Наблюдение SOL и DOGE не подключено.")
            output = await self._history_report(self.alt15.report)
            await m.answer(html.escape(output))

        @d.message(Command("vol5"))
        async def vol5_report(m: Message):
            output = await self._history_report(vol5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("cal5"))
        async def cal5_report(m: Message):
            output = await self._history_report(cal5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("btcreverse5"))
        async def btcreverse5_report(m: Message):
            output = await self._history_report(reverse5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("adaptive5"))
        async def adaptive5_report(m: Message):
            output = await self._history_report(adaptive5.report, self.db.path, int(time.time()))
            # Telegram has a 4096 character limit; preserve full report.
            part = ""
            for line in output.splitlines():
                if len(html.escape(part + line)) > 3500:
                    await m.answer(html.escape(part.rstrip()))
                    part = ""
                part += line + "\n"
            if part:
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("bounce5"))
        async def bounce5_report(m: Message):
            output = await self._history_report(bounce5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("mirror5"))
        async def mirror5_report(m: Message):
            selected = (getattr(m, 'text', None) or '').partition(' ')[2].strip()
            output = await self._history_report(mirror5.report, self.db.path, int(time.time()), selected)
            await m.answer(html.escape(output))

        @d.message(Command("chart5"))
        async def chart5_report(m: Message):
            output = await self._history_report(chart5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("fill5audit"))
        async def fill5audit_report(m: Message):
            output = await self._history_report(fill5audit.report, self.db.path, int(time.time()))
            part = ""
            for line in output.splitlines():
                if len(html.escape(part + line)) > 3500:
                    await m.answer(html.escape(part.rstrip()))
                    part = ""
                part += line + "\n"
            if part:
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("combined5"))
        async def combined5_report(m: Message):
            output = await self._history_report(combined5.report, self.db.path, int(time.time()))
            part = ""
            for line in output.splitlines():
                if len(html.escape(part + line)) > 3500:
                    await m.answer(html.escape(part.rstrip()))
                    part = ""
                part += line + "\n"
            if part:
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("quality5"))
        async def quality5_report(m: Message):
            output = await self._history_report(fresh5.report, self.db.path, int(time.time()))
            part = ""
            for line in output.splitlines():
                if len(html.escape(part + line)) > 3500:
                    await m.answer(html.escape(part.rstrip()))
                    part = ""
                part += line + "\n"
            if part:
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("source5"))
        async def source5_report(m: Message):
            await m.answer(html.escape(self._source5_text(time.time())))

        @d.message(Command("diagnostics5"))
        async def diagnostics5_report(m: Message):
            output = await self._history_report(diagnostics5.report, self.db.path, int(time.time()))
            for part in reportall.split(output):
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("triple5"))
        async def triple5_report(m: Message):
            output = await self._history_report(triple5.report, self.db.path, int(time.time()))
            for part in reportall.split(output):
                await m.answer(html.escape(part.rstrip()))

        @d.message(Command("reportall"))
        async def reportall_report(m: Message):
            return await self.report_all(m)

        @d.message(Command("mirror5wide"))
        async def mirror5wide_report(m: Message):
            output = await self._history_report(mirror5wide.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("ethbounce5"))
        async def ethbounce5_report(m: Message):
            output = await self._history_report(eth_bounce5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("calm5"))
        async def calm5_report(m: Message):
            output = await self._history_report(calm5.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("calm5audit"))
        async def calm5audit_report(m: Message):
            output = await self._history_report(calm5_audit.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("btc5sessions"))
        async def btc5sessions_report(m: Message):
            output = await self._history_report(reverse5_sessions.report, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("depth15"))
        async def depth15_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15m не подключён.")
            output = await self._history_report(maker15.report, self.research15)
            await m.answer(html.escape(output))

        @d.message(Command("late15_capacity"))
        async def late15_capacity_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(late15_capacity.report, self.research15.path)
            await m.answer(html.escape(output))

        @d.message(Command("late15"))
        async def late15_report(m: Message):
            late = getattr(self.research15, "late", None)
            if late is None:
                return await m.answer("Поздний PAPER 15m недоступен.")
            output = await self._history_report(late.report)
            await m.answer(html.escape(output))

        @d.message(Command("late15_start", "late15_stop", "late15_twap_start", "late15_twap_stop"))
        async def late15_toggle(m: Message, command: CommandObject):
            if (not m.from_user or m.chat.type != "private" or m.from_user.id != self.admin_id()):
                return
            late = getattr(self.research15, "late", None)
            if late is None:
                return await m.answer("Поздний PAPER 15m недоступен.")
            name = command.command.lower()
            toggle = late.toggle_probe if name.startswith("late15_twap_") else late.toggle
            output = await asyncio.to_thread(toggle, name.endswith("_start"))
            await m.answer(html.escape(output))

        @d.message(Command("lag15", "lag15_start", "lag15_stop"))
        async def lag15_report(m: Message, command: CommandObject):
            wallet = getattr(self.research15, "lag_wallet", None)
            if wallet is None:
                return await m.answer("Счёт BTC + ETH 15m PAPER недоступен.")
            name = command.command.lower()
            if name == "lag15_start" and not self.research15.enabled:
                return await m.answer("Сбор 15m выключен.")
            output = await asyncio.to_thread(wallet.report if name == "lag15" else
                                             lambda: wallet.toggle(name == "lag15_start"))
            await m.answer(html.escape(output))

        @d.message(Command("eth15_chainlink", "eth15_twap"))
        async def eth15_chainlink_report(m: Message, command: CommandObject):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(eth15_chainlink.report, self.research15.path,
                                             twap=command.command == "eth15_twap")
            await m.answer(html.escape(output))

        @d.message(Command("eth15_forward"))
        async def eth15_forward_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(eth15_forward.report, self.research15.path)
            await m.answer(html.escape(output))

        @d.message(Command("eth15_exit"))
        async def eth15_exit_report(m: Message):
            wallet = getattr(self.research15, "wallet", None)
            if wallet is None:
                return await m.answer("Счёт ETH 15m недоступен.")
            output = await self._history_report(eth15_exit.report, self.research15.path, wallet.path)
            await m.answer(html.escape(output))

        @d.message(Command("cross15"))
        async def cross15_report(m: Message):
            await m.answer(html.escape(await cross15.report()))

        @d.message(Command("eth15_exit_fixed"))
        async def eth15_exit_fixed_report(m: Message):
            wallet = getattr(self.research15, "wallet", None)
            if wallet is None:
                return await m.answer("Счёт ETH 15m недоступен.")
            output = await self._history_report(eth15_exit_fixed.report, wallet)
            await m.answer(html.escape(output))

        @d.message(Command("eth15", "eth15_start", "eth15_stop", "eth15_audit"))
        async def eth15_wallet_report(m: Message, command: CommandObject):
            wallet = getattr(self.research15, "wallet", None)
            if wallet is None:
                return await m.answer("Счёт ETH 15m недоступен.")
            name = command.command.lower()
            if name == "eth15_start" and not self.research15.enabled:
                return await m.answer("Сбор 15m выключен.")
            action = {"eth15": wallet.report, "eth15_audit": wallet.audit}.get(name)
            if action is None:
                action = lambda: wallet.toggle(name == "eth15_start")
            output = await asyncio.to_thread(action)
            await m.answer(html.escape(output))

        @d.message(Command("paper15arb"))
        async def paper15arb_report(m: Message):
            if self.research15 is None:
                return await m.answer("Журнал 15 минут не подключён.")
            output = await self._history_report(pair15.report, self.research15.path)
            await m.answer(html.escape(output))

        @d.message(Command("paper15ws"))
        async def paper15ws_report(m: Message):
            if self.pair15_ws is None:
                return await m.answer("WebSocket-журнал 15 минут не подключён.")
            output = await asyncio.to_thread(self.pair15_ws.report)
            await m.answer(html.escape(output))

        @d.message(Command("feeds"))
        async def feed_report(m: Message):
            if self.feed_health is None:
                return await m.answer("Мониторинг ETH PAPER недоступен.")
            await m.answer(html.escape(self.feed_health.report()))

        @d.message(Command("btcfilters"))
        async def btc_filter_report(m: Message):
            output = await self._history_report(btc_filters.report, self.db.path, int(time.time()), self.settings.all())
            await m.answer(html.escape(output))

        @d.message(Command("eththresholds", "ethmodels", "ethprices", "ethpace", "btcpapercheck", "ethdepth", "papercombo",
                           "papercombocost", "papersignal", "papercandidate"))
        async def eth_threshold_report(m: Message, command: CommandObject):
            compare = {"ethmodels": eth_models.report, "ethprices": eth_prices.report,
                       "eththresholds": eth_thresholds.report, "ethpace": eth_pace.report,
                       "btcpapercheck": btc_band.report, "ethdepth": eth_depth.report,
                       "papercombo": paper_combo.report, "papercombocost": paper_combo.cost_report,
                       "papersignal": paper_signal.report, "papercandidate": paper_candidate.report}[command.command.lower()]
            output = await self._history_report(compare, self.db.path, int(time.time()))
            await m.answer(html.escape(output))

        @d.message(Command("ethpaper", "ethpaper_start", "ethpaper_stop",
                           "ethpaper4", "ethpaper4_start", "ethpaper4_stop",
                           "ethpaper2", "ethpaper2_start", "ethpaper2_stop", "ethpaper2_trades"))
        async def eth_wallet_command(m: Message, command: CommandObject):
            name = command.command.lower()
            wallet = {"ethpaper": self.eth_wallet, "ethpaper4": self.eth_wallet4,
                      "ethpaper2": self.eth_wallet2}[name.split("_", 1)[0]]
            if wallet is None:
                return await m.answer("Отдельный счёт ETH PAPER недоступен.")
            if name == "ethpaper2_trades":
                output = await asyncio.to_thread(wallet.trades_report)
                return await m.answer(html.escape(output), link_preview_options=LinkPreviewOptions(is_disabled=True))
            if name.endswith("_start"):
                if "ETH" not in self.settings.get("assets").split(","):
                    return await m.answer("Для теста ETH должен быть включён в сборе данных.")
                output = await asyncio.to_thread(wallet.start, int(time.time()))
            elif name.endswith("_stop"):
                output = await asyncio.to_thread(wallet.stop)
            else:
                output = await asyncio.to_thread(wallet.report)
            await m.answer(html.escape(output))

        @d.message(Command("lab"))
        async def lab_status(m: Message):
            if self.lab is None:
                return await m.answer("Лаборатория выключена. Нужны Groq и ETH в настройках при запуске.")
            await m.answer(html.escape(await self.lab.status()))

        @d.message(Command("lab_approve", "lab_stop"))
        async def lab_decision(m: Message, command: CommandObject):
            if self.lab is None:
                return await m.answer("Лаборатория не запущена.")
            raw = (command.args or "").strip()
            if not (raw.isascii() and raw.isdecimal() and len(raw) <= 12):
                return await m.answer("Укажи номер: /lab_approve 1 или /lab_stop 1.")
            ident = int(raw)
            if command.command.lower() == "lab_approve":
                accepted = await asyncio.to_thread(self.lab.store.approve, ident, int(time.time()))
                return await m.answer(
                    f"Тест #{ident} одобрен. Начнётся со следующего окна ETH. Пауза и баланс не меняются."
                    if accepted else "Этот тест не ждёт одобрения. Проверь /lab.")
            stopped = await asyncio.to_thread(self.lab.store.stop, ident)
            await m.answer(f"Тест #{ident} остановлен." if stopped else "Нет такого активного предложения или теста.")

        @d.message(Command("ordercheck"))
        async def order_check_report(m: Message):
            if m.forward_origin or m.via_bot:
                return
            from .order_preview import self_check
            await m.answer(html.escape(self_check()))

        @d.message(Command("apicheck"))
        async def api_check_report(m: Message):
            if m.forward_origin or m.via_bot:
                return
            await m.answer(html.escape(await self.api_check.report(self.market_data)))

        @d.message(Command("latency"))
        async def latency_report(m: Message):
            await m.answer(html.escape(await self._latency_text(int(time.time()))))

        @d.message(Command("settings"))
        @d.message(F.text == MENU_LABELS["settings"])
        async def settings(m: Message):
            cfg = self.settings.all()
            lines = ["<b>Настройки</b> (изменить: /set ключ значение)"]
            lines.extend(f"<code>{k}</code> = <b>{cfg[k]}</b> — {html.escape(s.help)}" for k, s in SPECS.items())
            if cfg["max_loss_streak"] > 0:
                lines.append(LOSS_STREAK_WARNING)
            await m.answer("\n".join(lines))

        async def apply(m: Message, key: str, raw: str):
            try:
                v = self.settings.set(key, raw)
            except ValueError as e:
                return await m.answer(f"❌ {html.escape(str(e))}")
            warn = "\n⚠️ Ставка выше 10% — высокий риск быстрой просадки." if key == "stake_percent" and v > 10 else ""
            await m.answer(f"✅ <code>{key}</code> = <b>{v}</b>{warn}")

        @d.message(Command("set"))
        async def set_(m: Message, command: CommandObject):
            parts = (command.args or "").split(maxsplit=1)
            if len(parts) != 2:
                return await m.answer("Формат: /set ключ значение (список — /settings)")
            await apply(m, parts[0].strip().lower(), parts[1])

        @d.message(Command("setstake"))
        async def setstake(m: Message, command: CommandObject):
            if not command.args:
                return await m.answer("Формат: /setstake 5  (процент свободного баланса на сделку)")
            await apply(m, "stake_percent", command.args)

        @d.message(Command("pause"))
        async def pause(m: Message):
            self.db.pause(True)
            await m.answer("⏸ Торговля остановлена (сбор данных продолжается).")

        @d.message(Command("resume"))
        async def resume(m: Message):
            self.db.put_setting("_streak_reset", self.db.max_closed_id())
            self.db.pause(False)
            from . import risk
            now = time.time()
            if not risk.main_loss_guard(self.db,now).permits(int(now*1000)):
                await m.answer("Ручная пауза снята. Защита после пяти убытков сохраняется до завтра; сбор данных продолжается.")
            else:
                await m.answer("▶️ Торговля возобновлена.")

        @d.message(Command("papertest"))
        async def papertest(m: Message, command: CommandObject):
            parts = (command.args or "").split()
            if len(parts) != 2:
                await m.answer("Формат: /papertest 300 3 (баланс в долларах и ставка в процентах)")
                return
            try:
                balance = round(float(parts[0].replace(",", ".")), 2)
                percent = parse("stake_percent", parts[1])
                stake = balance * percent / 100
                if not math.isfinite(balance) or not 0 < balance <= 1_000_000 or stake < 0.5:
                    raise ValueError("Начальная ставка должна быть от $0.50, баланс — до $1 млн.")
            except ValueError as exc:
                await m.answer(f"Проверь сумму и процент. {html.escape(str(exc))}")
                return

            min_stake = min(self.settings.get("min_stake_usd"), 1.0, stake)
            if not self.db.set_paper_test(balance, percent, min_stake):
                await m.answer("Дождись расчёта открытых позиций и повтори команду.")
                return
            await m.answer(f"✅ PAPER: баланс ${balance:.2f}, ставка {percent:g}% "
                           f"(сейчас ${stake:.2f}), минимум ${min_stake:.2f}. История сохранена.")

        @d.message(Command("reset"))
        async def reset(m: Message, command: CommandObject):
            if (command.args or "").strip() != "CONFIRM":
                return await m.answer("Это удалит все сделки и вернёт баланс к стартовому. Подтвердите: /reset CONFIRM")
            await m.answer("✅ Paper-счёт сброшен." if self.db.reset() else "Сначала дождитесь закрытия открытых сделок.")

    async def run(self):
        await self.bot.set_my_commands([BotCommand(command=c, description=t) for c, t in COMMANDS])
        await self.notify("🚀 Gallyam AI Poly запущен (PAPER).")
        await self.dp.start_polling(self.bot, allowed_updates=["message"])
