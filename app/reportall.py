"""One read-only report for the active five-minute PAPER trials.

Each section delegates to the original report with one shared cutoff. No replay
parameters or balances are changed; independent portfolio results remain separate.
"""
from __future__ import annotations

import html
import logging
from .report_decode import report_cache
from . import filtered_forward, regime_forward5, cross_asset_adaptive5, paper_adaptive_forward5
from datetime import datetime

from . import btc_control_resume5, btc_fresh_resume5, eth_fresh_reversal5, guard_compare5, paper_epoch5, stake_compare5, ask_growth5, market_flow5, adaptive5, bounce5, chart5, chart5_price, combined5, diagnostics5, eth_bounce5, fill5audit, fresh5, mirror5, mirror5wide, protected_resume5, triple5, vol5, fast_chart5, bid_quality5, eth_chart_relax5, btc_fresh_reversal5, entry_health5, paired_chart5, loss_guard5, proxy_chart5, smart_window5

log = logging.getLogger(__name__)

# Keep the original report functions as the source of truth. This list contains
# the active forward tests; expired sessions/Calm/48-hour tests stay separate.
REPORTS = (
    ("quality5", fresh5),
    ("combined5", combined5),
    ("bounce5", bounce5),
    ("ethbounce5", eth_bounce5),
    ("chart5", chart5),
    ("fill5audit", fill5audit),
    ("mirror5", mirror5),
    ("mirror5wide", mirror5wide),
    ("adaptive5", adaptive5),
    ("diagnostics5", diagnostics5),
    ("triple5", triple5),
    ("chart5price", chart5_price),
)


def collect(path, now):
    with report_cache():
        return _collect(path, now)

def _collect(path, now):
    """Sequential reads in the existing bounded report worker, never parallel replays."""
    sections = []
    for name, module in REPORTS:
        try:
            body = module.report(path, now)
            # Keep the new forward portfolio within the existing private
            # Gallyam Connect allow-listed bounce5 section.
            if name == "bounce5":
                try:
                    body += "\n\n" + protected_resume5.report(path, now)
                except Exception:
                    log.exception("PAPER protected resume report failed")
                    body += "\n\nПовтор защищённого разворота недоступен: ошибка расчёта."
            if name == "chart5":
                if now >= paper_epoch5.START:
                    body = "\n".join(paper_epoch5.header(now)) + "\n\n" + body
                try:
                    body += "\n\n" + fast_chart5.report(path, now)
                except Exception:
                    log.exception("PAPER fast confirmation report failed")
                    body += "\n\nБыстрое подтверждение недоступно: ошибка расчёта."
                if now >= bid_quality5.START:
                    try:
                        body += "\n\n" + bid_quality5.report(path, now)
                    except Exception:
                        log.exception("PAPER bid quality report failed")
                        body += "\n\nКачество bid недоступно: ошибка расчёта."
                if now >= eth_chart_relax5.START:
                    try:
                        body += "\n\n" + eth_chart_relax5.report(path,now)
                    except Exception:
                        log.exception("PAPER ETH one-candle report failed")
                        body += "\n\nСравнение ETH одной свечи недоступно: ошибка расчёта."
                if now >= btc_fresh_reversal5.START:
                    try:
                        body += "\n\n" + btc_fresh_reversal5.report(path,now)
                    except Exception:
                        log.exception("PAPER BTC fresh reversal report failed")
                        body += "\n\nСвежий защищённый разворот недоступен: ошибка расчёта."
                    try:
                        body += "\n\n" + entry_health5.report(path,now)
                    except Exception:
                        log.exception("PAPER entry health audit failed")
                        body += "\n\nВоронка входов недоступна: ошибка расчёта."
                if now >= paired_chart5.START:
                    try:
                        body += "\n\n" + paired_chart5.report(path,now)
                    except Exception:
                        log.exception("PAPER BTC/ETH paired report failed")
                        body += "\n\nОбщий BTC/ETH недоступен: ошибка расчёта."
                if now >= proxy_chart5.START:
                    try:
                        body += "\n\n" + proxy_chart5.report(path,now)
                    except Exception:
                        log.exception("PAPER Binance Proxy60 report failed")
                        body += "\n\nBinance Proxy60 недоступен: ошибка расчёта."
            if name == "chart5" and now >= market_flow5.START:
                try:
                    body += "\n\n" + market_flow5.report(path,now)
                except Exception:
                    log.exception("PAPER market flow report failed")
                    body += "\n\nПроверка потока недоступна: ошибка расчёта."
            if name == "chart5" and now >= smart_window5.START:
                try:
                    body += "\n\n" + smart_window5.report(path,now)
                except Exception:
                    log.exception("Smart Window PAPER report failed")
                    body += "\n\nSmart Window PAPER недоступен: ошибка расчёта."
            if name == "chart5" and now >= ask_growth5.START:
                try:
                    body += "\n\n" + ask_growth5.report(path,now)
                except Exception:
                    log.exception("PAPER ask growth comparison failed")
                    body += "\n\nТест роста ask недоступен: ошибка расчёта."
            if name == "chart5" and now >= stake_compare5.START:
                try:
                    body += "\n\n" + stake_compare5.report(path,now)
                except Exception:
                    log.exception("PAPER stakes comparison failed")
                    body += "\n\nPAPER сравнение размеров ставки недоступно: ошибка расчёта."
            if name == "chart5" and now >= guard_compare5.START:
                try:
                    body += "\n\n" + guard_compare5.report(path,now)
                except Exception:
                    log.exception("PAPER isolated 1% daily protection comparison failed")
                    body += "\n\nСравнение PAPER 1% и дневной защиты недоступно: ошибка расчёта."
            if name == "chart5" and now >= eth_fresh_reversal5.START:
                try:
                    body += "\n\n" + eth_fresh_reversal5.report(path,now)
                except Exception:
                    log.exception("PAPER ETH fresh reversal comparison failed")
                    body += "\n\nНовые ETH PAPER тесты недоступны: ошибка расчёта."
            if name == "chart5" and now >= btc_fresh_resume5.START:
                try:
                    body += "\n\n" + btc_fresh_resume5.report(path,now)
                except Exception:
                    log.exception("PAPER BTC continuation report failed")
                    body += "\n\nПродолжение BTC PAPER недоступно: ошибка расчёта."
            if name == "chart5" and now >= btc_control_resume5.START:
                try:
                    body += "\n\n" + btc_control_resume5.report(path,now)
                except Exception:
                    log.exception("PAPER BTC control continuation failed")
                    body += "\n\nНовый BTC контроль недоступен: ошибка расчёта."
            if not isinstance(body, str) or not body.strip():
                raise ValueError("empty report")
            if now >= loss_guard5.START and name == "chart5" and now < paper_epoch5.START:
                body += ("\n\nЕдиная защита PAPER с " + loss_guard5.STAMP + ": все действующие отдельные 5m-портфели "
                         "дополнительно приостанавливаются до следующего местного дня после 5 подряд отрицательных закрытых результатов. "
                         "Нулевой результат прерывает серию; открытые/нерассчитанные не считаются. "
                         "Прежние лимиты и архивы сохранены; существовавшие тесты защиты 5 убытков продолжают прежний учёт.")
        except Exception:
            log.exception("PAPER report section failed: %s", name)
            body = "Раздел недоступен: ошибка расчёта. Результаты не подставлены."
        sections.append((name, body))
    if now >= filtered_forward.START:
        try:
            sections.append(("filtered_forward", filtered_forward.report(path,now)))
        except Exception:
            log.exception("PAPER filtered forward report failed")
            sections.append(("filtered_forward", "Раздел недоступен: ошибка расчёта."))
    if now >= regime_forward5.START:
        try:
            sections.append(("regime_forward5", regime_forward5.report(path,now)))
        except Exception:
            log.exception("PAPER adaptive regime forward report failed")
            sections.append(("regime_forward5", "Раздел недоступен: ошибка расчёта."))
    if now >= cross_asset_adaptive5.START:
        try:
            sections.append(("cross_asset_adaptive5", cross_asset_adaptive5.report(path,now)))
        except Exception:
            log.exception("PAPER cross-asset adaptive report failed")
            sections.append(("cross_asset_adaptive5", "Раздел недоступен: ошибка расчёта."))
    if now * 1000 >= paper_adaptive_forward5.parse_time(paper_adaptive_forward5.TRIAL_START):
        try:
            sections.append(("paper_adaptive_forward5", paper_adaptive_forward5.report(path, now)))
        except Exception:
            log.exception("PAPER adaptive forward report failed")
            sections.append(("paper_adaptive_forward5", "Раздел недоступен: ошибка расчёта."))
    return sections


def _units(text: str) -> int:
    # Conservative limit even after HTML escaping and for astral Unicode.
    return len(html.escape(text).encode('utf-16-le')) // 2


def split(text: str, limit: int = 3200) -> list[str]:
    """Preserve every line, including an unexpectedly long individual line."""
    if limit < 6:
        raise ValueError('limit too small')
    parts, current = [], ''
    for line in text.splitlines(keepends=True):
        if current and _units(current + line) > limit:
            parts.append(current)
            current = ''
        if _units(line) <= limit:
            current += line
            continue
        for char in line:
            if _units(current + char) > limit:
                parts.append(current)
                current = ''
            current += char
    if current:
        parts.append(current)
    return parts


def messages(sections, now):
    """Number all parts, preserving complete individual reports in chat/archive."""
    stamp = datetime.fromtimestamp(now, vol5.LOCAL).strftime('%d.%m %H:%M:%S')
    parts = []
    for name, body in sections:
        section = split(body)
        parts.extend(f'/{name} · {i}/{len(section)}\n{part}' for i, part in enumerate(section, 1))
    return [html.escape(f'Gallyam AI PolyMarket · PAPER\n/reportall · {stamp} Челябинск · {index}/{len(parts)}\n'
                        'Отдельные портфели, не складывать. Реальных ордеров нет.\n\n' + part.rstrip())
            for index, part in enumerate(parts, 1)]
