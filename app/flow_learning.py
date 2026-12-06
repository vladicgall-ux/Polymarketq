"""New ETH hypothesis: market baseline plus public spot trade flow. PAPER only."""
import math

from . import edge, oracle_learning as learning


SNAPSHOT_REJECTS = (
    "нет снимков ETH",
    "нет пригодного снимка в период входа",
    "нет свежего потока сделок ETH",
    "не пройден спот-фильтр или нет его замера",
    "неизвестна комиссия",
    "нет свежих котировок обеих сторон",
    "нет глубины в стакане",
    "нет замера BTC для сопоставимости",
)


def snapshot(window, *, with_btc=False):
    return snapshot_diagnostics(window, with_btc=with_btc)[0]


def snapshot_diagnostics(window, *, with_btc=False):
    """Report the furthest data check reached in any snapshot, not an assumed outage."""
    furthest = 0
    for i, row in enumerate(window):
        f = row["features"]
        if not edge.usable(row):
            furthest = max(furthest, 1)
            continue
        flow = f.get("binance_flow")
        if not isinstance(flow, dict):
            furthest = max(furthest, 2)
            continue
        imbalance, count = flow.get("imbalance"), flow.get("trades")
        if (not isinstance(imbalance, (float, int)) or not -1 <= imbalance <= 1
                or type(count) is not int or count < 5):
            furthest = max(furthest, 2)
            continue
        if f.get("spot_guard") is not False:
            furthest = max(furthest, 3)
            continue
        if edge.fee_schedule(row) is None:
            furthest = max(furthest, 4)
            continue
        if not all(edge.quote_is_fresh(row, side) for side in ("up", "down")):
            furthest = max(furthest, 5)
            continue
        up, down = edge.levels(row, "up"), edge.levels(row, "down")
        if not up or not down:
            furthest = max(furthest, 6)
            continue
        up_ask, down_ask = min(up)[0], min(down)[0]
        market = up_ask / (up_ask + down_ask)
        activity = min(math.log1p(count) / 5, 1)
        features = (1., imbalance, imbalance * activity, imbalance * abs(2 * market - 1))
        if with_btc:
            impulse = f.get("btc_impulse_bps")
            if not isinstance(impulse, (int, float)) or not math.isfinite(impulse):
                furthest = max(furthest, 7)
                continue
            features += (learning.clip(impulse / 5, 2),)
        return (i, row, market, features), None
    return None, SNAPSHOT_REJECTS[furthest]


def report(windows):
    # Old rows without flow are never used as examples. Test only later windows.
    n, checked, results = learning.evaluate(windows, snapshot_fn=snapshot, forward_since=0)
    market, flow = results
    lines = [f"ETH · поток сделок Binance · пригодных окон: {n} · проверка: {checked}."]
    if checked < learning.MIN_TEST:
        lines.append(f"Для первого сравнения: {learning.MIN_TRAIN} ранних закрытых окон "
                     f"и {learning.MIN_TEST} следующих с парным прогнозом.")
        return lines
    scores = [m["brier"] / checked for m in results]
    lines.append(f"Brier: стакан {scores[0]:.4f} · стакан + поток {scores[1]:.4f} (меньше лучше).")
    pnl = flow["forward_pnl"]
    lines.append(f"5 с/+2¢ с комиссией: стакан {len(market['forward_pnl'])}/{market['forward_signals']} входов; "
                 f"стакан + поток {len(pnl)}/{flow['forward_signals']}.")
    if pnl:
        lines.append(f"Стакан + поток: P/L ${sum(pnl):+.2f} · ROI {sum(pnl)/(edge.STAKE*len(pnl)):+.1%}.")
    misses = flow["forward_misses"]
    if misses:
        lines.append("Пропуски: " + "; ".join(f"{r}: {n}" for r, n in misses.most_common()) + ".")
    return lines


def btc_snapshot(window):
    return snapshot(window, with_btc=True)


def btc_report(windows):
    n, checked, results = learning.evaluate(
        windows, snapshot_fn=btc_snapshot, forward_since=0, baseline_features=4)
    lines = [f"ETH · импульс BTC · пригодных окон: {n} · проверка: {checked}."]
    if checked < learning.MIN_TEST:
        lines.append(f"Нужно {learning.MIN_TRAIN} ранних закрытых окон и {learning.MIN_TEST} следующих.")
        return lines
    base, candidate = [m["brier"] / checked for m in results]
    lines.append(f"Brier: стакан + поток ETH {base:.4f} · с BTC {candidate:.4f} "
                 f"· разница {candidate - base:+.4f} (меньше лучше).")
    lines.append("Симуляция: $10, 5 с/+2¢ сверх базового проскальзывания, с комиссией.")
    for name, result in zip(("Без BTC", "С BTC"), results):
        pnls = result["forward_pnl"]
        text = f"{name}: {len(pnls)}/{result['forward_signals']} входов"
        if pnls:
            total = peak = drawdown = 0.0
            for pnl in pnls:
                total += pnl
                peak = max(peak, total)
                drawdown = max(drawdown, peak - total)
            text += f" · P/L ${total:+.2f} · ROI {total/(edge.STAKE*len(pnls)):+.1%} · просадка ${drawdown:.2f}"
        lines.append(text)
    return lines
