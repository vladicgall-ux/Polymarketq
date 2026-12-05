"""New ETH hypothesis: market baseline plus public spot trade flow. PAPER only."""
import math

from . import edge, oracle_learning as learning


def snapshot(window):
    for i, row in enumerate(window):
        f = row["features"]
        flow = f.get("binance_flow")
        if not isinstance(flow, dict) or not edge.usable(row) or f.get("spot_guard") is not False:
            continue
        imbalance, count = flow.get("imbalance"), flow.get("trades")
        if not isinstance(imbalance, (float, int)) or not -1 <= imbalance <= 1:
            continue
        if type(count) is not int or count < 5 or edge.fee_schedule(row) is None:
            continue
        if not all(edge.quote_is_fresh(row, side) for side in ("up", "down")):
            continue
        up, down = edge.levels(row, "up"), edge.levels(row, "down")
        if not up or not down:
            continue
        up_ask, down_ask = min(up)[0], min(down)[0]
        market = up_ask / (up_ask + down_ask)
        activity = min(math.log1p(count) / 5, 1)
        return i, row, market, (1., imbalance, imbalance * activity, imbalance * abs(2 * market - 1))
    return None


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
