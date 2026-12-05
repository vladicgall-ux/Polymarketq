"""Проверка модели без риска: пробы (p_up в момент времени) сопоставляются с реальным итогом рынка."""
from __future__ import annotations

from .strategy import side_edge


def report(rows: list[dict], cfg: dict) -> str:
    n = len(rows)
    markets = len({r.get("slug") for r in rows if r.get("slug")})
    if n < 20:
        return (f"Пока мало данных: {n} проб с известным итогом, отдельных рынков: {markets} "
                "(нужно минимум 20, лучше 300+).")
    brier = sum((r["p_up"] - r["outcome_up"]) ** 2 for r in rows) / n
    lines = [f"Проб: {n} · отдельных рынков: {markets}",
             f"Brier по всем пробам: {brier:.4f} (0.25 = «монетка», меньше — лучше)"]
    paired = []
    for r in rows:
        up, down = r.get("up_ask"), r.get("down_ask")
        if up is not None and down is not None and 0 <= up <= 1 and 0 <= down <= 1 and up + down > 0:
            y = r["outcome_up"]
            paired.append(((r["p_up"] - y) ** 2, (up / (up + down) - y) ** 2))
    if paired:
        model, market = (sum(values) / len(paired) for values in zip(*paired))
        verdict = ("модель лучше рынка" if model < market else
                   "модель хуже рынка" if model > market else "модель наравне с рынком")
        lines.append(f"Brier модели {model:.4f} · Brier рынка {market:.4f} · {verdict} "
                     f"(сопоставимых проб: {len(paired)})")
    else:
        lines.append("Brier рынка: нет проб с обеими ценами, сравнение невозможно.")
    lines.extend(["", "p_up → факт Up:"])
    edges = [0.0, 0.2, 0.4, 0.6, 0.8, 1.0001]
    for lo, hi in zip(edges, edges[1:]):
        b = [r for r in rows if lo <= r["p_up"] < hi]
        if b:
            avg = sum(r["p_up"] for r in b) / len(b)
            freq = sum(r["outcome_up"] for r in b) / len(b)
            lines.append(f"{lo:.0%}–{min(hi, 1):.0%}: n={len(b)}, модель {avg:.0%}, факт {freq:.0%}")
    fee, slip = cfg["fee_pct"] / 100.0, cfg["slippage"]
    trades = wins = 0
    roi = 0.0
    entered = set()
    for r in sorted(rows, key=lambda row: row.get("bucket", float("inf"))):
        slug = r.get("slug")
        if not slug or slug in entered:
            continue
        best = None
        for p, ask, won in ((r["p_up"], r["up_ask"], r["outcome_up"] == 1),
                            (1 - r["p_up"], r["down_ask"], r["outcome_up"] == 0)):
            if ask is None or not cfg["min_price"] <= ask <= cfg["max_price"]:
                continue
            e = side_edge(p, ask, fee, slip)
            if e >= cfg["min_edge"] and (best is None or e > best[0]):
                best = (e, ask, won)
        if best:
            entered.add(slug)
            trades += 1
            wins += best[2]
            roi += ((1 - fee) / (best[1] + slip) - 1) if best[2] else -1.0
    lines.append("")
    lines.append("Прикидка по лучшей цене: без глубины, расписания комиссий рынка и лимитов портфеля.")
    if trades:
        lines.append(f"Гипотетически при текущих настройках: {trades} входов, винрейт {wins / trades:.0%}, "
                     f"ROI на ставку {roi / trades:+.1%}")
    else:
        lines.append("При текущих настройках: 0 гипотетических входов.")
    return "\n".join(lines)


def comparison_report(rows):
    lines = ["Сравнение сигналов · фиксированная ставка $10"]
    for variant, label in (("baseline", "Базовый"), ("filtered", "С фильтрами")):
        selected = [r for r in rows if r["variant"] == variant]
        settled = [r for r in selected if r["pnl"] is not None]
        total = peak = drawdown = 0.0
        for row in settled:
            total += row["pnl"]
            peak = max(peak, total)
            drawdown = max(drawdown, peak - total)
        stake = sum(r["stake"] for r in settled)
        roi = f" · ROI {total / stake:+.1%}" if stake else ""
        lines.append(f"{label}: {len(settled)} расч. · P/L ${total:+.2f}{roi} · "
                     f"просадка ${drawdown:.2f} · без итога {len(selected) - len(settled)}")
        for asset in sorted({r["asset"] for r in settled}):
            trades = [r for r in settled if r["asset"] == asset]
            lines.append(f"  {asset}: {len(trades)} · ${sum(r['pnl'] for r in trades):+.2f}")
    return "\n".join(lines)


def learning_report(rows):
    """Fit historical outcome frequencies and score future windows separately."""
    lines = ["Проверка обучаемой модели · PAPER", "Одна проба на рынок: середина окна. Brier меньше — лучше."]
    for asset in sorted({r["asset"] for r in rows}):
        samples = sorted((r for r in rows if r["asset"] == asset and r["bucket"] == 150),
                         key=lambda r: r["end_ts"])
        if len(samples) < 100:
            lines.append(f"{asset}: {len(samples)}/100 закрытых окон для первой проверки.")
            continue
        split = len(samples) * 4 // 5
        training, validation = samples[:split], samples[split:]
        buckets = [[0, 0] for _ in range(5)]
        for row in training:
            bucket = buckets[min(4, int(row["p_up"] * 5))]
            bucket[0] += 1
            bucket[1] += row["outcome_up"]
        base_error = learned_error = 0.0
        for row in validation:
            p, outcome = row["p_up"], row["outcome_up"]
            count, up = buckets[min(4, int(p * 5))]
            learned = (up + 20 * p) / (count + 20)
            base_error += (p - outcome) ** 2
            learned_error += (learned - outcome) ** 2
        n = len(validation)
        lines.append(f"{asset}: обучение {split} · проверка {n} · "
                     f"базовый {base_error / n:.4f} · обучаемый {learned_error / n:.4f}")
    if len(lines) == 2:
        lines.append("Пока нет закрытых окон.")
    return "\n".join(lines)
