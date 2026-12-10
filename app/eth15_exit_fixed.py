"""Read-only comparison of a single fixed PAPER exit against actual settlement."""
from contextlib import closing
import json
import sqlite3

from . import pair15
from .eth15_wallet import Eth15Wallet
from .execution import fee_per_share
from .research15 import pair_ready
from .unified15 import SLIPPAGE

EXIT_SEC = 600


def proceeds(payload, side, qty):
    fee = pair15.schedule(payload["fee"])
    first, after = payload["first"], payload.get("after")
    if not pair_ready(first, after, fee):
        return None
    remaining, net = qty, 0.
    for price, depth in sorted(after["books"][side].get("bids", ()), reverse=True):
        price -= SLIPPAGE
        if not 0 < price < 1 or depth <= 0:
            continue
        take = min(remaining, depth)
        net += take*(price-fee_per_share(price, fee))
        remaining -= take
        if remaining <= 1e-8:
            return net
    return None


def report(wallet):
    try:
        with closing(Eth15Wallet.readonly(wallet.path)) as ledger:
            trades = ledger.execute("""SELECT start,stamp,side,stake,qty,pnl FROM decisions
                WHERE winner IS NOT NULL AND side IS NOT NULL ORDER BY start""").fetchall()
    except sqlite3.OperationalError:
        return "ETH 15m PAPER: журнал сделок недоступен."
    if not trades:
        return "ETH 15m PAPER: закрытых сделок пока нет."
    try:
        src = Eth15Wallet.readonly(wallet.research.path)
    except sqlite3.OperationalError:
        return "ETH 15m PAPER: журнал стаканов недоступен."
    held, exits = [], []
    with closing(src):
        for start, stamp, side, stake, qty, pnl in trades:
            held.append(pnl)
            row = src.execute("""SELECT payload FROM snapshots
                WHERE asset='ETH' AND start=? AND received_ms>=? AND received_ms<?
                  AND received_ms>=? ORDER BY received_ms LIMIT 1""",
                (start, (start+EXIT_SEC)*1000, (start+EXIT_SEC+60)*1000, stamp+12000)).fetchone()
            net = proceeds(json.loads(row[0]), side, qty) if row else None
            if net is not None:
                exits.append((pnl, net-stake))
    deltas = [sold-pnl for pnl, sold in exits]
    hold_total = sum(held)
    delta = sum(deltas)
    lines = ["ETH 15m · досрочный выход · PAPER",
             "Те же закрытые сделки, сторона и размер. Одна попытка выхода на отметке 10 минут.",
             "Первый снимок окна 10:00–10:59 и подтверждение через 5–12 с: свежие стаканы, "
             "выход по заявкам покупателей, комиссия и ещё 2¢ на контракт. Частичный выход не засчитывается.",
             f"Досрочный выход возможен: {len(exits)}/{len(trades)}. Без пригодного выхода — удержание.",
             f"На всех сделках: удержание ${hold_total:+.2f}; с правилом выхода ${hold_total+delta:+.2f}; разница ${delta:+.2f}."]
    if exits:
        lines.append(f"На одних и тех же {len(exits)} сделках с выходом: удержание ${sum(p for p, _ in exits):+.2f}; "
                     f"выход ${sum(p for _, p in exits):+.2f}.")
        lines.append(f"Разница без сделки, где выход помог больше всего: ${delta-max(deltas):+.2f}." if len(exits)>1
                     else "Одного выхода недостаточно для сравнения без лучшей сделки.")
    lines.append("Исторический расчёт, не портфель. Счета и правила входа не меняются.")
    return "\n".join(lines)
