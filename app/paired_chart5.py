"""Frozen next-window comparison of existing BTC/ETH chart5 controls, PAPER only.

This never uses a price/outcome from another asset to change a signal. It
compares two equal $300 single-asset portfolios and one $300 shared portfolio
with exactly one global open position. Earliest recorded eligible decision
wins; equal timestamps use BTC before ETH, not odds, outcome or later quotes.
"""
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
import math
from pathlib import Path
import sqlite3

from . import adaptive5, chart5, vol5, loss_guard5, paper_epoch5
from .execution import PAPER_BAND, simulate_buy
from .report_decode import decode as decode_snapshot

# Frozen before opening time; excludes all existing historical results.
START = int(datetime(2026, 12, 27, 20, 20, tzinfo=vol5.LOCAL).timestamp())
END = START + 7 * 86400
ASSETS = ('BTC', 'ETH')


def enrolled(epoch, asset):
    return asset in ASSETS and START <= epoch < END


@dataclass(frozen=True)
class Decision:
    asset: str
    start: int
    stamp: int
    samples: dict
    winner: str | None
    known: int | None


@dataclass
class Study:
    result: adaptive5.Result = field(default_factory=adaptive5.Result)
    entries: Counter = field(default_factory=Counter)
    # Audit only: exact decision stamp, asset, window, stake, side and shares.
    trace: list = field(default_factory=list)


def decisions(rows, now):
    """Only first chronological confirmation pair; never try a later price."""
    seen = set()
    items = []
    for asset, start, samples, winner, known in rows:
        if asset not in ASSETS or not START*1000 <= start < END*1000:
            continue
        if (asset, start) in seen:
            raise ValueError('duplicate asset/window in source journal')
        seen.add((asset, start))
        # Only exact observed frames at or before report cutoff can influence a
        # decision. Feed-absence of the other asset never gates this one.
        pair = vol5.select(sorted(t for t in samples if start+t <= now*1000))
        if not pair:
            continue
        selected = {t: samples[t] for t in pair}
        if chart5.feature_for(selected,start,now) is None:
            continue
        # Outcome metadata is solely for settlement, at its recorded receipt
        # time no earlier than official window end. Missing/invalid outcomes
        # are not inferred from Binance, Kraken or another contract.
        if not (winner in vol5.SIDES and isinstance(known, int) and
                start+300000 <= known*1000 <= now*1000):
            winner = known = None
        items.append(Decision(asset,start,start+pair[1],selected,winner,known))
    return sorted(items,key=lambda d:(d.stamp,ASSETS.index(d.asset),d.start))


def replay(items, now, assets=ASSETS, *, paper_epoch=False):
    if not paper_epoch or not paper_epoch5.splitting(now,START,END):
        return _replay(items,now,assets)
    items=list(items)
    old=_replay([d for d in items if d.start<paper_epoch5.START*1000],now,assets)
    r=old.result;r.epoch_split=True;r.epoch_result=None
    earliest=paper_epoch5.earliest(r)
    if earliest is not None:
        new=_replay([d for d in items if d.start>=paper_epoch5.START*1000],now,assets,
                    stake_percent=1,disable_risk_pauses=True,not_before_ms=earliest)
        r.epoch_result=new.result
        old.epoch_study=new
    return old


def _replay(items, now, assets=ASSETS, *, stake_percent=3,disable_risk_pauses=False,not_before_ms=0):
    """One fixed PAPER ledger; chronological earliest permitted decision."""
    study = Study()
    r = study.result
    guard = loss_guard5.LossGuard()
    def settle(stamp):
        n = len(r.closed)
        r.settle(stamp)
        if len(r.closed)>n:
            known,_,pnl,_ = r.closed[-1]
            guard.settle(known,pnl)
        guard.observe(stamp)
    for d in items:
        if d.asset not in assets or d.stamp > now*1000:
            continue
        if d.stamp < not_before_ms:
            r.skips[paper_epoch5.WAIT_REASON] += 1
            continue
        settle(d.stamp)
        if r.opened is not None:
            r.skips['предыдущая позиция не рассчитана'] += 1
            continue
        r.guard.observe(d.stamp,r.balance)
        stake = math.floor(r.balance*stake_percent+1e-9)/100
        if stake <= 0 or stake > r.balance:
            r.skips['не хватает баланса'] += 1
            continue
        trade,reason = chart5.control(d.start,d.samples,stake)
        if trade is None:
            r.skips[reason] += 1
            continue
        side,shares,stamp,mode = trade
        if stamp != d.stamp:
            raise ValueError('control decision timestamp mismatch')
        if not disable_risk_pauses and not guard.permits(d.stamp):
            r.skips[loss_guard5.REASON] += 1
            continue
        if not disable_risk_pauses and not r.guard.permits(stake,r.balance):
            r.skips['дневной лимит потери/отдачи пика'] += 1
            continue
        r.balance -= stake
        r.opened = (side,shares,stake,d.winner,d.known,mode)
        r.modes[mode] += 1
        study.entries[d.asset] += 1
        study.trace.append((d.stamp,d.asset,d.start,stake,side,shares))
    settle(now*1000)
    r.prospective_loss_streak = guard
    return study


@dataclass
class Stress:
    feasible: int = 0
    rejected: int = 0
    wins: int = 0
    stake: float = 0.
    pnl: float = 0.
    matched_baseline_pnl: float = 0.
    rejected_wins: int = 0
    rejected_losses: int = 0

    def matched_line(self, cents):
        if self.stake:
            base = self.matched_baseline_pnl/self.stake
            stress = self.pnl/self.stake
            result = f"база {base:+.2%}, стресс {stress:+.2%}, разница {(stress-base)*100:+.2f} п.п."
        else:
            result = "нет общих исполнений"
        return f"+{cents}¢: {self.feasible} общих, {result}; исключены {self.rejected_wins} побед и {self.rejected_losses} убытков базы"

    def line(self, cents):
        metrics = f'{self.wins}/{self.feasible} побед · ${self.pnl:+.2f} · ROI {self.pnl/self.stake:+.2%}' if self.feasible else '0 расчётов · ROI не измерен'
        return f'+{cents}¢: {metrics} · неисп. {self.rejected}'


def stress_on_closed(study, items, now):
    """Reprice the very same closed entries at their recorded stake and frames.

    No selection or risk ledger is replayed with later prices. Higher stress
    can fail an existing band or depth gate; those cases are explicitly counted,
    not winners, losses or zero-return substitutes. This is sensitivity of the
    baseline fills, not an independent portfolio or real execution estimate.
    """
    by_window={(d.asset,d.start):d for d in items}
    scores={c:Stress() for c in (2,6,8)}
    for stamp,asset,start,stake,side,baseline_shares in study.trace:
        d=by_window[asset,start]
        if d.winner not in vol5.SIDES or d.known is None or d.known*1000>now*1000:
            continue
        t,u=vol5.select(sorted(d.samples))
        first,second=(decode_snapshot(d.samples[k]) for k in (t,u))
        a=vol5._frame(first,start+t)
        b=vol5._frame(second,start+u,start+t+5000)
        fee=first['fee_schedule']
        i=0 if side=='up' else 2
        for cents,score in scores.items():
            slip=cents/100
            # Original baseline has already passed freshness, signal and
            # confirmation. Repeat original price/depth gates at stress cost.
            ok=vol5.entries(('normal',side),a,b,fee,slippage=slip).get(vol5.RULES[1])
            fills=[simulate_buy([frame[i:i+2]],stake,0.,slip,fee,band=PAPER_BAND)
                   for frame in (a,b)] if ok else []
            if not fills or not all(fills) or stake/fills[1]['shares'] < chart5.MIN_COST-1e-12:
                score.rejected+=1
                score.rejected_wins += int(side==d.winner)
                score.rejected_losses += int(side!=d.winner)
                continue
            score.feasible+=1
            score.stake+=stake
            won=side==d.winner
            score.wins+=int(won)
            score.pnl+=(fills[1]['shares'] if won else 0.)-stake
            score.matched_baseline_pnl += (baseline_shares if won else 0.)-stake
    return scores


def report(path, now):
    lines = ['BTC + ETH 5m · два контроля и общий PAPER-портфель',
             '27.12 20:20 – 03.01 20:20 Челябинск. По $300 на каждый из трёх вариантов, 3%, одна позиция, дневная защита 6%.',
             'Те же /chart5 Контроль, цена 27–70¢ после комиссии и +2¢, 5–12с; не подбираем сторону или цену по исходу.',
             'Общий: первый допустимый по времени решения, при точном совпадении BTC первый. Предыдущая позиция ждёт официального исхода; риск общий.',
             'Стресс +2/+6/+8¢: условная переоценка тех же закрытых базовых входов, ставок, двух кадров и исходов; неисполнимые по цене/глубине отдельно. Не отдельный портфель, без повторных входов.']
    if now < START:
        return '\n'.join(lines+['Новые окна ещё не начались.'])
    if now >= START+13*86400:
        return '\n'.join(lines+['Журнал мог быть очищен; итоги недоступны.'])
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        rows = list(vol5._windows(db,now,since=START+300,until=min(END+1,now+301),include_known=True))
    items = decisions(rows,now)
    observed = Counter(r[0] for r in rows)
    common = Counter(d.asset for d in items)
    lines.append('Одинаковые календарные окна; наблюдалось BTC/ETH '
                 f'{observed["BTC"]}/{observed["ETH"]}, пригодных решений '
                 f'{common["BTC"]}/{common["ETH"]}. Отсутствие другого актива не исключает решение.')
    for label, assets in [('BTC только',('BTC',)),('ETH только',('ETH',)),('BTC+ETH общий',ASSETS)]:
        study=replay(items,now,assets,paper_epoch=True)
        r=study.result
        lines.append(f'{label}: {adaptive5.summary(r.closed)} · входов {sum(study.entries.values())} '
                     f'(BTC {study.entries["BTC"]}, ETH {study.entries["ETH"]}) · открыто {int(r.opened is not None)} '
                     f'· свободно ${r.balance:.2f} · просадка ${r.dd:.2f}')
        lines.extend(paper_epoch5.row(r,label,adaptive5.summary))
        scores=stress_on_closed(study,items,now)
        lines.append('  Стресс: '+'; '.join(score.line(cents) for cents,score in scores.items()))
        lines.append('  Сравнение на одинаковых исполнимых базовых входах: '+'; '.join(scores[cents].matched_line(cents) for cents in (6,8)))
        if getattr(study,'epoch_study',None) is not None:
            new_scores=stress_on_closed(study.epoch_study,items,now)
            lines.append('  Стресс нового PAPER (те же входы): '+'; '.join(score.line(cents) for cents,score in new_scores.items()))
            lines.append('  Новая выборка, одинаковые исполнимые базовые входы: '+'; '.join(new_scores[cents].matched_line(cents) for cents in (6,8)))
        if r.skips:
            lines.append('  Отказы: '+', '.join(f'{reason}: {n}' for reason,n in r.skips.most_common(5)))
    lines += ['Новые окна принимаются.' if now<END else 'Новые окна завершены; открытые позиции ждут официальный исход.',
              'Три независимых варианта, не складывать; прибыль не доказана. Реальных ордеров нет.']
    return '\n'.join(lines)
