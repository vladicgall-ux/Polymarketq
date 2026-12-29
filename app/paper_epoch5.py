"""Prospective PAPER-only cohort. Historical replays and orders stay unchanged."""
from datetime import datetime
from . import vol5

START = int(datetime(2026, 12, 29, 12, 30, tzinfo=vol5.LOCAL).timestamp())
STAMP = '29.12 12:30 Челябинск'
WAIT_REASON = 'ожидание расчёта позиции прежнего периода'


def splitting(now, start, end):
    return now >= START and start < START < end


def earliest(legacy):
    """Block new entries until the last legacy position's official recorded receipt."""
    if legacy.opened is not None:
        return None
    return max(START*1000, legacy.closed[-1][0] if legacy.closed else 0)


def row(legacy, label, summarize):
    if not getattr(legacy, 'epoch_split', False):
        return []
    if getattr(legacy, 'epoch_alias', False):
        return [f'  Новый PAPER 1% · {label}: новый вариант 1% показан один раз для этого актива; отдельный портфель не создаётся.']
    result=legacy.epoch_result
    if result is None:
        return [f'  Новый PAPER 1% · {label}: {WAIT_REASON}; сделок нет.']
    return [f'  Новый PAPER 1% · {label}: {summarize(result.closed)} · входов {len(result.closed)+int(result.opened is not None)} · открыто {int(result.opened is not None)} · просадка ${result.dd:.2f} · свободно ${result.balance:.2f}']


def header(now):
    if now < START:
        return []
    return [f'Разделение периодов PAPER: прежние портфели не открывают новых позиций с {STAMP}; старые открытые рассчитываются по официальному исходу.',
            'Новые независимые $300 портфели: 1% виртуального баланса, без дневного 6% лимита и паузы после 5 подряд убытков. Одна позиция, прежние сигналы, цена, комиссии, глубина и свежесть. Первоначальные сроки END сохранены.']
