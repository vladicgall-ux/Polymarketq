import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app import config, strategy_lab as lab
from app.bot import Guard, TelegramUI
from app.db import DB
from app.runtime import Runtime
from app.settings import Settings
from test_flow_learning import fill_db
from test_oracle_learning import series


def answer(profile, **other):
    return {"choices": [{"message": {"content": json.dumps({"profile": profile, **other})}}]}


def test_model_cannot_supply_instructions_or_new_rules():
    assert lab.decode(answer("neutral_v1"), list(lab.PROFILES)) == "neutral_v1"
    for payload in (answer("place_orders"), answer("neutral_v1", reason="/resume"), answer(["neutral_v1"])):
        with pytest.raises(ValueError):
            lab.decode(payload, list(lab.PROFILES))


def test_proposal_persists_notifies_and_requires_exact_fresh_approval(tmp_path):
    path = tmp_path / "lab.db"
    db = DB(path, 300)
    db.pause(True)
    messages = []
    requests = []

    async def notify(message):
        messages.append(message)
        return True

    def request(req):
        requests.append(req)
        assert req.url.host == "api.groq.com"
        assert "balance" not in req.content.decode()
        return httpx.Response(200, json=answer("neutral_v1"))

    async def go():
        exp = lab.StrategyLab(db, "fake-key", notify)
        now = 1_800_000_004
        async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
            await exp.update(client, now)
            await exp.update(client, now + 60)
            assert len(requests) == len(messages) == 1
            reopened = lab.LabStore(DB(path, 999))
            row = reopened.current()
            assert row["status"] == "pending" and row["notice"] == 1 and row["start"] is None
            assert "/lab_approve 1" in messages[0] and "/lab_stop 1" in messages[0]
            assert not reopened.approve(2, now) and not reopened.approve(1, now + lab.PROPOSAL_TTL)
            assert reopened.approve(1, now) and not reopened.approve(1, now)
            assert reopened.current()["start"] == 1_800_000_300
            await exp.update(client, reopened.current()["stop"] + lab.SETTLEMENT_GRACE)
            assert reopened.current()["status"] == "done"
            assert len(messages) == 2 and "Тест завершён" in messages[1]
        assert db.state()["paused"] and db.state()["balance"] == 300 and not db.open_trades()

    asyncio.run(go())


def test_summary_uses_only_approved_window_and_applies_fixed_gate(tmp_path):
    windows = [series(i) for i in range(95)]
    for i, win in enumerate(windows):
        win[1]["features"]["binance_flow"] = {"imbalance": 1 if i % 2 else -1, "trades": 60}
    db = fill_db(tmp_path / "journal.db", windows)
    start, stop = windows[60][0]["end_ts"] - 300, windows[89][0]["end_ts"]
    args = {"id": 1, "start": start, "stop": stop}
    a = lab.summary(db, {**args, "profile": "neutral_v1"}, windows[-1][0]["end_ts"] + 200)
    b = lab.summary(db, {**args, "profile": "later_v1"}, windows[-1][0]["end_ts"] + 200)
    assert "парным прогнозом: 30" in a and "парным прогнозом: 30" in b
    assert "Исполнения: 30/30" in a and "Исполнения: 0/0" in b
    assert "5 с" in a and "комиссией" in a and db.state()["paused"]


def test_telegram_decision_and_existing_private_admin_guard(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "123456:fake-token")
    monkeypatch.setattr(config, "ADMIN_ID", 123)
    db = DB(tmp_path / "ui.db", 300)
    db.pause(True)

    async def go():
        ui = TelegramUI(db, Settings(db), Runtime())
        ui.lab = lab.StrategyLab(db, "fake-key", ui.notify)
        ui.lab.store.propose("neutral_v1", lab.REASONS["neutral_v1"], int(lab.time.time()))
        callback = next(h.callback for h in ui.dp.message.handlers if h.callback.__name__ == "lab_decision")
        msg = SimpleNamespace(answer=AsyncMock())
        try:
            await callback(msg, SimpleNamespace(command="lab_approve", args="2"))
            assert ui.lab.store.current()["status"] == "pending"
            await callback(msg, SimpleNamespace(command="lab_approve", args="1"))
            assert ui.lab.store.current()["status"] == "active"
            await callback(msg, SimpleNamespace(command="lab_stop", args="1"))
            assert ui.lab.store.current()["status"] == "stopped" and db.state()["paused"]
            # The dispatcher uses the existing private-admin guard for these handlers too.
            from aiogram.types import Message
            guard = Guard(ui)
            handler = AsyncMock()
            for uid, chat_type in ((124, "private"), (123, "group")):
                event = Message.model_validate({
                    "message_id": 1, "date": 1, "chat": {"id": 1, "type": chat_type},
                    "from": {"id": uid, "is_bot": False, "first_name": "T"}, "text": "/lab_approve 1",
                })
                await guard(handler, event, {})
            handler.assert_not_called()
        finally:
            await ui.bot.session.close()

    asyncio.run(go())
