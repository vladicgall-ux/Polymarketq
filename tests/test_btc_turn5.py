import json
from pathlib import Path

import pytest

from app import btc_turn5 as turn, btc_control_resume5 as old, reportall
from app.db import DB
from test_btc_control_resume5 import make

T = turn.AUDIT_END // 300 * 300 + 300


def window(epoch=T, winner="down", *, flat=False, state="normal", known=None):
    a, start, samples, w, k = make(epoch, winner=winner, state=state, known=known)
    samples[86000] = samples[81000]
    for ms, raw in samples.items():
        f = json.loads(raw)
        stamp = start + ms - 10
        bid = .58 if ms == 75000 or flat else .59
        f.update(spot_guard=False, book_seen_ms=dict(up=stamp, down=stamp),
                 bid_snapshot={"up": [stamp, [[.41, 50]]], "down": [stamp, [[bid, 50]]]})
        samples[ms] = json.dumps(f)
    return a, start, samples, w, k


def change(row, ms, fn):
    f = json.loads(row[2][ms])
    fn(f)
    row[2][ms] = json.dumps(f)
    return row


def compare(rows, now=T+400):
    return turn.compare(rows, now, T, old.END)[0]


def test_only_one_percent_and_dynamic_repricing():
    rows = [window(T), window(T+300, winner="up"), window(T+600)]
    arms = compare(rows, T+915)
    assert set(arms) == {turn.ONE, turn.LAG, turn.BID}
    for arm in arms.values():
        closed = arm.result.closed
        assert len(closed) == 3 and closed[0][1] == 3.
        assert closed[1][1] > 3 and closed[2][1] < 3
        free = 300.
        for _, stake, pnl, _ in closed:
            assert stake == int(free) / 100 and stake <= free/100 + 1e-12
            free += pnl
        assert arm.result.balance == pytest.approx(free)
    prior = old.compare(rows, T+915)[2][0][1]
    assert [r[:3] for r in arms[turn.ONE].result.closed] == [r[:3] for r in prior.closed]
    assert arms[turn.BID].entries[T*1000][0] == T*1000+86000
    assert arms[turn.ONE].entries[T*1000][0] == T*1000+81000


def test_confirm_does_not_infer_demand_from_ask_only():
    arms = compare([window(flat=True)])
    assert arms[turn.ONE].entries and arms[turn.LAG].entries
    assert not arms[turn.BID].entries
    assert not any(a.entries for a in compare([window(state="high")]).values())


@pytest.mark.parametrize("ms,mutate", [
    (75000, lambda f: f.update(spot_guard=True)),
    (81000, lambda f: f.pop("spot_guard")),
    (75000, lambda f: f["bid_snapshot"]["up"].__setitem__(0, 0)),
    (81000, lambda f: f["bid_snapshot"]["down"][1][0].__setitem__(0, .60)),
    (86000, lambda f: f.update(fee_schedule=[.09,1])),
    (86000, lambda f: f.update(down_asks=[[.60,1]])),
    (86000, lambda f: f.update(down_asks=[[.61,80]])),
    (86000, lambda f: f["book_seen_ms"].update(up=T*1000+81100)),
    (86000, lambda f: f.update(down_asks=[[.60,20],[.60,20]])),
    (86000, lambda f: f["bid_snapshot"]["down"][1][0].__setitem__(0,.57)),
])
def test_bad_proof_never_falls_through_to_better_frame(ms,mutate):
    row = window()
    row[2][87000] = row[2][86000]
    arms = compare([change(row, ms, mutate)])
    assert arms[turn.ONE].entries
    assert not arms[turn.BID].entries and not arms[turn.LAG].entries


def test_outcome_timing_and_first_full_window():
    win, loss = window(), window(winner="up")
    assert compare([win])[turn.BID].entries == compare([loss])[turn.BID].entries
    assert compare([win],T+310)[turn.BID].result.opened
    assert not compare([win],T+311)[turn.BID].result.opened
    late = window(known=T+381)
    assert len(compare([late,window(T+300)], T+700)[turn.BID].entries) == 1
    assert not compare([window(T-300),window()],T+94)[turn.BID].entries
    missing = window()
    missing[2].pop(86000)
    assert not compare([missing])[turn.BID].entries


def test_daily_guard_and_streak():
    arms=compare([window(T+i*300, winner="up") for i in range(10)],T+3200)
    for arm in arms.values():
        assert arm.result.balance >= 282 and len(arm.entries)==5
        assert arm.result.skips[turn.loss_guard5.REASON] == 5


def test_reportall_launch_and_read_only(tmp_path, monkeypatch):
    path = tmp_path / "paper.db"
    db = DB(path,300)
    db.pause(True)
    monkeypatch.setattr(turn.time,"time",lambda:T-90)
    turn.register_trial(db,old.END)
    monkeypatch.setattr(turn.time,"time",lambda:T+301)
    turn.register_trial(db,old.END)
    assert int(db.get_setting(turn.KEY)) == T
    for epoch in (T-600, T):
        a,start,frames,w,k = window(epoch)
        slug = f"btc-updown-5m-{epoch}"
        for t, payload in frames.items():
            db.log_market(slug,a,epoch+300,t//5000,start+t,.5,payload)
        db.finalize_market_log(slug,epoch+300,k,w)
    before = Path(path).read_bytes()
    sections = reportall.collect(path,T+400)
    text = dict(sections)["chart5"].split("BTC 5m · разворот первой минуты · PAPER")[-1]
    assert "Ретроспектива" in text and "Независимая проверка" in text
    assert text.count("Подтверждение bid 1% · 1/1")==2
    assert "Контроль 3%" not in text
    assert all(len(p.encode("utf-16-le")) <= 8192 for p in reportall.messages(sections,T+400))
    assert db.state()["paused"] and not db.open_trades() and before == Path(path).read_bytes()


def test_first_post_decision_book_from_either_journal(tmp_path):
    db=DB(tmp_path/'dense.db',300)
    slug=f"btc-updown-5m-{T}"
    row=window()
    def insert(ms,invalid=False):
        f=json.loads(row[2][86000])
        for side in ('up','down'):
            f['book_seen_ms'][side]=T*1000+ms-50
            f['bid_snapshot'][side][0]=T*1000+ms-50
        f['spot_guard']=invalid
        db.log_fresh5(slug,'BTC',T+300,ms//1000,T*1000+ms,json.dumps(f))
    insert(81005,True)
    insert(83000)
    with db._ro() as conn:
        lookup=turn.next_book(conn)
        insert(82100,True)
        arms,_=turn.compare([row],T+400,T,old.END,lookup=lookup)
        assert arms[turn.BID].entries[T*1000][0]==T*1000+83000
        assert arms[turn.ONE].entries[T*1000][0]==T*1000+81000
        newer,_=turn.compare([row],T+400,T,old.END,lookup=turn.next_book(conn))
        assert not newer[turn.BID].entries and not newer[turn.LAG].entries
        assert newer[turn.ONE].entries==arms[turn.ONE].entries
