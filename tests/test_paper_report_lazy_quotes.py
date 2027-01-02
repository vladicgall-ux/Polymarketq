import json

from app import paper_adaptive_forward5 as study
from test_paper_adaptive_forward5 import journal, snapshot


def test_replay_decodes_only_selected_frames_and_keeps_first_delayed_frame(journal, monkeypatch):
    epoch = study.parse_time(study.TRIAL_START)
    end = (epoch + study.SPAN) // 1000
    slug = f"eth-updown-5m-{epoch//1000}"
    for sec in range(0, 300, 5):
        ms = epoch + sec * 1000
        payload = "bad JSON" if sec == 70 else json.dumps(snapshot(ms))
        journal.execute("INSERT INTO market_log VALUES(?,?,?,?,?,?,?)",
                        ("ETH", slug, end, sec//5, ms, .65, payload))
    journal.execute("INSERT INTO timing_entries VALUES(?,?,?,?,?,?,?)",
                    (slug, "ETH", end, 62, "Up", 60, "standard"))
    reads = []
    loads = json.loads

    def counted(payload):
        reads.append(payload)
        return loads(payload)

    monkeypatch.setattr(study.json, "loads", counted)
    signals, minute, assets = study.read_window(journal, epoch, epoch+study.SPAN)
    assert set(assets) == {"ETH"}
    assert len(reads) == 1
    standard = next(s for s in signals if s.route == study.BASE)
    first, delayed = standard.decision, standard.delayed(5000)
    assert delayed.time == epoch + 70_000
    assert standard.delayed(10000) is minute["ETH"]
    initial, reason = study.estimate(standard, 3., .02)
    assert reason is None
    assert study.execute(standard, delayed, initial, 3., .02) == (None, "execution_book_source_fee")
    assert len(reads) == 3
    assert delayed.data == {}
    assert len(reads) == 3
