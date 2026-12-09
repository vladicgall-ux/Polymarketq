import pytest

from app import eth15_forward as f


def test_forward_cohort_and_training_cutoff(monkeypatch):
    fits = []
    monkeypatch.setattr(f.u.lr, "fit", lambda rows: fits.append(rows) or (0, 0))
    monkeypatch.setattr(f.u.lr, "predict", lambda *args: .8)
    monkeypatch.setattr(f.u, "execution", lambda start, payload, p, winner:
                        (p >= .5, -9 if p >= .5 else None))
    x = (1, 0, 0)
    samples = [(0, 901, "up", 300000, .6, x, {}),
               (900, 2700, "down", 1200000, .4, x, {}),
               (1800, 2701, "down", 2100000, .4, x, {})]
    raw, model, shrunk = f.evaluate(samples, cutoff=1800)
    assert len(fits) == 1 and len(fits[0]) == 1
    assert fits[0][0][-1] is True
    assert [r["scores"][0][1] for r in (raw, model, shrunk)] == pytest.approx([.4, .8, .5])
    assert [len(r["fills"]) for r in (raw, model, shrunk)] == [0, 1, 1]
    assert all(len(r["scores"]) == 1 for r in (raw, model, shrunk))


def test_missing_journal_is_not_created(tmp_path):
    path = tmp_path / "research15.sqlite3"
    assert "журнал недоступен" in f.report(path)
    assert not path.exists()


def test_report_on_saved_journal(tmp_path, monkeypatch):
    from app.research15 import Research15

    research = Research15(tmp_path/"main.sqlite3")
    research.setup()
    monkeypatch.setattr(f.u.lr, "fit", lambda rows: (0, 0) if rows else None)
    monkeypatch.setattr(f.u.lr, "predict", lambda *args: .8)

    def frame(t):
        return {"received_ms": t*1000,
                "reference_spot": {"ts": t, "price": 100+t%900/10000},
                "books": {"up": {"stamp_ms": t*1000, "asks": [[.52, 100]]},
                          "down": {"stamp_ms": t*1000, "asks": [[.52, 100]]}}}

    for start in (f.START-1800, f.START):
        for t in range(start, start+360, 60):
            research.save("ETH", start, t//60, {"fee":[0,1],"source":"test"}, frame(t), frame(t+5))
        research.update_result("ETH", start, "down", start+901)
    data = f.report(research.path, now=f.START+902)
    assert "окон после отсечки: 1; общих проверено: 1" in data
    assert "Стакан: Brier 0.2500; 0/0 исполнений" in data
    assert "Прежняя модель: Brier 0.6400; 1/1 исполнений" in data
    assert "Стакан + 25% поправки: Brier 0.3306; 1/1 исполнений" in data
    assert "P/L $-9.00" in data
    assert not (tmp_path/"eth15_wallet.sqlite3").exists()
