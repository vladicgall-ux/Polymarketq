from app import adaptive5, mirror5, mirror5wide as w
from app.db import DB
from test_mirror5 import window


def test_repriced_opposite_keeps_cost_depth_freshness_and_minimum():
    _, start, samples, *_ = window(w.START, up=.47, later=.51)
    assert w.entry(start,samples,9) == (None,'ухудшилась цена противоположной стороны')
    t,reason = w.entry(start,samples,9,relaxed=True)
    assert t[0]=='up' and reason is None
    assert .27 <= 9/t[1] <= .70
    for params,reason in [
        ({'up': .24}, 'разворот не прошёл условия'),
        ({'up': .69}, 'цена или глубина противоположной стороны'),
        ({'upsize':5}, 'цена или глубина противоположной стороны'),
        ({'stale': True}, 'стаканы или комиссия'),
    ]:
        _, start, samples, *_ = window(w.START, **params)
        assert w.entry(start,samples,9,relaxed=True)==(None,reason)
    _, start, samples, *_ = window(w.START, up=.24)
    assert mirror5.entry(start,samples,9,mirror=True)[0] is None


def test_minimum_guard_independent_of_source_signal(monkeypatch):
    _, start, samples, *_ = window(w.START, up=.24)
    # The original side would exceed its own cap. Stub that gate only to check
    # the new final-cost minimum independently of the original signal.
    monkeypatch.setattr(w.vol5, 'entries', lambda *a, **k: {w.vol5.RULES[2]: ('down',.8)})
    assert mirror5.entry(start,samples,9,mirror=True)[0] is not None
    assert w.entry(start,samples,9,relaxed=True) == (None,'итоговая цена ниже 27¢')


def test_forward_window_compare_and_no_balance_mutation(tmp_path, monkeypatch):
    t = w.START
    db=DB(tmp_path/'scratch.db',300)
    db.pause(True)
    rows=[window(t-300, up=.47,later=.51),window(t,up=.47,later=.51),
          window(t+300,up=.47,later=.51),window(w.END,up=.47,later=.51)]
    monkeypatch.setattr(w.vol5,'_windows',lambda *a,**k:rows)
    assert 'Новые окна ещё не начались' in w.report(db.path,t-1)
    output=w.report(db.path,t+611)
    assert 'Контроль 27–70¢, рост ≤2¢: 0 закрытий' in output
    assert 'Кандидат 27–70¢, без отсечения роста: 1/1' in output or 'Кандидат 27–70¢, без отсечения роста: 2/2' in output
    assert 'только без ограничения' in output
    assert db.state()['balance']==300 and db.state()['paused']
