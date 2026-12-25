from app import adaptive5, chart5_price as cp, paper_retirement as retirement, vol5, triple5
from app.db import DB
from test_chart5_price import sample


def test_scope_and_fixed_cutoff():
    assert retirement.CUTOFF % 300 == 0
    assert retirement.end_at('quality5:ETH','Контроль',cp.END)==retirement.CUTOFF
    assert retirement.end_at('quality5:BTC','Контроль',cp.END)==cp.END
    assert retirement.end_at('chart5:BTC','График 5m',cp.END)==retirement.CUTOFF
    assert retirement.end_at('chart5:ETH','График 5m',cp.END)==cp.END
    assert retirement.end_at('mirror5wide','Лучший уровень',cp.END)==cp.END
    assert retirement.end_at('fill5audit:BTC:protected','10 уровней + свежая пара',cp.END)==cp.END
    assert retirement.end_at('triple5','Защита 5 убытков подряд',cp.END)==retirement.CUTOFF
    assert retirement.label('chart5price','10–70¢ / +2¢',retirement.CUTOFF-1)=='10–70¢ / +2¢'
    assert 'архив' in retirement.label('chart5price','10–70¢ / +2¢',retirement.CUTOFF)


def test_retirement_preserves_losses_and_settles_after_cutoff():
    cut=retirement.CUTOFF
    rows=[sample(cut-300,.30,.30,win='up'),sample(cut+300,.30,.30,win='down')]
    common=dict(adaptive=True,dynamic=True,protected=True,start_at=cp.START,
        adaptive_entry=lambda s,w,k:cp.entry(s,w,k,raw_min=.10,final_min=.10,slip=.02),collect_events=True)
    retired=adaptive5.replay(rows,cut+700,end_at=cut,**common)
    active=adaptive5.replay(rows,cut+700,end_at=cp.END,**common)
    assert len(retired.closed)==1 and retired.closed[0][2]>0 and retired.opened is None
    assert retired.closed[0][0]>cut*1000
    assert len(active.closed)==2 and active.closed[-1][2]<0
    assert all(e.start<cut*1000 for e in retired.events)
    # The stop decision does not remove losses from the already accrued record.
    loser=adaptive5.replay([sample(cut-300,.30,.30,win='down')],cut+700,end_at=cut,**common)
    assert len(loser.closed)==1 and loser.closed[0][2]==-9


def test_report_retirement_and_no_database_mutation(tmp_path,monkeypatch):
    cut=retirement.CUTOFF
    db=DB(tmp_path/'p.db',300);db.pause(True)
    rows=[sample(cut-300,.30,.30,win='up'),sample(cut+300,.30,.30,win='down')]
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    out=cp.report(db.path,cut+700)
    assert 'Контроль 27–70¢ / +2¢: 1/2 побед' in out
    assert '10–70¢ / +2¢ [архив · входы остановлены' in out
    for slip in (6,8):
        assert f'10–70¢ / +{slip}¢ [пауза до' in out
    assert out.count('1/1 побед')==3
    assert db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()


def test_triple_retirement_excludes_future_window(monkeypatch):
    cut=retirement.CUTOFF
    monkeypatch.setattr(triple5,'candidates',lambda *args: (_ for _ in ()).throw(AssertionError('postcutoff window considered')))
    r,src=triple5.replay([sample(cut,.3,.3)],cut+700,end_at=cut)
    assert not r.opened and not r.closed and not src

def test_just_two_price_stress_variants_resume_without_backfill(tmp_path,monkeypatch):
    cut,resume=retirement.CUTOFF,retirement.RESUME
    assert cut < resume < cp.END and resume%300==0
    db=DB(tmp_path/'p.db',300);db.pause(True)
    rows=[sample(cut-300,.30,.30,win='up'),
          sample(cut,.30,.30,win='down'),
          sample(resume-300,.30,.30,win='down'),
          sample(resume,.30,.30,win='down')]
    monkeypatch.setattr(vol5,'_windows',lambda *a,**k:rows)
    for name in retirement.RESUMED_PRICE:
        assert retirement.chart_price_rows(name, rows)==[rows[0],rows[-1]]
        assert retirement.chart_price_end(name, cp.END, resume-1)==cut
        assert retirement.chart_price_end(name, cp.END, resume)==cp.END
    out=cp.report(db.path,resume+700)
    assert '10–70¢ / +2¢ [архив · входы остановлены' in out
    assert out.count('возобновлён 25.12 19:15')==2
    assert out.count('После возобновления: 1 входов')==2
    assert all('1/2 побед' in line for line in out.splitlines() if 'возобновлён 25.12 19:15' in line)
    assert db.state()['paused'] and db.state()['balance']==300 and not db.open_trades()
