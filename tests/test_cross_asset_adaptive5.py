from dataclasses import replace
import json
from app import cross_asset_adaptive5 as s, regime_forward5 as base, reportall
from app.db import DB


def fixture(epoch,asset='BTC',p=.80,winner='up',known=None,state='calm',
            trend=False,body=.8,missing=None):
    slug=f'{asset.lower()}-updown-5m-{epoch}'
    out=[]
    for sec in (76,85,87):
        if sec==missing:
            continue
        stamp=(epoch+sec)*1000+100
        f={'book_seen_ms':{'up':stamp-100,'down':stamp-100},
           'bid_snapshot':{'up':[stamp-100,[[.399,50]]],'down':[stamp-100,[[.589,50]]]},
           'up_asks':[[.41,50]],'down_asks':[[.60,50]],'fee_schedule':[.05,1],
           'spot_guard':False,'adaptive5':{'v':1,'state':state,'z5':2 if trend else .2,
                          'z15':2 if trend else .2,'e5':.7,'e15':.5,'body':body}}
        out.append({'slug':slug,'asset':asset,'end_ts':epoch+300,'observed_ms':stamp,
                    'snapshot':json.dumps(f),'p_up':p,'winner':winner,
                    'known_ts':epoch+301 if known is None else known})
    return out


def obs(epoch,**kw):
    r=fixture(epoch,**kw)
    return s.window(r[0]['asset'],epoch,r[:1],r[1:],epoch+10000)


def train(asset='BTC',n=40,**kw):
    return [obs(s.START-300*(i+2),asset=asset,**kw) for i in reversed(range(n))]


def test_common_selection_and_no_outcome_leak():
    a=obs(s.START,p=.70);b=obs(s.START,asset='ETH',p=.85,winner='down')
    h=train()+train('ETH')
    now=s.START+600
    for result in s.evaluate(h+[a,b],now).values():
        assert len(result.trace)==1 and result.trace[0][2]=='ETH'
        assert result.trace[0][6]==3 and result.trace[0][1]>result.trace[0][0]
        assert result.result.balance==297
    # Change an outcome already present in report, or a quote after the decision:
    # neither changes the recorded decision or selected direction.
    x=s.evaluate(h+[a,b],now)['adaptive']
    y=s.evaluate(h+[a,replace(b,winner='up')],now)['adaptive']
    assert x.trace==y.trace
    assert y.result.balance>300


def test_no_fallback_when_winning_candidate_unexecutable():
    a=obs(s.START,p=.70);b=obs(s.START,asset='ETH',p=.85,missing=87)
    for result in s.evaluate(train()+train('ETH')+[a,b],s.START+600).values():
        assert not result.trace and result.decisions['кандидаты 2']==1
        assert result.decisions['исполнение отклонено']==1
        assert result.rejections['ETH','исполнение: нет свежего исполнения 87с']==1


def test_single_global_position_with_delayed_outcome():
    a=obs(s.START,known=s.START+1000);b=obs(s.START+300,asset='ETH')
    c=obs(s.START+600)
    for x in s.evaluate(train()+train('ETH')+[a,b,c],s.START+1100).values():
        assert len(x.trace)==1 and len(x.result.closed)==1
        assert x.decisions['занятость']>=2


def test_no_future_or_same_second_training_and_independent_regimes():
    a=obs(s.START)
    h=train()
    late=replace(h[0],known=s.START+86)
    a2=s.evaluate([late,*h[1:],a],s.START+600)['adaptive']
    assert not a2.trace and a2.rejections['BTC','недостаточно прошлых исходов']==1
    assert not s.evaluate(h+[obs(s.START,trend=True)],s.START+600)['adaptive'].trace
    assert not s.evaluate(h+[obs(s.START,asset='ETH')],s.START+600)['adaptive'].trace
    assert s.evaluate(h+[a],s.START+600)['adaptive'].trace


def test_regimes_high_gate_and_reversal():
    for kwargs,wanted in (({},'calm'),({'trend':True},'trend'),
                            ({'trend':True,'body':-.8},'reversal'),
                            ({'state':'normal'},'mixed'),({'state':'high'},'high')):
        assert obs(s.START,**kwargs).regime==wanted
    high=obs(s.START,state='high',p=.85)
    assert not s.evaluate(train(n=59,state='high')+[high],s.START+600)['adaptive'].trace
    assert s.evaluate(train(n=60,state='high')+[high],s.START+600)['adaptive'].trace
    poor=obs(s.START,state='high',p=.85)
    f=json.loads(json.dumps(poor.compare['f']))
    f['up_asks'][0][0]=.417
    raw={'snapshot':json.dumps(f),'observed_ms':poor.compare['stamp']}
    poor=replace(poor,compare=s.quote(raw))
    result=s.evaluate(train(n=60,state='high')+[poor],s.START+600)['adaptive']
    assert not result.trace
    assert result.rejections['BTC','спред']==1


def test_invalid_first_comparison_never_substituted_and_same_second_pending():
    rr=fixture(s.START);first=rr[1]
    f=json.loads(first['snapshot']);f['book_seen_ms']['up']-=3000
    broken={**first,'snapshot':json.dumps(f)}
    valid_later={**first,'observed_ms':first['observed_ms']+300}
    o=s.window('BTC',s.START,rr[:1],[broken,valid_later,rr[2]],s.START+600)
    assert o.compare is None
    h=train()
    assert not s.evaluate(h+[obs(s.START)],s.START+87)['adaptive'].trace
    assert s.evaluate(h+[obs(s.START)],s.START+88)['adaptive'].trace


def test_guard_and_stake_actual_cap():
    h=train()
    losses=[obs(s.START+i*300,winner='down') for i in range(12)]
    # Static forecast remains fixed; adaptive eventually abstains on deterioration.
    r=s.evaluate(h+losses,s.START+13*300)['static']
    assert r.result.balance>=282.-1e-8
    assert r.decisions['дневная защита 6%']>0
    assert all(0.<v[6]<=3. for v in r.trace)


def test_native_db_report_read_only_and_reportall_section(tmp_path):
    path=tmp_path/'paper.sqlite';db=DB(path,300)
    for ep in [s.START-600,s.START]:
        rows=fixture(ep)
        r=rows[0]
        db.log_market(r['slug'],'BTC',r['end_ts'],15,r['observed_ms'],r['p_up'],r['snapshot'])
        for sec,v in zip((85,87),rows[1:]):
            db.log_fresh5(v['slug'],'BTC',v['end_ts'],sec,v['observed_ms'],v['snapshot'])
        db.finalize_market_log(r['slug'],r['end_ts'],r['known_ts'],r['winner'].title())
    before=path.read_bytes()
    assert 'Контроль модели (общий): 1/1' in s.report(path,s.START+600)
    assert 'Адаптивный (общий): 0 закрытий' in s.report(path,s.START+600)
    assert 'cross_asset_adaptive5' in dict(reportall.collect(path,s.START+600))
    assert path.read_bytes()==before and db.state()['balance']==300


def test_real_selector_switches_assets_and_deterministic_tie():
    h=train()+train('ETH')
    first=[obs(s.START,p=.80),obs(s.START,asset='ETH',p=.80)]
    later=[obs(s.START+300,p=.69),obs(s.START+300,asset='ETH',p=.90)]
    for x in s.evaluate(h+first+later,s.START+700).values():
        assert [row[2] for row in x.trace]==['BTC','ETH']
        assert len(x.result.closed)==2


def test_reversal_expert_trained_separately_and_market_can_win():
    kwargs=dict(trend=True,body=-.8,p=.20,winner='up')
    h=train(**kwargs)
    w=obs(s.START,**kwargs)
    results=s.evaluate(h+[w],s.START+600)
    assert results['adaptive'].trace[0][3:6]==('reversal','reversal','up')
    assert results['static'].trace[0][5]=='down' and results['static'].result.balance==297
    # Probability matches market exactly, while outcomes are balanced:
    # penalized expert selection must not invent superiority.
    hh=train()
    for i,x in enumerate(hh):
        m=.5
        hh[i]=replace(x,probs=(m,m,m,m+.12,m-.12),winner='up' if i%2==0 else 'down')
    result=s.evaluate(hh+[obs(s.START)],s.START+600)['adaptive']
    assert not result.trace
    assert result.rejections['BTC','рынок прогнозирует не хуже']==1


def test_first_frame_diagnostic_reasons_are_read_only():
    from collections import Counter
    rows=fixture(s.START); raw=rows[0]
    def mutate(fn):
        f=json.loads(raw['snapshot']);fn(f)
        return {**raw,'snapshot':json.dumps(f)}
    cases=[
        (None,'нет записи'),
        (raw,'пригоден'),
        (mutate(lambda f:f.pop('fee_schedule')),'комиссия отсутствует/некорректна'),
        (mutate(lambda f:f.update(spot_guard=True)),'защита источника'),
        (mutate(lambda f:f.pop('spot_guard')),'нет корректной метки spot_guard'),
        (mutate(lambda f:f['book_seen_ms'].update(up=raw['observed_ms']-3000)),'устаревший/будущий стакан'),
        (mutate(lambda f:f['adaptive5'].update(v=-1)),'признаки/вероятность'),
        (mutate(lambda f:f.update(up_asks=[])),'пустые уровни'),
        (mutate(lambda f:f['bid_snapshot']['up'][1][0].__setitem__(0,.42)),'пересечённый стакан'),
        ({**raw,'snapshot':'{oops'},'некорректный/неполный снимок'),
    ]
    for row,reason in cases:
        assert s._diagnostic_row(row,forecast=True)==reason
        if row is not None:
            assert (s.window('BTC',s.START,[row],rows[1:],s.START+88) is not None)==(reason=='пригоден')
    assert s._diagnostic_row(rows[1])=='пригоден'


def test_report_coverage_includes_dense_without_sparse_and_first_not_replaced(tmp_path):
    from collections import Counter
    path=tmp_path/'paper.sqlite';db=DB(path,300)
    # First BTC frame is stale; later valid data must not replace it.
    rows=fixture(s.START)
    first,compare,execution=rows
    f=json.loads(first['snapshot']);f['book_seen_ms']['up']-=3000
    db.log_market(first['slug'],'BTC',first['end_ts'],15,first['observed_ms'],first['p_up'],json.dumps(f))
    for sec,row in ((85,compare),(87,execution)):
        db.log_fresh5(row['slug'],'BTC',row['end_ts'],sec,row['observed_ms'],row['snapshot'])
    # ETH has compare raw but no first or execution slot.
    rows=fixture(s.START,asset='ETH')
    db.log_fresh5(rows[1]['slug'],'ETH',rows[1]['end_ts'],85,rows[1]['observed_ms'],rows[1]['snapshot'])
    # A fully good next BTC window.
    rows=fixture(s.START+300)
    first=rows[0]
    db.log_market(first['slug'],'BTC',first['end_ts'],15,first['observed_ms'],first['p_up'],first['snapshot'])
    for sec,row in zip((85,87),rows[1:]):
        db.log_fresh5(row['slug'],'BTC',row['end_ts'],sec,row['observed_ms'],row['snapshot'])
    cutoff=s.START+388
    before=path.read_bytes()
    plain=list(s.load(path,cutoff))
    audit=Counter()
    audited=list(s.load(path,cutoff,audit=audit))
    assert plain==audited
    assert len(plain)==1
    assert s.evaluate(plain,cutoff)==s.evaluate(audited,cutoff)
    report=s.report(path,cutoff)
    assert 'BTC 75–80с: запись 2/2, пригоден 1/2; отказы: устаревший/будущий стакан 1' in report
    assert 'ETH 75–80с: запись 0/2, пригоден 0/2; отказы: нет записи 2' in report
    assert 'ETH 85с: запись 1/2, пригоден 1/2; отказы: нет записи 1' in report
    assert 'ETH 87с: запись 0/2, пригоден 0/2; отказы: нет записи 2' in report
    assert path.read_bytes()==before


def test_pooled_challenger_starts_separately_and_never_overrides_market():
    from collections import Counter
    e=s.START+78*300
    hist=[obs(e-300*(i+2)) for i in reversed(range(60))]
    w=obs(e,trend=True)
    old=s.evaluate(hist+[w],e+600)
    shadow=Counter()
    new=s.evaluate(hist+[w],e+600,trial_start=e,shadow=shadow)
    assert old['static']==new['static'] and old['adaptive']==new['adaptive']
    assert not any(x[0]>=e*1000 for x in old['adaptive'].trace) and len(new['pooled'].trace)==1
    assert new['pooled'].trace[0][6]==3 and new['pooled'].trace[0][0]>=e*1000
    assert shadow['BTC','мало истории','есть исполнение']==41
    assert s.pooled_pick([],hist[:-1],'trend')==(None,False)
    assert s.pooled_pick([],hist,'high')==(None,False)
    balanced=[replace(x,probs=(.5,.5,.5,.62,.38),winner='up' if i%2 else 'down') for i,x in enumerate(hist[-40:])]
    assert s.pooled_pick(balanced,hist,'calm')==(0,False)
    # Forecast whose outcome becomes known in the decision second cannot train.
    late=replace(hist[-1],known=e+86)
    assert not s.evaluate(hist[:-1]+[late,w],e+600,trial_start=e)['pooled'].trace


def test_margin_tail_and_equal_window_experiments():
    def rows(wins):
        return [replace(x, winner='up' if (i+1)*wins//40 > i*wins//40 else 'down')
                for i,x in enumerate(train())]
    borderline=rows(19)
    assert s.selection(borderline,'calm')==(0,'выигрыш Brier ниже 0.005')
    assert s.selection(borderline,'calm',flex=True)==(3,None)
    assert s.selection(borderline,'high',flex=True)[0] is None
    assert s.selection(rows(18),'calm',flex=True)==(0,'рынок прогнозирует не хуже')
    deteriorating=[replace(x,winner='up' if i%20<(13 if i<20 else 9) else 'down')
                   for i,x in enumerate(train())]
    assert s.selection(deteriorating,'calm',flex=True)==(0,'нет улучшения за 20 исходов')
    w=obs(s.START)
    arms=s.evaluate(borderline+[w],s.START+400,trial_start=s.START)
    assert not arms['reference'].trace and not arms['pooled'].trace
    assert arms['flex'].trace[0][4]=='momentum'
    assert arms['flex'].trace[0][6]==3
    assert arms['flex'].result.closed[0][2]>0
    late=s.evaluate(borderline+[replace(w,winner='down')],s.START+400,trial_start=s.START)
    assert late['flex'].trace==arms['flex'].trace
    assert late['flex'].result.closed[0][2]==-3
    assert s.evaluate(borderline+[w],s.START+400,trial_start=s.START+300)['flex'].trace==[]


def test_recovery_requires_final_bid_and_preserves_static_and_high():
    from collections import Counter
    def changed(state='calm',last=.399,ask=.41,stamp_shift=0):
        rows=fixture(s.START,state=state)
        for i,bid in ((1,.38),(2,last)):
            row=rows[i]
            raw=json.loads(row['snapshot'])
            raw['bid_snapshot']['up'][1][0][0]=bid
            if i==2:
                raw['up_asks'][0][0]=ask
                raw['bid_snapshot']['down'][0]-=stamp_shift
            row['snapshot']=json.dumps(raw)
        return s.window('BTC',s.START,rows[:1],rows[1:],s.START+600)
    def replay(w, shadow=None):
        return s.evaluate([w],s.START+400,trial_start=s.START,shadow=shadow)
    shadow=Counter()
    result=replay(changed(),shadow)
    assert result['recovery'].decisions['вход']==1 and not result['model_reference'].trace
    assert result['static'].rejections['BTC','bid ухудшился']==1
    assert shadow['BTC','bid','есть исполнение']==1
    for bad in [changed(last=.38),changed(state='high'),changed(ask=.44),
                changed(stamp_shift=1000),replace(changed(),execution=None)]:
        assert not replay(bad)['recovery'].trace
    # Another asset must not replace the ranked leader after a failed fill.
    eth=obs(s.START,asset='ETH',p=.70)
    rejected=s.evaluate([changed(last=.38),eth],s.START+400,trial_start=s.START)
    assert rejected['model_reference'].trace[0][2]=='ETH'
    assert not rejected['recovery'].trace


def test_trial_registration_is_forward_only_and_report_read_only(tmp_path,monkeypatch):
    path=tmp_path/'paper.sqlite'
    db=DB(path,300)
    assert s.trial_epoch(path) is None
    monkeypatch.setattr(s.time,'time',lambda:s.START+90)
    s.register_trial(db)
    monkeypatch.setattr(s.time,'time',lambda:s.START+600)
    s.register_trial(db)
    assert s.trial_epoch(path)==s.START+300
    for ep in (s.START,s.START+300):
        rows=fixture(ep)
        r=rows[0]
        db.log_market(r['slug'],'BTC',r['end_ts'],15,r['observed_ms'],r['p_up'],r['snapshot'])
        for sec,v in zip((85,87),rows[1:]):
            db.log_fresh5(v['slug'],'BTC',v['end_ts'],sec,v['observed_ms'],v['snapshot'])
        db.finalize_market_log(r['slug'],r['end_ts'],r['known_ts'],r['winner'].title())
    before=path.read_bytes()
    text=dict(reportall.collect(path,s.START+670))['cross_asset_adaptive5']
    assert 'Контроль модели (общий): 2/2' in text
    assert 'Контроль · окон 1 · 1/1' in text
    assert 'V3-Flex · окон 1 · 0 закрытий' in text and 'V3-Pool · окон 1' in text
    assert 'Bid · окон 1 · 1/1' in text
    assert before==path.read_bytes() and db.state()['balance']==300
    db.put_setting(s.TRIAL_KEY,'bad')
    assert s.trial_epoch(path) is None


def test_chronological_stream_matches_unordered_and_never_uses_late_labels():
    h=train()+train('ETH')
    h[-1]=replace(h[-1],known=s.START+86)
    windows=[obs(s.START),obs(s.START,asset='ETH',p=.85),
             obs(s.START+300,asset='ETH',p=.85)]
    ordered=sorted(h+windows,key=lambda w:w.epoch)
    a=s.evaluate(iter(ordered),s.START+700,trial_start=s.START,ordered=True)
    b=s.evaluate(reversed(ordered),s.START+700,trial_start=s.START)
    assert a==b
    assert a['adaptive'].trace[0][2]=='BTC'
    assert a['reference'].trace[1][2]=='ETH'


def test_retrospective_uses_its_own_settlement_cutoff_and_portfolio():
    h=train()
    early=replace(obs(s.START),known=s.AUDIT_END)
    late=obs(s.START+78*300,winner='down')
    result=s.evaluate(h+[early,late],late.epoch+400,trial_start=late.epoch,audit_cutoff=s.AUDIT_END)
    audit=result['audit_reference']
    assert audit.decisions['общих окон']==76
    assert len(audit.trace)==1 and audit.result.opened and not audit.result.closed
    assert result['reference'].result.closed[0][2]==-3
    assert result['reference'].trace[0][6]==3
    assert len(result['adaptive'].result.closed)==2
    assert 'audit_reference' not in s.evaluate(h+[early],s.AUDIT_END-1,audit_cutoff=s.AUDIT_END)
