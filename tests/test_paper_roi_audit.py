from types import SimpleNamespace
from app import paper_roi_audit as audit, smart_window5 as smart, eth_fresh_reversal5 as eth, btc_fresh_resume5 as btc
from app.reverse5_sessions import Event


def test_exact_cost_and_pnl_only_closed():
    closing=[(100,3,3,'normal'),(200,2,-2,'normal')]
    result=SimpleNamespace(closed=closing,events=[Event('close',100,0,10,'up',3,.5,303,3,3),Event('close',200,100,110,'down',2,.4,301,1,-2),Event('open',300,200,300,'up',3,.3,298,1)])
    text=audit.summarize_result(result)
    assert '$+3.00' in text and '$-2.00' in text and '$+0.50' in text and '1.50' in text
    assert '45.45¢' in text and '$5.00' in text
    assert 'комиссия отдельно не выделена' in text


def test_invalid_missing_event_fail_closed():
    r=SimpleNamespace(closed=[(100,3,-3,'normal')],events=[])
    assert 'нет подтверждённых событий' in audit.summarize_result(r)
    assert 'нет закрытых' in audit.summarize_result(SimpleNamespace(closed=[],events=[]))


def test_confidence_small_sample():
    lo,hi=audit.wilson(1,1)
    assert .20<lo<.21 and hi==1
    assert audit.wilson(0,0) is None


def test_direction_observations_without_flow_only_fixed_phase():
    start=smart.START*1000
    def w(i,p,winner='up',known=None,offset=75100,features=True):
        s=start+i*300000
        return smart.Window('BTC',s,{0:(s+offset,{'probabilities':{'book_mid':p},'features':{'v':1,'state':'normal','prev5':-1.,'last5':-1.,'body1':-.7} if features else {}})},winner,known if known is not None else s//1000+310)
    ws=[w(0,.7),w(1,.3,'up'),w(2,.5),w(3,.8,known=start//1000+99999),w(4,.8,offset=70000),w(5,.7,features=False)]
    # Fixed independent midpoint/reversal benchmark, not selecting based on flow.
    a=audit.direction_observations(ws,smart.START+2000,smart.slot_for,lambda f:('up',None) if f else (None,None),('BTC',))
    assert '2/6' in a[1] and 'разворот 2/2' in a[1] and 'mid 1/2' in a[1]
    assert 'исход неизвестен 1' in a[2] and 'mid не определён 1' in a[2] and 'неверная фаза 1' in a[2] and 'разворот не определён 1' in a[2]


def test_eth_observations_extended_without_start_change():
    assert eth.END==btc.END and eth.START==btc.START
    assert eth.enrolled(eth.END-300,'ETH') and not eth.enrolled(eth.END,'ETH')
    assert not eth.enrolled(eth.START-300,'ETH')


def test_extra_observations_no_extended_smart_positions(tmp_path):
    import json
    from app.db import DB
    d=DB(tmp_path/'obs.sqlite',300)
    t=smart.END; slug=f'btc-updown-5m-{t}'
    assert not smart.enrolled(t,'BTC') and smart.observation_enrolled(t,'BTC')
    sampler=smart.Sampler()
    stamp=t+75.1
    assert sampler.due(slug,'BTC',t,stamp)==0
    sampler.record(d,slug,'BTC',t,0,stamp,{'v':1,'probabilities':{'book_mid':.65}})
    assert sampler.due(slug,'BTC',t,stamp) is None
    assert sampler.due(slug,'BTC',t,t+81.1) is None
    assert sampler.due(slug,'BTC',t,t+105.1) is None
    # Official settlement is joined via the ordinary sparse journal.
    d.log_market(slug,'BTC',t+300,15,int(stamp*1000),.5,'{}')
    d.finalize_market_log(slug,t+300,t+310,'up')
    assert smart.rows_for(d.path,t+400)==[]
    post=smart.rows_for(d.path,t+400,observer_only=True)
    assert len(post)==1 and post[0].winner=='up' and list(post[0].frames)==[0]
    assert not smart.replay(post,t+400,3,10,True).trace
    assert not smart.observation_enrolled(smart.OBS_END,'BTC')
