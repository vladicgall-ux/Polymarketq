import json
import pytest
from app import chart5, stress5
from test_adaptive5 import row,feature


def sample(price,*,state='normal',qty=1000,shift=0.,body=1.,epoch=stress5.START):
    _,start,samples,_,_=row(epoch,feat=feature(state=state),size=qty)
    for t,raw in list(samples.items()):
        p=json.loads(raw)
        ask=price+(shift if t>75000 else 0)
        p['up_asks']=[[1.01-ask,qty]];p['down_asks']=[[ask,qty]]
        p['chart5']={'v':chart5.VERSION,'state':state,'prev5':1.,'last5':1.,'body1':body}
        p['fee_schedule']=[.05,1]
        samples[t]=json.dumps(p)
    return start,samples


@pytest.mark.parametrize('price,shift',[(.4,0),(.4,.02),(.4,.03),(.22,0),(.69,0),(.08,0)])
def test_normal_baseline_matches_original(price,shift):
    s,w=sample(price,shift=shift)
    assert stress5.entry(s,w,9.,high=False,band='base')[0]==chart5.control(s,w,9.)[0]

def test_high_and_cheap_are_isolated_and_fees_paid():
    s,w=sample(.08,state='high')
    assert chart5.control(s,w,9.)[0] is None
    t,reason=stress5.entry(s,w,9.,high=True,band='cheap')
    assert reason is None and t[0]=='down'
    assert 9/t[1]==pytest.approx(.1045)
    assert stress5.entry(s,w,9.,high=False,band='cheap')[0] is None
    assert stress5.entry(s,w,9.,high=True,band='base')[0] is None
    s,w=sample(.04,state='high')
    t,_=stress5.entry(s,w,9.,high=True,band='cheap')
    assert 9/t[1]<.10

def test_full_depth_and_price_confirmation():
    s,w=sample(.04,state='high',qty=9)
    assert stress5.entry(s,w,9.,high=True,band='cheap')[1]=='не хватает глубины на полную ставку'
    s,w=sample(.08,state='high',shift=.03)
    assert stress5.entry(s,w,9.,high=True,band='cheap')[1]=='рост ask больше 2¢'
    s,w=sample(.20,state='high')
    assert stress5.entry(s,w,9.,high=True,band='mid')[0] is not None
    s,w=sample(.26,state='high')
    assert stress5.entry(s,w,9.,high=True,band='mid')[0] is None
