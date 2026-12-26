import json
import pytest
from app import protection_fix5 as fix, fill5audit
from test_adaptive5 import feature

def frames(epoch,bad,good,winner='down'):
    start=epoch*1000
    def frame(up,dn,seen):
        return json.dumps(dict(vol5=['normal','up'],adaptive5=feature(state='normal'),
          up_asks=[[up,100]],down_asks=[[dn,100]],book_seen_ms={'up':seen,'down':seen},fee_schedule=[.05,1]))
    samples={75000:frame(.45,.56,start+75000),80000:frame(1.01-bad,bad,start+75000),
             85000:frame(1.01-good,good,start+85000)}
    return ('BTC',start,samples,winner,epoch+310)

@pytest.mark.parametrize('bad,good,category',[(.58,.565,'reject_pass'),(.56,.575,'pass_reject')])
def test_forward_diff_and_replay_is_prospective(bad,good,category):
    data=[frames(fix.START-300,bad,good),frames(fix.START,bad,good)]
    old=fill5audit.entry(data[-1][1],data[-1][2],9.,kind='protected',depth=True,retry_fresh=True)
    counts,portfolios=fix.compare(data,fix.START+84,'protected')
    assert not counts and not any(r.opened for r,a in portfolios)
    counts,portfolios=fix.compare(data,fix.START+85,'protected')
    assert counts['different']==1 and counts[category]==1
    assert sum(r.opened is not None for r,a in portfolios)==1
    assert bool(portfolios[0][0].opened)==(old[0] is not None)
    # Outcome after the actual close is used, never before.
    counts,portfolios=fix.compare(data,fix.START+309,'protected')
    assert sum(len(r.closed) for r,a in portfolios)==0
    counts,portfolios=fix.compare(data,fix.START+310,'protected')
    assert sum(len(r.closed) for r,a in portfolios)==1
    assert all(r.opened is None for r,a in portfolios)

def test_state_coverage_is_fixed_frame_and_old_snapshots_not_counted():
    r=frames(fix.START,.58,.565)
    a=json.loads(r[2][75000]);a['kraken_bbo']={'proxy_only':True,'coverage_seconds':59,
       'state_method':'receive_clock_bbo_state_max_age_3s','state_coverage_s':60,'state_twap60_usd':100,'proxy_twap60_usd':None}
    r[2][75000]=json.dumps(a)
    assert fix.state_coverage([r],fix.START+84)==(0,0,0)
    assert fix.state_coverage([r],fix.START+85)==(1,0,1)
    assert fix.enrolled(fix.START) and not fix.enrolled(fix.END)
