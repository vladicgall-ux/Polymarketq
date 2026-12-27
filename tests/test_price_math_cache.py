import math
import random

from app.feeds import sigma_per_sec
from app.price_math import closed_log_returns, sigma_for_closed
from app.strategy import classify


def _previous_sigma(klines):
    closes = [k['c'] for k in klines[:-1]]
    r = [math.log(closes[i] / closes[i-1]) for i in range(1,len(closes))
         if closes[i-1] > 0 and closes[i] > 0]
    if len(r) < 10: return None
    def rms(x): return math.sqrt(sum(v*v for v in x)/len(x))
    return max(rms(r[-15:]),rms(r))/math.sqrt(60.0)


def _previous_classify(closes):
    r = [math.log(closes[i] / closes[i-1]) for i in range(1,len(closes))
         if closes[i-1] > 0 and closes[i] > 0]
    if len(r) < 11: return 'insufficient_data'
    def rms(x): return math.sqrt(sum(v*v for v in x)/len(x))
    short,long_ = rms(r[-5:]),rms(r)
    if long_ > 0 and short > 1.8*long_: return 'volatile'
    if long_ > 0 and abs(sum(r[-10:])) > 2.5*long_*math.sqrt(10): return 'trending'
    return 'calm'


def compare(closes):
    rows=[dict(c=x) for x in closes]
    assert sigma_per_sec(rows)==_previous_sigma(rows)
    assert classify(closes)==_previous_classify(closes)


def test_exact_legacy_math_live_finalized_corrected_and_reordered():
    rng=random.Random(222)
    for _ in range(1000):
        n=rng.randrange(0,62)
        prices=[rng.uniform(49000,50500) for _ in range(n)]
        compare(prices)
        if prices:
            # Current close changes without modifying cached historical features.
            compare(prices[:-1]+[rng.uniform(40000,60000)])
            # Closed corrections, out-of-order values, rolling boundaries invalidate by value.
            if n>2:
                prices[1] *= 1.013
                compare(prices)
                compare(prices[1:]+[50000.])
                compare(prices[::-1])
    for invalid in [0,-1,float('nan')]:
        compare([100.+i for i in range(30)]+[invalid,100.,100.,99.])
        compare([100.+i for i in range(30)]+[invalid])


def test_bounded_cache_shared_prefix_and_live_tail_changes():
    closed_log_returns.cache_clear(); sigma_for_closed.cache_clear()
    prefix=tuple(50_000+i for i in range(60))
    rows=[dict(c=x) for x in (*prefix,50000)]
    before=sigma_per_sec(rows); classify([r['c'] for r in rows])
    assert closed_log_returns.cache_info().hits==1
    rows[-1]['c']=56000
    assert sigma_per_sec(rows)==before
    assert classify([r['c'] for r in rows])==_previous_classify([r['c'] for r in rows])
    assert sigma_for_closed.cache_info().hits==1
    rows[-2]['c']=55555
    compare([r['c'] for r in rows])
    assert sigma_for_closed.cache_info().misses==2
    for n in range(100): compare([50000.+n+i for i in range(61)])
    assert sigma_for_closed.cache_info().currsize <=32
    assert closed_log_returns.cache_info().currsize <=32


def test_special_float_keys_and_legacy_domain_errors():
    def outcome(fn, arg):
        try:
            value=fn(arg)
        except (ValueError, OverflowError, ZeroDivisionError) as exc:
            return type(exc), str(exc)
        return 'nan' if isinstance(value,float) and math.isnan(value) else value
    prefix=[50000.+x for x in range(50)]
    shared_nan=float('nan')
    for suffix in [[],[0.],[0.,100.],[-0.,100.],[shared_nan,100.],
                   [shared_nan,100.],[float('nan'),100.],
                   [float('inf'),float('inf')],[float('inf'),1.],
                   [1e300,1e-300,100.]]:
        closes=prefix+suffix
        rows=[dict(c=x) for x in closes]
        # Includes both the closed-history and live-tail placements.
        for p in (rows,rows+[dict(c=100.)]):
            c=[x['c'] for x in p]
            assert outcome(sigma_per_sec,p)==outcome(_previous_sigma,p)
            assert outcome(classify,c)==outcome(_previous_classify,c)
    for closes in ([],[0.],[-0.],[0.,1.],[1.,0.],[-0.,-0.]):
        compare(closes)
