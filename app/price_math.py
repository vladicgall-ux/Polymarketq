"""Bounded memoization of exact, already-observed close values (no time cache)."""
from functools import lru_cache
import math


@lru_cache(maxsize=32)
def closed_log_returns(closes: tuple):
    """Use exactly the original order, arithmetic and positivity gate."""
    return tuple(math.log(closes[i] / closes[i-1])
                 for i in range(1, len(closes))
                 if closes[i-1] > 0 and closes[i] > 0)


@lru_cache(maxsize=32)
def sigma_for_closed(closes: tuple):
    r = closed_log_returns(closes)
    if len(r) < 10:
        return None

    def rms(x):
        return math.sqrt(sum(v*v for v in x)/len(x))

    return max(rms(r[-15:]), rms(r))/math.sqrt(60.0)
