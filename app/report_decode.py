"""Bounded read-only JSON memoization scoped to a single aggregate PAPER report."""
from collections import OrderedDict, namedtuple
from contextlib import contextmanager
from contextvars import ContextVar
import json
import sys

_active = ContextVar("paper_report_decoder", default=None)
MAX_FRAMES = 8192
MAX_BYTES = 48*1024*1024  # estimated retained deep object sizes incl raw keys / per-entry overhead
MAX_SEEN = 32768
CacheInfo = namedtuple("CacheInfo","hits misses currsize retained_bytes")

def _readonly(*args, **kwargs):
    raise TypeError("report snapshot is read-only")

class _FrozenDict(dict):
    __setitem__ = __delitem__ = clear = pop = popitem = setdefault = update = __ior__ = _readonly

class _FrozenList(list):
    __setitem__ = __delitem__ = append = clear = extend = insert = pop = remove = reverse = sort = __iadd__ = __imul__ = _readonly

def _freeze(value):
    """Return frozen value with conservative allocation size (double-count shared leaves)."""
    size=0
    if isinstance(value,dict):
        items=[]
        for k,v in value.items():
            frozen,n=_freeze(v)
            items.append((k,frozen));size+=sys.getsizeof(k)+n
        value=_FrozenDict(items)
    elif isinstance(value,list):
        items=[]
        for v in value:
            frozen,n=_freeze(v)
            items.append(frozen);size+=n
        value=_FrozenList(items)
    return value,size+sys.getsizeof(value)

class _Cache:
    def __init__(self):
        self.items=OrderedDict()
        self.seen=OrderedDict()
        self.hits=self.misses=self.retained_bytes=0

    def __call__(self,raw):
        item=self.items.get(raw)
        if item is not None:
            self.hits+=1;self.items.move_to_end(raw)
            return item[0]
        self.misses+=1
        value=json.loads(raw)
        identifier=hash(raw)
        # One-use samples (especially quote diagnostics) don't occupy decoded
        # cache memory. A hash collision only triggers an unnecessary freeze.
        if identifier not in self.seen:
            self.seen[identifier]=None
            if len(self.seen)>MAX_SEEN:self.seen.popitem(last=False)
            return value
        self.seen.move_to_end(identifier)
        frozen,size=_freeze(value)
        weight=size+sys.getsizeof(raw)+256
        if weight>MAX_BYTES:return value
        while self.items and (len(self.items)>=MAX_FRAMES or self.retained_bytes+weight>MAX_BYTES):
            _,(_,old)=self.items.popitem(last=False);self.retained_bytes-=old
        self.items[raw]=(frozen,weight);self.retained_bytes+=weight
        return frozen

    def cache_info(self):
        return CacheInfo(self.hits,self.misses,len(self.items),self.retained_bytes)

    def cache_clear(self):
        self.items.clear();self.seen.clear();self.retained_bytes=0

def decode(raw):
    cache = _active.get()
    if cache is None or not isinstance(raw, str) or len(raw)>16384:
        return json.loads(raw)
    return cache(raw)

@contextmanager
def report_cache():
    cache = _Cache()
    token = _active.set(cache)
    try:
        yield cache
    finally:
        _active.reset(token)
        cache.cache_clear()
