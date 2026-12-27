import json
import pytest
from app.report_decode import decode,report_cache,MAX_FRAMES

def test_cached_nested_data_immutable_and_scoped():
    raw='{"x":[{"y":1}]}'
    uncached=decode(raw); uncached["x"][0]["y"]=2
    with report_cache() as cache:
        assert decode(raw)==json.loads(raw)  # first encounter not cached
        item=decode(raw)
        assert item==json.loads(raw) and item is decode(raw)
        with pytest.raises(TypeError):item["x"][0]["y"]=2
        with pytest.raises(TypeError):item["x"].append(3)
        assert json.dumps(item)==json.dumps(json.loads(raw))
        assert cache.cache_info().hits==1
        with pytest.raises(json.JSONDecodeError):decode("{")
        for i in range(MAX_FRAMES+5):
            decode(str(i));decode(str(i))
        assert cache.cache_info().currsize==MAX_FRAMES
    assert cache.cache_info().currsize==0
    decode(raw)["x"][0]["y"]=3


def test_deep_byte_budget_evicts_without_retaining_oversize(monkeypatch):
    from app import report_decode as module
    monkeypatch.setattr(module,"MAX_BYTES",2000)
    with report_cache() as cache:
        for i in range(100):
            raw=json.dumps({"key":i,"nested":[{"s":"x"*100}]})
            decode(raw);decode(raw)
            assert cache.cache_info().retained_bytes<=2000
        assert cache.cache_info().currsize<100
        oversize=json.dumps({"x":"z"*3000})
        decode(oversize);decode(oversize)
        assert cache.cache_info().retained_bytes<=2000
