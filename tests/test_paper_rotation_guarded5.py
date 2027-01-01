from app import paper_adaptive_forward5 as study


def test_switch_requires_twelve_resolved_samples_in_both_routes():
    epoch = 10 ** 12
    challenger = ("BTC", "minute")
    shadows = {route: [] for route in study.ROUTES}
    shadows[study.BASE] = [(epoch - n, .03) for n in range(1, 13)]
    shadows[challenger] = [(epoch - n, .25) for n in range(1, 12)]
    shadows[challenger].append((epoch, 1.))
    assert study.choose_guarded(epoch, shadows) == study.BASE
    assert study.choose_guarded(epoch + 1, shadows) == challenger
    shadows[study.BASE].pop()
    assert study.choose_guarded(epoch + 1, shadows) == study.BASE


def test_single_outlier_is_not_a_reason_to_switch():
    epoch = 10 ** 12
    challenger = ("BTC", "standard")
    shadows = {route: [] for route in study.ROUTES}
    shadows[study.BASE] = [(epoch - n, .05) for n in range(1, 13)]
    shadows[challenger] = [(epoch - n, -.04) for n in range(1, 12)]
    shadows[challenger].append((epoch - 12, 2.))
    assert study.choose_guarded(epoch, shadows) == study.BASE


def test_no_switch_on_a_tie_or_expired_history():
    epoch = 10 ** 12
    challenger = ("BTC", "standard")
    shadows = {route: [] for route in study.ROUTES}
    shadows[study.BASE] = [(epoch - n, .10) for n in range(1, 13)]
    shadows[challenger] = list(shadows[study.BASE])
    assert study.choose_guarded(epoch, shadows) == study.BASE
    shadows[challenger] = [(epoch - study.WARMUP - n, 2.) for n in range(1, 13)]
    assert study.choose_guarded(epoch, shadows) == study.BASE
