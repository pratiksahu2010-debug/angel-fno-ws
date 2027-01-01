from app.strategy import hybrid_stop


def test_hybrid_call_stop_respects_atr_and_swing(cfg):
    cfg.max_stop_atr = 10
    prior = [(100, 101, 99, 100, 100) for _ in range(4)]
    prior.append((100, 102, 98, 101, 100))
    stop = hybrid_stop("CALL", 110.0, 2.0, prior, cfg)
    # ATR boundary = 107; swing boundary = 97.8, so the stop must sit below both.
    assert stop == 97.8


def test_hybrid_put_stop_respects_atr_and_swing(cfg):
    cfg.max_stop_atr = 10
    prior = [(100, 101, 99, 100, 100) for _ in range(5)]
    stop = hybrid_stop("PUT", 90.0, 2.0, prior, cfg)
    # ATR boundary = 93; swing boundary = 101.2, so the stop must sit above both.
    assert stop == 101.2


def test_hybrid_stop_rejects_excessive_structure_risk(cfg):
    prior = [(100, 101, 99, 100, 100) for _ in range(4)]
    prior.append((100, 110, 70, 100, 100))
    assert hybrid_stop("CALL", 100.0, 2.0, prior, cfg) is None
    assert hybrid_stop("PUT", 100.0, 2.0, prior, cfg) is None


def test_hybrid_stop_requires_full_swing_window(cfg):
    assert hybrid_stop("CALL", 100.0, 2.0, [(100, 101, 99, 100, 100)] * 4, cfg) is None


def test_hybrid_stop_rejects_invalid_atr_and_side(cfg):
    prior = [(100, 101, 99, 100, 100)] * 5
    assert hybrid_stop("CALL", 100.0, 0.0, prior, cfg) is None
    assert hybrid_stop("HOLD", 100.0, 2.0, prior, cfg) is None
