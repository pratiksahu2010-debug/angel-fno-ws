from app.strategy import hybrid_stop


def swing_bars(side):
    rows = [(100, 101, 99, 100, 100) for _ in range(9)]
    if side == "CALL":
        rows[4] = (99, 100, 98, 99, 100)
    else:
        rows[4] = (101, 102, 100, 101, 100)
    return rows


def test_hybrid_call_stop_uses_latest_confirmed_swing_low(cfg):
    cfg.max_stop_atr = 10
    stop = hybrid_stop("CALL", 110.0, 2.0, swing_bars("CALL"), cfg)
    # ATR boundary = 107; confirmed swing-low boundary = 97.8.
    assert stop == 97.8


def test_hybrid_put_stop_uses_latest_confirmed_swing_high(cfg):
    cfg.max_stop_atr = 10
    stop = hybrid_stop("PUT", 90.0, 2.0, swing_bars("PUT"), cfg)
    # ATR boundary = 93; confirmed swing-high boundary = 102.2.
    assert stop == 102.2


def test_hybrid_stop_rejects_excessive_structure_risk(cfg):
    rows = swing_bars("CALL")
    rows[4] = (71, 72, 70, 71, 100)
    assert hybrid_stop("CALL", 100.0, 2.0, rows, cfg) is None


def test_hybrid_stop_requires_full_swing_window(cfg):
    assert hybrid_stop("CALL", 100.0, 2.0, swing_bars("CALL")[:8], cfg) is None


def test_hybrid_stop_rejects_missing_confirmed_swing(cfg):
    flat = [(100, 101, 99, 100, 100)] * 9
    assert hybrid_stop("CALL", 100.0, 2.0, flat, cfg) is None


def test_hybrid_stop_rejects_invalid_atr_and_side(cfg):
    rows = swing_bars("CALL")
    assert hybrid_stop("CALL", 100.0, 0.0, rows, cfg) is None
    assert hybrid_stop("HOLD", 100.0, 2.0, rows, cfg) is None
