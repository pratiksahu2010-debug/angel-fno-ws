from app.indicators import Snap
from app.ledger import SignalLedger
from app.strategy import Signal

from .conftest import at


def test_identity_active_guard_and_later_candle_allowed(tmp_path):
    path = str(tmp_path / "ledger.sqlite3")
    ledger = SignalLedger(path)
    first = Signal("T1", "CALL", 100.0, 97.0, Snap(at(10, 0), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200))
    key = ledger.reserve_entry(first, at(10, 5), "CALL entry", 300)
    assert key is not None
    assert ledger.reserve_entry(first, at(10, 5), "duplicate", 300) is None

    later_while_open = Signal("T1", "CALL", 101.0, 98.0, Snap(at(10, 5), 101, 102, 100, 101, 100, 100, 61, 2, 31, 10, 26, 201))
    assert ledger.reserve_entry(later_while_open, at(10, 10), "overlap", 300) is None

    # Reopen the ledger to prove the active-trade lock survives process restart.
    ledger.close()
    ledger = SignalLedger(path)
    restored = ledger.active_trades(at(10, 10).date())
    assert len(restored) == 1 and restored[0]["token"] == "T1"

    assert ledger.close_trade("T1", "EXIT", 1800) == f"exit:{key.removeprefix('entry:')}"
    later_after_exit = Signal("T1", "CALL", 101.0, 98.0, later_while_open.snap)
    assert ledger.reserve_entry(later_after_exit, at(10, 10), "new candle", 300) is not None
    ledger.close()


def test_tightened_stop_is_persisted_and_never_loosened(tmp_path):
    path = str(tmp_path / "ledger.sqlite3")
    ledger = SignalLedger(path)
    sig = Signal("T1", "CALL", 100.0, 95.0, Snap(at(10, 0), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200))
    assert ledger.reserve_entry(sig, at(10, 5), "CALL entry", 300) is not None
    assert ledger.update_stop("T1", "CALL", 97.0)
    assert not ledger.update_stop("T1", "CALL", 96.0)
    ledger.close()
    ledger = SignalLedger(path)
    row = ledger.active_trades(at(10, 10).date())[0]
    assert row["stop"] == 97.0
    ledger.close()


def test_delivery_ledger_deduplicates_and_does_not_retry_ambiguous_send(tmp_path):
    path = str(tmp_path / "ledger.sqlite3")
    ledger = SignalLedger(path)
    assert ledger.queue_delivery("exit:one", "exit body", 1800)
    assert not ledger.queue_delivery("exit:one", "duplicate exit body", 1800)
    assert ledger.mark_sending("exit:one")
    ledger.close()

    ledger = SignalLedger(path)
    # A process restart cannot know whether Telegram accepted the request; it is not resent.
    assert ledger.next_delivery() is None
    assert ledger.db.execute("SELECT status FROM deliveries WHERE delivery_key='exit:one'").fetchone()["status"] == "unknown"
    ledger.close()



def test_trade_history_and_symbol_evaluation_are_persisted(tmp_path):
    ledger = SignalLedger(str(tmp_path / "ledger.sqlite3"))
    sig = Signal("T9", "PUT", 200.0, 205.0,
                 Snap(at(10, 0), 200, 201, 199, 200, 201, 201, 40, 2, 30, 10, 25, 200))
    key = ledger.reserve_entry(sig, at(10, 5), "PUT entry", 300, symbol="RELIANCE")
    assert key
    exit_key = ledger.close_trade("T9", "PUT exit", 1800, 195.0, "stop hit",
                                  at(10, 25).isoformat(), 5.0, 20)
    assert exit_key == f"exit:{key.removeprefix('entry:')}"
    row = ledger.db.execute("SELECT * FROM trade_history WHERE signal_key=?",
                            (key.removeprefix("entry:"),)).fetchone()
    assert row["symbol"] == "RELIANCE"
    assert row["exit_price"] == 195.0
    assert row["reason"] == "stop hit"
    assert row["holding_minutes"] == 20

    ledger.record_evaluation("RELIANCE", "T9", at(10, 0).isoformat(),
                             at(10, 5).isoformat(), "evaluated",
                             "entry_volume_rejected_low_relative_volume", None, 18.0, 0.62)
    ledger.record_evaluation("RELIANCE", "T9", at(10, 0).isoformat(),
                             at(10, 5).isoformat(), "signal", "signal_accepted", 8.2, 27.0, 1.4)
    evaluations = ledger.db.execute("SELECT * FROM symbol_evaluations").fetchall()
    assert len(evaluations) == 1
    assert evaluations[0]["outcome"] == "signal"
    assert evaluations[0]["quality_score"] == 8.2
    summary = ledger.analytics_summary()
    assert summary["accepted_signals"] == 1
    assert summary["closed_trades"] == 1
    assert summary["wins"] == 1
    assert summary["win_rate_percent"] == 100.0
    assert summary["evaluations"] == 1
    ledger.close()
