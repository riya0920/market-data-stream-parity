"""Late trades, one at a time, small enough to check by hand.

build_streaming has two kinds of late trade:

  late but in time   the trade is behind the newest one seen, but its bar is
                     still open (the watermark has not passed the bar's end).
                     It is added, and the bar counts one more revision.
  too late           its bar is already final. The bar's numbers do not
                     change; the trade goes to the late table and the bar is
                     marked suspect.

test_stream.py covers both inside a 20,000-trade run. These pin each case with
a handful of trades, and check that the late table can now be SAVED to Parquet
and read back, instead of being thrown away.

Every example uses one-minute bars and the 5 s watermark bound, so a bar is
final once the newest trade is more than 5 s past the bar's end.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.bars import build_streaming
from src.replay import Tick
from src.serving import ServingStore, archive_bars, archive_late_ticks

W, BOUND = 60_000, 5_000
T0 = 1_800_000_000_000            # 00:00 of a minute, so bar 0 is [T0, T0+60s)


def test_a_late_trade_whose_bar_is_still_open_revises_the_bar():
    # Arrival order: 0:10, 0:35, 1:02, then the trade from 0:50 (seq 3).
    # When seq 3 arrives the newest trade is 1:02, so seq 3 is behind it, but
    # the watermark is only 0:57: the 0:00 bar has not closed yet.
    # (No silence is longer than 30 s, so no gap is flagged.)
    arrivals = [Tick(1, T0 + 10_000, 100, 1),
                Tick(2, T0 + 35_000, 150, 1),
                Tick(4, T0 + 62_000, 400, 1),
                Tick(3, T0 + 50_000, 300, 1)]
    bars, late, stats = build_streaming(arrivals, W, BOUND)

    bar = bars[T0]
    assert bar.tick_count == 3              # seq 1, 2 and the late seq 3
    assert bar.revision == 1                # changed once after a newer trade
    assert stats.late_within_bound == 1
    assert stats.revisions_emitted == 1
    assert late == []                       # nothing went to the late table
    assert not bar.suspect
    # Close goes by the exchange's order (seq), not arrival order: seq 3 is
    # the last trade of the minute, so it is the close even though it came last.
    assert bar.open_minor == 100 and bar.close_minor == 300


def test_on_time_trades_do_not_count_as_revisions():
    arrivals = [Tick(1, T0 + 10_000, 100, 1),
                Tick(2, T0 + 35_000, 150, 1),
                Tick(3, T0 + 50_000, 300, 1),
                Tick(4, T0 + 62_000, 400, 1)]
    bars, late, stats = build_streaming(arrivals, W, BOUND)
    assert bars[T0].revision == 0
    assert stats.revisions_emitted == 0 and stats.late_within_bound == 0


def _too_late_session():
    """0:10, 0:40, 1:05, then the trade from 0:55. The 1:05 trade moves the
    watermark to 1:00, the 0:00 bar's end, so that bar is final first."""
    too_late = Tick(3, T0 + 55_000, 999, 1)
    arrivals = [Tick(1, T0 + 10_000, 100, 1),
                Tick(2, T0 + 40_000, 150, 1),
                Tick(4, T0 + 65_000, 400, 1),
                too_late]
    return arrivals, too_late


def test_a_trade_that_arrives_after_its_bar_is_final_goes_to_the_late_table():
    arrivals, too_late = _too_late_session()
    bars, late, stats = build_streaming(arrivals, W, BOUND)

    assert late == [too_late]
    assert stats.late_beyond_bound == 1
    bar = bars[T0]
    assert bar.suspect
    assert bar.suspect_reason == "late tick arrived after finalisation"
    # The bar people already saw does not change: still 2 trades, high 150.
    assert (bar.tick_count, bar.high_minor, bar.close_minor, bar.revision) == (2, 150, 150, 0)


def test_the_late_table_is_saved_and_can_be_read_back(tmp_path):
    """run_pipeline.py used to do `bars, _late, stats = ...` and drop the late
    table: a bar said "suspect" but nobody could see which trade made it so."""
    arrivals, too_late = _too_late_session()
    bars, late, _stats = build_streaming(arrivals, W, BOUND)
    archive_bars(bars, "BTC/USD", tmp_path)
    archive_late_ticks(late, "BTC/USD", tmp_path, W)

    store = ServingStore(tmp_path)
    saved = store.late_ticks("BTC/USD")
    assert list(saved.seq) == [3]
    assert int(saved.price_minor.iloc[0]) == 999
    assert int(saved.bar_start_ms.iloc[0]) == T0      # the bar it missed
    # ...and that bar is the one marked suspect in the bars table.
    saved_bars = store.bars("BTC/USD")
    missed = saved_bars[saved_bars.bucket_start_ms == T0].iloc[0]
    assert bool(missed.suspect)
    assert missed.suspect_reason == "late tick arrived after finalisation"
    # A symbol with no late trades gives an empty table, not an error.
    assert len(store.late_ticks("ETH/USD")) == 0
