"""run_live.fan_out: every parsed trade goes two ways at once.

Way 1 (the raw recording) must hold EVERY trade, even one the instrument table
cannot place. Way 2 sends each trade to exactly one of: the log, or the rejects
file with a reason. No network: synthetic ticks and the committed reference
snapshot, so this runs in CI.
"""
import io
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from run_live import fan_out
from src.feed import LiveTick
from src.instruments import load_reference_table
from src.log import PartitionedLog


def _tick(seq: int, symbol: str) -> LiveTick:
    return LiveTick(seq=seq, event_time_ms=1_787_237_000_000 + seq,
                    recv_time_ms=1_787_237_000_400 + seq, price_minor=7_143_820,
                    size=27_996, symbol=symbol, side="buy")


def test_every_tick_goes_both_ways(tmp_path):
    table = load_reference_table()
    log = PartitionedLog(tmp_path / "log", partitions=4)
    rec, rej = io.StringIO(), io.StringIO()
    ticks = [_tick(1, "BTC/USD"), _tick(2, "ETH/USD"), _tick(3, "NOPE/USD"),
             _tick(4, "BTC/USD")]

    outs = [fan_out(t, table, log, rec, rej) for t in ticks]

    # way 1: all four trades, in arrival order, unchanged
    recorded = [json.loads(line) for line in rec.getvalue().splitlines()]
    assert [r["seq"] for r in recorded] == [1, 2, 3, 4]

    # way 2: three in the log with their instrument_id, one reject with a reason
    assert log.total_records() == 3
    assert [o.value["instrument_id"] for o in outs if hasattr(o, "value")] == [
        "kraken:BTC-USD", "kraken:ETH-USD", "kraken:BTC-USD"]
    rejected = [json.loads(line) for line in rej.getvalue().splitlines()]
    assert len(rejected) == 1 and rejected[0]["symbol"] == "NOPE/USD"
    assert "NOPE/USD" in rejected[0]["reason"]

    # nothing lost between the wire and the log
    assert len(recorded) == log.total_records() + len(rejected)


def test_one_symbol_keeps_its_order_in_one_partition(tmp_path):
    table = load_reference_table()
    log = PartitionedLog(tmp_path / "log", partitions=4)
    rec, rej = io.StringIO(), io.StringIO()
    outs = [fan_out(_tick(s, "BTC/USD"), table, log, rec, rej) for s in range(10, 15)]

    assert len({o.partition for o in outs}) == 1
    assert [o.offset for o in outs] == [0, 1, 2, 3, 4]
    assert [r.value["seq"] for r in log.read(outs[0].partition)] == [10, 11, 12, 13, 14]
