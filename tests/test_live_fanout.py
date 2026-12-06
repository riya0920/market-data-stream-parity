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


# ---- heartbeats: the one way to tell a quiet market from a dead connection ----

T0 = 1_787_237_000_000


def test_a_heartbeat_goes_to_feed_health_not_to_parse_trade():
    from run_live import on_heartbeat_or_not
    from src.ops import FeedHealth
    health = FeedHealth()
    assert on_heartbeat_or_not({"channel": "heartbeat"}, T0, health) is True
    assert health.last_heartbeat_ms == T0
    # a trade message is not a heartbeat: it goes on to parse_trade
    assert on_heartbeat_or_not({"channel": "trade", "data": []}, T0 + 1, health) is False
    assert health.last_heartbeat_ms == T0


def test_silence_with_heartbeats_is_quiet_and_without_is_blind():
    """40 s with no trades. Kraken keeps sending a heartbeat every second in
    one case, and nothing at all in the other. Same silence, two answers."""
    from run_live import on_heartbeat_or_not
    from src.ops import FeedHealth
    alive, dead = FeedHealth(), FeedHealth()
    for h in (alive, dead):
        h.on_tick(T0)
        on_heartbeat_or_not({"channel": "heartbeat"}, T0, h)
    for s in range(1, 41):                       # heartbeats keep coming
        on_heartbeat_or_not({"channel": "heartbeat"}, T0 + s * 1000, alive)
    now = T0 + 40_000
    assert alive.status(now)["state"] == "QUIET"      # flag bars, do NOT page
    assert dead.status(now)["state"] == "BLIND"       # page: connection dead


# ---- schema check on the live write ----

def test_the_live_log_refuses_a_record_with_the_wrong_shape(tmp_path):
    """A good trade is stamped log_trade v1. A trade whose price is a decimal
    instead of whole cents is refused by the schema check: it is still in the
    recording (way 1), it goes to rejects with a reason, and never reaches the log."""
    from src.schema_registry import LOG_TRADE_SUBJECT, log_trade_registry
    table = load_reference_table()
    log = PartitionedLog(tmp_path / "log", partitions=4,
                         registry=log_trade_registry(), subject=LOG_TRADE_SUBJECT)
    rec, rej = io.StringIO(), io.StringIO()
    good = _tick(1, "BTC/USD")
    bad = LiveTick(seq=2, event_time_ms=good.event_time_ms + 1, recv_time_ms=good.recv_time_ms + 1,
                   price_minor=71438.2, size=27_996, symbol="BTC/USD", side="buy")

    out_good = fan_out(good, table, log, rec, rej)
    out_bad = fan_out(bad, table, log, rec, rej)

    assert out_good.value["__subject"] == "log_trade" and out_good.value["__version"] == 1
    assert out_bad.reason.startswith("schema:") and "price_minor" in out_bad.reason
    assert len(rec.getvalue().splitlines()) == 2                 # way 1 has both
    assert [json.loads(l)["seq"] for l in rej.getvalue().splitlines()] == [2]
    assert sum(log.high_water_mark(p) for p in range(4)) == 1   # only the good one
    assert log.rejected == 1
