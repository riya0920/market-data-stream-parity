"""Live: every trade from Kraken goes two ways AS SOON AS it is parsed.

Kraken -> parse_trade -> LiveTick
                           |-> way 1: one line in the recording file (raw copy)
                           |-> way 2: InstrumentTable -> instrument_id -> PartitionedLog

record_session.py only does way 1, and run_pipeline.py does way 2 later from
the file. Here both happen inside the receive loop, so the log fills while the
market is trading.

Kraken also sends a heartbeat message once a second (measured: 26 in 25 s,
1.0 s apart, even while trading). Heartbeats are not trades: they go to
FeedHealth (src/ops.py), never to parse_trade. They are what tells a quiet
market (heartbeats still coming: QUIET, do not page) from a dead connection
(heartbeats stopped too: BLIND, page).

Usage: python run_live.py --seconds 60
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from src.feed import KRAKEN_WS, parse_trade
from src.instruments import default_table, resolve_ticks
from src.log import PartitionedLog
from src.ops import FeedHealth, IngestLag
from src.alerting import evaluate, runbook_for
from src.instruments import Reject
from src.schema_registry import IncompatibleSchema, LOG_TRADE_SUBJECT, log_trade_registry

# A separate file, so a live run never overwrites the 541-trade recording that
# run_pipeline.py and the tests replay.
RECORDING = ROOT / "data" / "live_session.jsonl"
LOG_DIR = ROOT / "data" / "live_log"
REJECTS = ROOT / "data" / "live_rejects.jsonl"


def on_heartbeat_or_not(msg: dict, wall_ms: int, health: FeedHealth) -> bool:
    """A heartbeat goes to FeedHealth and stops there. Returns True if msg was one.

    Before this, run_live.py dropped heartbeats (`continue`), so a 40 s silence
    could not be told apart: quiet market, or dead socket?
    """
    if msg.get("channel") == "heartbeat":
        health.on_heartbeat(wall_ms)
        return True
    return False


def fan_out(tick, table, log: PartitionedLog, rec_fh, rej_fh):
    """Send one parsed tick both ways. Returns the log Record, or the Reject.

    Way 1 always happens first, so the raw copy holds every trade, even one the
    instrument table cannot place. Way 2 either appends to the log or writes a
    reject with its reason: every tick lands in exactly one of the two.
    """
    # way 1: the raw copy
    rec_fh.write(json.dumps(asdict(tick)) + "\n")
    rec_fh.flush()

    # way 2: instrument_id, then the log
    resolved, rejects = resolve_ticks([tick], table)
    if rejects:
        r = rejects[0]
        rej_fh.write(json.dumps({"symbol": r.symbol, "reason": r.reason,
                                 "seq": r.seq}) + "\n")
        rej_fh.flush()
        return r
    _, iid = resolved[0]
    try:
        # The log checks the record against the registered schema on the write.
        return log.append(tick.symbol, {
            "seq": tick.seq, "event_time_ms": tick.event_time_ms,
            "price_minor": tick.price_minor, "size": tick.size,
            "symbol": tick.symbol, "instrument_id": iid})
    except IncompatibleSchema as e:
        r = Reject(tick.symbol, "schema: {}".format(e), tick.seq)
        rej_fh.write(json.dumps({"symbol": r.symbol, "reason": r.reason,
                                 "seq": r.seq}) + "\n")
        rej_fh.flush()
        return r


async def run(seconds: float, symbols: list[str]) -> dict:
    import websockets

    table = default_table()                       # loaded once, before connecting
    log = PartitionedLog(LOG_DIR, partitions=4, registry=log_trade_registry(),
                         subject=LOG_TRADE_SUBJECT)
    RECORDING.parent.mkdir(parents=True, exist_ok=True)

    counts = {"ticks": 0, "appended": 0, "rejected": 0, "silences": 0, "heartbeats": 0}
    lags: list[int] = []
    health = FeedHealth()
    state = "HEALTHY"

    def report_state(now_ms: int) -> None:
        nonlocal state
        st = health.status(now_ms)
        if st["state"] != state:
            print("FEED  {} -> {}: {}".format(state, st["state"], st["action"]))
            state = st["state"]
            for a in evaluate(health, IngestLag(samples=list(lags)).report(), now_ms):
                print("ALERT {:<5} {:<20} -> {}  | runbook: {}".format(
                    a.severity, a.rule, a.owner, runbook_for(a)))
    loop = asyncio.get_event_loop()
    started = loop.time()

    async with websockets.connect(KRAKEN_WS, open_timeout=15) as ws:
        await ws.send(json.dumps({"method": "subscribe",
                                  "params": {"channel": "trade", "symbol": symbols}}))
        with RECORDING.open("a", encoding="utf-8") as rec, \
             REJECTS.open("a", encoding="utf-8") as rej:
            while loop.time() - started < seconds:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=20)
                except asyncio.TimeoutError:
                    counts["silences"] += 1       # 20 s with no message at all,
                    report_state(int(datetime.now().timestamp() * 1000))  # not even a heartbeat
                    continue
                wall_ms = int(datetime.now().timestamp() * 1000)
                msg = json.loads(raw)
                if on_heartbeat_or_not(msg, wall_ms, health):
                    counts["heartbeats"] += 1
                    report_state(wall_ms)
                    continue

                for t in parse_trade(msg, wall_ms):
                    counts["ticks"] += 1
                    lags.append(t.ingest_lag_ms)
                    health.on_tick(t.event_time_ms)
                    out = fan_out(t, table, log, rec, rej)
                    if hasattr(out, "reason"):
                        counts["rejected"] += 1
                        print("REJECT  {:<8} {}".format(out.symbol, out.reason))
                    else:
                        counts["appended"] += 1
                        print("{:<8} ${:>12,.2f}  lag {:>5}ms  -> {:<15} -> p{} offset {}".format(
                            t.symbol, t.price_minor / 100, t.ingest_lag_ms,
                            out.value["instrument_id"], out.partition, out.offset))

    lags.sort()
    counts["lag_p50_ms"] = lags[len(lags) // 2] if lags else None
    counts["lag_p99_ms"] = lags[int(len(lags) * 0.99)] if lags else None
    counts["partitions"] = {p: log.high_water_mark(p) for p in range(log.partitions)}
    counts["schema_refused"] = log.rejected
    now_ms = int(datetime.now().timestamp() * 1000)
    counts["health"] = health.status(now_ms)
    counts["alerts"] = evaluate(health, IngestLag(samples=list(lags)).report(), now_ms)
    return counts


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=60.0)
    ap.add_argument("--symbols", nargs="*", default=["BTC/USD", "ETH/USD"])
    args = ap.parse_args()

    print("live for {:.0f}s: {} -> {} AND -> {}".format(
        args.seconds, ", ".join(args.symbols), RECORDING.name, LOG_DIR.name))
    c = asyncio.run(run(args.seconds, args.symbols))

    print("\n" + "=" * 70)
    print("trades parsed      : {}".format(c["ticks"]))
    print("way 1  recorded    : {}  ({})".format(c["ticks"], RECORDING.name))
    print("way 2  in the log  : {}   rejected: {}".format(c["appended"], c["rejected"]))
    print("schema check       : every log record checked against {} v1, {} refused".format(
        LOG_TRADE_SUBJECT, c["schema_refused"]))
    print("log records per partition (whole log): {}".format(c["partitions"]))
    print("ingest lag p50 / p99 : {}ms / {}ms".format(c["lag_p50_ms"], c["lag_p99_ms"]))
    print("20 s silences      : {}".format(c["silences"]))
    h = c["health"]
    print("heartbeats         : {}   feed now: {} ({})".format(c["heartbeats"], h["state"], h["action"]))
    print("data gaps / heartbeat losses : {} / {}".format(h["data_gaps"], h["heartbeat_losses"]))
    for a in c["alerts"]:
        print("ALERT {:<5} {:<20} {}  -> {}  | runbook: {}".format(
            a.severity, a.rule, a.detail, a.owner, runbook_for(a)))
    ok = c["ticks"] == c["appended"] + c["rejected"]
    print("every trade went both ways (recorded = logged + rejected): {}".format(ok))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
