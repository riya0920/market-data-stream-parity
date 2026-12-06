"""Streaming vs batch parity.

Two parity runs, and the difference between them is the whole lesson:

  A) streaming (disordered arrivals) vs batch over the SAME surviving ticks.
     Every mismatch must be PROVED to come from beyond-bound late ticks:
     put each bar's own late ticks back and it must equal batch.
  B) streaming vs batch over the ORIGINAL ticks (including the ones the feed
     gap swallowed). This must NOT be exact, and the gap flags are what tell
     a consumer which bars to distrust.

Exits 1 if any mismatch is unexplained, so CI can catch it.
"""
from __future__ import annotations

import copy
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from src.bars import _apply, _bucket, build_batch, build_streaming, parity
from src.replay import DisorderConfig, generate_session, replay

WIDTH_MS = 60_000


def explain(mismatched, late_events, width_ms):
    """Prove each mismatch instead of trusting its label.

    For every mismatched bar: copy it, apply ITS OWN late ticks to the copy,
    and compare with batch again. If they now match, the late ticks are the
    whole difference. If not, something else is wrong.
    Returns (explained, unexplained), two lists of bucket starts.
    """
    late_by_bucket = {}
    for t in late_events:
        late_by_bucket.setdefault(_bucket(t.event_time_ms, width_ms), []).append(t)

    explained, unexplained = [], []
    for k, s_bar, b_bar in mismatched:
        fixed = copy.deepcopy(s_bar)          # never touch the real, final bar
        for t in late_by_bucket.get(k, []):
            _apply(fixed, t, k)
        if fixed.key() == b_bar.key():
            explained.append(k)
        else:
            unexplained.append(k)
    return explained, unexplained


def main() -> int:
    cfg = DisorderConfig()
    truth = generate_session()
    arrivals, gap_starts, surviving = replay(truth, cfg)

    print("=" * 76)
    print("REPLAY")
    print("-" * 76)
    print("recorded ticks            : {:,}".format(len(truth)))
    print("survived the feed gaps    : {:,}  ({} gaps of {}s)".format(
        len(surviving), cfg.gap_count, cfg.gap_duration_ms // 1000))
    print("delivered to the pipeline : {:,}  (includes duplicates)".format(len(arrivals)))
    print("injected disorder         : {:.0%} out-of-order (<= {}ms), {:.0%} duplicates"
          .format(cfg.out_of_order_rate, cfg.max_delay_ms, cfg.duplicate_rate))
    print("watermark bound           : {}ms".format(cfg.watermark_bound_ms))

    t0 = time.perf_counter()
    stream_bars, late, stats = build_streaming(
        arrivals, WIDTH_MS, cfg.watermark_bound_ms)
    stream_secs = time.perf_counter() - t0

    print("\n" + "=" * 76)
    print("STREAMING")
    print("-" * 76)
    print("bars emitted              : {:,}".format(len(stream_bars)))
    print("duplicates suppressed     : {:,}".format(stats.duplicates_suppressed))
    print("late, within bound        : {:,}  -> bar revised".format(stats.late_within_bound))
    print("late, beyond bound        : {:,}  -> late-events table, bar marked suspect"
          .format(stats.late_beyond_bound))
    print("bar revisions emitted     : {:,}".format(stats.revisions_emitted))
    print("gaps detected             : {}".format(len(stats.gaps_detected)))
    print("bars flagged suspect      : {:,}".format(
        sum(1 for b in stream_bars.values() if b.suspect)))
    print("throughput                : {:,.0f} ticks/sec (single-threaded CPython,"
          " Windows 11 laptop)".format(len(arrivals) / stream_secs))

    # ---- A) parity against the same tick population -----------------------
    batch_surviving = build_batch(surviving, WIDTH_MS)
    a = parity(stream_bars, batch_surviving)
    print("\n" + "=" * 76)
    print("PARITY A: streaming vs batch, SAME ticks")
    print("-" * 76)
    print("bars batch / stream       : {:,} / {:,}".format(a["bars_batch"], a["bars_stream"]))
    print("mismatched bars           : {}".format(len(a["mismatched"])))
    print("bars only in one side     : {} / {}".format(
        len(a["only_in_stream"]), len(a["only_in_batch"])))
    print("mismatches per million    : {:.1f}".format(a["mismatches_per_million"]))

    # The old check only read the label. Kept here so you can compare.
    labelled = sum(1 for _, s_bar, _ in a["mismatched"]
                   if s_bar.suspect and "late tick" in s_bar.suspect_reason)
    explained, unexplained = explain(a["mismatched"], late, WIDTH_MS)
    print("mismatched with the late-tick label (old check) : {}".format(labelled))
    print("match batch after their own late ticks go back  : {}".format(len(explained)))
    print("still differ (UNEXPLAINED)                      : {}".format(len(unexplained)))
    print("VERDICT                   : {}".format(
        "EXACT" if a["exact"] else
        ("EXACT except {} bars, each proved to differ only by its own late ticks"
         .format(len(explained)) if not unexplained else
         "UNEXPLAINED MISMATCHES -- streaming path is wrong")))
    for k in unexplained[:5]:
        print("   unexplained bucket {}".format(k))

    # ---- B) parity against the full truth ---------------------------------
    batch_truth = build_batch(truth, WIDTH_MS)
    b_res = parity(stream_bars, batch_truth)
    print("\n" + "=" * 76)
    print("PARITY B: streaming vs batch over ORIGINAL ticks (must NOT be exact)")
    print("-" * 76)
    print("mismatched bars           : {}".format(len(b_res["mismatched"])))
    print("bars missing from stream  : {}".format(len(b_res["only_in_batch"])))
    print("of the affected bars, how many did the pipeline flag suspect?")
    affected = set(k for k, _, _ in b_res["mismatched"]) | set(b_res["only_in_batch"])
    flagged = sum(1 for k in affected
                  if k in stream_bars and stream_bars[k].suspect)
    missing = sum(1 for k in affected if k not in stream_bars)
    print("   affected bars          : {}".format(len(affected)))
    print("   present and flagged    : {}".format(flagged))
    print("   absent entirely        : {}  <- a consumer sees a HOLE, not a wrong bar"
          .format(missing))
    print("=" * 76)

    bad = unexplained or a["only_in_stream"] or a["only_in_batch"]
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())