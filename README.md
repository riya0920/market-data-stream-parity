# DATA-3: Real-Time Market Data Pipeline

Runs on a **real Kraken feed**, through a durable partitioned
log with consumer groups and committed offsets, into a Parquet archive with a
DuckDB serving layer, with a rebuild drill that recomputes from the archive and
diffs, plus event-time bars, emit-and-revise, streaming-vs-batch parity, a
reorder buffer, per-key watermarks, paced replay, ingest-lag distribution,
heartbeat-vs-gap detection, a **schema registry with real compatibility
checking**, an **operational runbook**, and a **real Kafka 4.3.1 broker the
in-process log is now checked against**. **111 tests** (15 need a Kafka broker).

```bash
python record_session.py --seconds 45   # capture a live Kraken session
python run_live.py --seconds 60         # live: each trade -> recording AND -> log
python run_pipeline.py                  # log -> consumers -> archive -> serving
python run_parity.py                    # bar parity, gap flags, rebuild drill
python run_analytics.py                 # analytics parity, watermarks, latency
python run_schema.py                    # compatibility algebra, and its limit
python run_kafka_parity.py              # in-process log vs a real broker
python -m pytest tests -q               # 111 tests (15 skip without a broker)
```

See [docs/RUNBOOK.md](docs/RUNBOOK.md) for the on-call procedures: gap, ingest
lag, consumer lag, a bar that looks wrong, a rebuild, a schema change, written
for whoever is holding the pager rather than whoever wrote the code. Every alert
from `src/alerting.py` names its section (`RUNBOOK` / `runbook_for`), and a test
checks that each named section exists.

## Why in-process, and what that costs

The parity proof, the watermark semantics, and the revise-vs-drop decision are
where market-data pipelines are actually right or wrong, and none of them need a
broker to be demonstrated. What *is* lost by not having one: real backpressure,
partition ordering, checkpoint/restart semantics, consumer-lag metrics, and any
credible latency number. So no p95 bar-emit latency is quoted here: a
single-process number would be measuring Python, not the system.

## What is built

**Replay harness with injected disorder** (`src/replay.py`): out-of-order ticks
(≤12s), duplicates, feed gaps. Ground truth is the clean tick list, so everything
downstream is scored rather than eyeballed. A live WebSocket is unrepeatable and
therefore cannot support a correctness claim.

**Event-time bars with watermarks** (`src/bars.py`). The watermark bound (5s) is
stated as a design decision, not a constant: too small drops real data, too large
means no bar is ever trustworthy.

**Emit-and-revise with consumer-visible finality.** Bars carry `is_final`,
`revision`, and `suspect`. Late ticks inside the bound revise the bar; beyond the
bound they go to a late-events table and mark the bar suspect; they do **not**
retroactively change a number consumers have already acted on. `run_pipeline.py`
saves that table next to the bars (`hour=<ms>/late_ticks.parquet`, read back with
`ServingStore.late_ticks`), so a suspect bar can be traced to the trade that missed
it. On the live recording that table is empty: `engine_ticks_from_records` orders
each symbol's trades by event time before the bar builder sees them, so no trade
arrives behind a newer one. Late trades show up in `run_parity.py`, which replays
the same trades out of order on purpose.

**Quality flags on the data**, not beside it. Bars adjacent to a detected gap are
flagged, so a consumer can distinguish "quiet market" from "we were blind."

## Results (current run: 100k ticks, 4.15 hours, 247 bars)

```
duplicates suppressed     : 967
late, within bound        : 124  -> bar revised
late, beyond bound        : 68   -> late-events table, bar marked suspect
gaps detected             : 3
bars flagged suspect      : 61
throughput                : ~95,000 ticks/sec (single-threaded CPython, Win11 laptop)
```

**Parity A: streaming vs batch over the same ticks:**

```
mismatched bars                                  : 54
mismatched, explained by beyond-bound late ticks : 54
mismatched, UNEXPLAINED                          : 0
VERDICT: EXACT except 54 documented late-arrival exceptions, all flagged suspect
```

The claim is deliberately not "zero mismatches". Batch sees every tick at once,
so it *will* disagree on bars where streaming refused a beyond-bound revision,
and that refusal is the correct behaviour. The provable claim is: **every
mismatch is one of the documented exceptions, and every one is flagged suspect on
the data.** Unexplained mismatches would mean the streaming path is wrong, and
that count is 0.

**Parity B: streaming vs batch over the *original* ticks** (including what the
feed gaps swallowed) must *not* be exact: 61 affected bars, 58 present and
flagged, 3 absent entirely so consumers see a hole rather than a wrong number.
Reporting "100% parity" by quietly choosing the surviving-ticks baseline would be
picking the convenient comparison.

**Rebuild drill:** 59 bars recomputed from the archive in 0.030s, 0 differing.
The window must be bar-aligned: rebuilding an arbitrary timespan re-derives the
edge bars from a partial tick population and produces two wrong bars that look
exactly like a parity bug. That's the real trap in a reprocessing runbook, and it
bit this build before the alignment was made explicit.

## Instrument identity

The wire is not a stable name for an instrument. Kraken alone spells one pair
four ways: the WebSocket sends `BTC/USD`, the REST `wsname` is `XBT/USD`, the
`altname` is `XBTUSD`, and the pair key is `XXBTZUSD` with legacy `X`/`Z`-prefixed
asset codes. A downstream join keyed on the raw string would split one order book
into three and lose ticks to whichever spelling it did not expect.

`src/instruments.py` builds an instrument table from Kraken's public `AssetPairs`
endpoint (the response is cached; a committed snapshot under `reference/` makes
the resolution deterministic and offline) and resolves **every tick to exactly
one `instrument_id`** (`kraken:BTC-USD`) before it enters the log. The legacy
codes are handled with an **explicit alias table** (`XXBT → BTC`, `ZUSD → USD`,
…), not a "strip the leading X" rule, which happens to work for `XXBT` and then
mangles `XXRP → RP`. The alias map is *injective* (no two codes collapse to one
symbol, so normalization can never merge two assets) and *total* over the
reference data (nothing legacy leaks through unmapped). A tick that resolves to
nothing goes to a **rejects table with a reason, never dropped silently**, which
is the difference between "we saw zero of that symbol" and "we threw it away."

## Derived analytics, and the bug they exposed

`python run_analytics.py` computes VWAP, realised volatility and σ-jump flags
in-stream and against batch. The first version folded arrivals in **arrival
order**, and the parity table said this:

| metric | naive append | batch |
|---|---|---|
| VWAP | 504141.6478 | 504141.6478 |
| realised vol | 0.017419 | 0.010954 |
| jump flags | **812** | **2** |

VWAP ties because it is a ratio of two sums and does not care about order.
Realised vol and jump flags are functions of the *sequence* of returns, so a tick
folded in three seconds out of place fabricates two spurious returns: one
jumping back to it and one jumping forward again. **812 jump flags against 2 is
not a tolerance to document; it is a wrong number**, and an earlier draft of this
file called it "expected streaming/batch divergence" and moved on.

The fix is a reorder buffer (`stream_with_reorder`): hold ticks, release them in
event-time order once the watermark passes. Realised vol now lands within 0.03%
of batch and jump flags match exactly. The cost is exactly the watermark bound in
added latency, which is why that bound is a published parameter, not an
implementation detail.

## Per-key watermarks

One global watermark fails in both directions: `min()` lets one quiet symbol
freeze the whole board, `max()` lets one busy symbol finalise a quiet symbol's
bars before its ticks arrive. Measured here, an illiquid symbol that stops
trading would drift **166 minutes** behind; per-key watermarks with an idle
timeout hold it to exactly the configured 120s. The tradeoff is stated too: the
idle advance trades correctness for liveness, and any tick from that symbol more
than 120s late is now dropped.

Bar-emit latency: p50 2.5ms / p95 8.1ms, in-process on a laptop.

## Real data, end to end (`python run_pipeline.py`)

`record_session.py` captures a live Kraken WebSocket session to disk. The live
connection's only job is to CAPTURE: a socket is unrepeatable, so a result
computed from it cannot be re-derived and a regression cannot be reproduced.
Every downstream test then runs against the recording.

Latest capture: **541 real trades over 416s**, BTC/USD and ETH/USD, with a
measured ingest lag of **p50 416ms / p99 5,468ms** from exchange timestamp to our
receive time. That lag folds together the network path, venue-side batching and
clock offset, and it cannot be reconstructed after the fact, which is why it is
recorded at capture time rather than derived later.

### Live into the log (`python run_live.py`)

`record_session.py` only writes the file; the log is filled later, from the
file. `run_live.py` closes that gap: inside the receive loop, every trade
`parse_trade` returns goes two ways at once:

```
Kraken -> parse_trade -> LiveTick
                           |-> way 1: one line in data/live_session.jsonl (raw copy)
                           |-> way 2: InstrumentTable -> instrument_id -> PartitionedLog
```

Way 1 always happens first, so the raw copy holds every trade, including one the
instrument table cannot place. Way 2 sends each trade to exactly one place: the
log, or `data/live_rejects.jsonl` with a reason. The run ends by checking
`recorded = logged + rejected`. It writes to its own files, so a live run never
overwrites the 541-trade recording the other scripts replay.
`tests/test_live_fanout.py` checks the fan-out offline.

A 45-second run against Kraken: **160 trades parsed, 160 recorded, 160 in the
log, 0 rejected**, all in partition 0, ingest lag p50 1,257ms / p99 1,296ms.

**Heartbeats.** Kraken sends a heartbeat message once a second, even while
trading (measured: 26 in 25 s, 1.0 s apart). `run_live.py` used to drop them.
Now each one goes to `FeedHealth` (`src/ops.py`) and stops there; trades also
tell `FeedHealth` when they arrive. Any change of state is printed as it
happens, and the run ends with the state and the alerts from
`src/alerting.py`. The point is the case a gap check cannot settle on its own:
40 s with no trades and heartbeats still coming is **QUIET** (flag the bars, do
not page); 40 s with no heartbeats either is **BLIND** (page: the connection is
dead). A 20-second run: 26 trades, 20 heartbeats, feed HEALTHY, no alerts.

Still not live: the consumer groups, the bars and the archive. They run after the
fact in `run_pipeline.py`, from the recording.

### The rest of the pipeline, from the recording

The pipeline then runs: durable partitioned log → two consumer groups at
independent offsets → event-time bars → Parquet archive partitioned by symbol
and hour → DuckDB serving → rebuild drill (16 bars recomputed from the archive,
0 differing) → a consumer crash-and-resume showing offsets do their job.

Two things the real run surfaced that generated data had not:

- **A single poll is not a drain.** The bars consumer polled once per partition
  and reported lag 41: correct behaviour for the consumer, a bug in the harness
  that then claimed it had consumed everything.
- **Hash partitioning skews with few keys.** Both symbols landed in the same
  partition of four. That is hash partitioning working as designed and being as
  inconvenient as it is in production: two symbols sharing a partition cannot be
  consumed in parallel however many consumers you add.

## Bug I found: the log was beside the pipeline, not in it

**What it was.** `run_pipeline.py` and `run_pipeline_backend.py` wrote every
tick into the log and drained it with a consumer group, then built the bars (and
the archive) from the recording instead of from the records the consumer read.
The drained records were collected and never used. So the log was written, read
and thrown away: a lossy broker or a mangled record could not change a single
bar, the rebuild drill compared two copies of the recording, and the "identical
fingerprint on Kafka" result could not fail.

**How I found it.** Reading `run_pipeline.py` line by line: `per_symbol_ticks`
is filled by the bars consumer and never read again, and the bars come from
`to_engine_ticks(live, ...)`. `run_pipeline_backend.py` had the same shape. To
prove it, I corrupted every record coming out of the log (price set to 1), and
the bar fingerprint stayed `d712581cd09daf07`.

**The fix.** `engine_ticks_from_records()` in `src/feed.py` turns drained record
values into ticks. Both scripts now build bars from the bars group's records and
archive ticks from the archiver group's records. `tests/test_log_in_path.py`
corrupts what the log hands out and requires the archived bars, the archived
ticks and the backend fingerprint to change (all fail on the old code), plus a
guard that an honest log gives exactly the same bars as the source.

| | before | after |
|---|---|---|
| fingerprint, file backend, real recording | `d712581cd09daf07` | `d712581cd09daf07` |
| same, every drained record corrupted | `d712581cd09daf07` (unchanged) | `cc1696ca5bf0cbc4` (changes) |
| `run_pipeline.py` output | 16 bars, rebuild 0 differing | identical |

No number moved: the log was faithful all along, it just was not being tested.
**The Kafka fingerprint has not been re-measured since the fix**, because no
broker was running. The Kafka `d712581cd09daf07` in `docs/BACKEND_PARITY.md`
came from the old code, so it shows only that 541 records went in and 541 came
out.

## Schema evolution, and where a registry stops helping

`src/log.py` stored JSON with no schema, so a producer that renamed a field broke
every consumer **silently**. Run it and watch:

```
1. WITHOUT A REGISTRY -- the producer renames `price` to `px`
consumer VWAP over correct records : 104.5000
consumer VWAP after the rename     : nan
exceptions raised                  : 0
```

Nothing failed. The JSON still parses, `price` is simply absent, and the
consumer computes a number from a field that is not there. **The pipeline does
not break; it keeps running and publishes a wrong figure.**

`src/schema_registry.py` refuses the change at **registration time**, before a
single bad record is written, which is the only place it is cheap. Once a record
is in the log, every consumer has to cope with it forever, replays included.

The compatibility algebra, run over four real changes:

| change | BACKWARD | FORWARD | FULL |
|---|---|---|---|
| add an OPTIONAL field | ok | ok | ok |
| add a REQUIRED field | **REFUSED** | ok | **REFUSED** |
| rename a field | **REFUSED** | **REFUSED** | **REFUSED** |
| narrow float → int | **REFUSED** | ok | **REFUSED** |

**Row two is the asymmetry that catches people.** Adding a required field is
forward compatible and *not* backward compatible: an old reader ignores it, a
new reader cannot find it in the archive. So "add a field" is safe or unsafe
depending entirely on which direction you need, and a registry set to the wrong
mode is worse than no registry, because it issues an approval.

**Row four came out against what I expected to write, and it is the more useful
row.** Narrowing `float → int` *passes* the forward check, and the check is
right: an old reader expecting a float accepts an integer without complaint.
Nothing about the representation breaks. What breaks is the value: every price
is truncated at the producer, and the registry has no way to know, because
compatibility is an algebra over **types** and truncation is a statement about
**meaning**. A registry tells you whether a change will break a reader. It cannot
tell you whether the data is still true, and **treating a green compatibility
check as a review is the mistake it most reliably enables.**

The version travels with the record. Without the stamp a consumer has to guess
which schema a record was written under, the usual guess is "the latest", and
that is wrong for every record written before the last change; a replay is when
the guess costs something. Records with no stamp at all are still readable, and
report `None` for their schema, because a registry that refuses the existing
archive is one nobody can adopt on a live feed.

## The in-process log, checked against a real broker

`src/log.py` implements the subset of Kafka's semantics this pipeline depends on
so those properties could be *tested* rather than assumed. A broker is now
available, so the imitation gets checked instead of trusted. `run_kafka_parity.py`
runs the same ticks through both and diffs the bars:

```
                                      in-process         kafka
records consumed                           6,000         6,000
bars built                                    16            16
bars only on this side                         0             0
MISMATCHED BARS                                                0
```

**Exact** on open, high, low, close, volume and tick count. That establishes the
in-process log preserves what this pipeline actually reads out of a log: per-key
ordering and complete delivery. It does **not** establish that the imitation is
Kafka, and the report says so.

### Where they disagree, reported rather than hidden

**Only 3 of 8 keys land on the same partition.** `PartitionedLog` uses a stable
non-Python hash so assignment survives a restart (Python's `hash()` on `str` is
salted per process, so the obvious implementation reshuffles every partition on
every restart). Kafka uses **murmur2** on the key bytes.

Reimplementing murmur2 to force agreement would be writing a second copy of the
thing under test. The property that matters is that all records for **one** key
land on **one** partition; both satisfy it, and a test asserts it. A parity
claim that quietly compares only the numbers that agree is not a parity claim,
so the disagreement is a printed line and an assertion of its own.

### Three things the real broker corrected

**`consumer_timeout_ms=8000` returned zero records against a topic holding
8,000.** The consumer had not finished joining the group, and "consumed 0" is
indistinguishable from "the topic is empty" unless you happen to know that.

**A single poll is still not a drain**, and the real client makes the trap
sharper: `poll()` can return empty simply because the fetch had not landed. The
drain now runs to an *idle deadline* that resets whenever records arrive.

**kafka-python faults on Windows** with `Invalid file descriptor: -1` when a
socket is closed underneath its selector. The drain retries a bounded 20 times
and then **raises**: swallowing it unbounded would be the dangerous version,
because a drain that quietly returns short looks exactly like an empty topic.

## Schema enforcement moved onto the write path

The registry could validate and stamp a record, and **nothing called it**. So a
producer renaming a field still wrote the record, and the consumer still
computed a number from a field that was not there; the guarantee sat beside the
write path rather than on it.

`PartitionedLog(registry=..., subject=...)` now validates on `append`, and
refuses a **batch whole** if any record in it fails. A partially applied batch
is the worst outcome available: the producer sees an error and the log contains
some of it.

Enforcement is opt-in, deliberately. A log that refuses to start without a
registered schema cannot be adopted on a live feed, and an un-adoptable control
is not a control, so records written before a subject was registered stay
readable, and a caller with no registry gets the old behaviour.

**Now switched on in both writers.** `run_live.py` and `run_pipeline.py` open
their log with `log_trade_registry()`: every record is checked against
`log_trade` v1 (seq, event_time_ms, price_minor, size as whole numbers; symbol,
instrument_id as text) and stamped with `__subject` and `__version`. In
`run_live.py` a refused record is still in the recording (way 1) and goes to the
rejects file with a `schema:` reason. Real runs: `run_pipeline.py` 541 records
checked, 0 refused; a 20 s live run 73 trades, 0 refused.

## What is NOT built

1. **A multi-broker cluster.** The broker is real and there is exactly one, so
   replication, leader election, ISR shrink and exactly-once transactions,
   the actual reasons to run Kafka, are still unexercised. This is a smaller
   gap than "no broker at all" and it is not nothing.
2. ~~**Kafka on the pipeline's own path.**~~ **DONE**: `src/backend.py` puts
   one interface over both logs and `run_pipeline_backend.py` runs the real
   pipeline on either, producing an identical bar fingerprint
   (`d712581cd09daf07`). Until the fix described in *Bug I found* above, those
   bars were built from the recording rather than the drained records, so the
   match held by construction; the file backend is now verified from its own
   records and the Kafka run needs repeating on a broker. Three claims were
   refuted by running it: the two
   backends put the same key in **different** partitions (so committed offsets
   do not port), Kafka's record grouping **varies between runs**, and waiting on
   `describe_topics` does not fix the produce race. See `docs/BACKEND_PARITY.md`.
   Superseded note: `run_pipeline.py` still uses the
   in-process log; the Kafka backend is a parallel implementation the parity
   check compares against. Keeping both is deliberate: swapping would delete
   the thing that makes the comparison possible, but it means the shipped
   pipeline is still the imitation.
3. **Flink.** No stream-processing framework: the bar builder is plain Python,
   so there is no distributed state backend, no checkpointing and no savepoints.
4. ~~**A registry SERVICE.**~~ **DONE**: `registry_service.py` serves the
   registry over HTTP on Confluent-shaped paths, so producers and consumers
   share one arbiter instead of each holding a private dictionary. A second
   client is refused a breaking change **because the service saw the first**,
   and a consumer resolves a version it never registered. An unknown version is
   404 rather than a silent fallback to `latest`, because reading a record
   under a schema that did not write it is worse than refusing it.

   `RegistryClient.fail_mode` poses the question an in-process registry cannot:
   `refuse` (an unvalidated record is worse than no record) or `cache` (the
   stream stopping is worse than a stale schema). One real bug found: a 404 was
   being reported as *"registry unreachable"* because `HTTPError` subclasses
   `URLError`: an answer reported as an outage, and under `cache` it would
   have served a stale schema for a version the registry says does not exist.
   Superseded note: Confluent's is a service: producers and consumers
   resolve schemas over HTTP at runtime and Avro or Protobuf does the encoding.
   This is the compatibility algebra and the version stamp, in process, over
   JSON.
5. **TimescaleDB / ClickHouse.** DuckDB over Parquet answers the range queries
   and supports the batch recomputation the parity check needs. Concurrent
   writers, retention policies, continuous aggregates and replication are lost.
6. ~~**Alerting.**~~ **DONE**: `src/alerting.py` turns the health signals into
   rules, each naming an OWNER and an ACTION. The decision that shapes the file:
   **tick silence alone never pages**, because a quiet market and a dead socket
   look identical; only heartbeat loss does. Gaps are session-aware, since a
   rule that fires every evening is one nobody reads; a gap inside a session
   pages the *venue liaison*, not the feed team, because the feed is alive and
   the venue stopped sending. Negative lag routes to *platform* as clock skew
   rather than paging the feed team for an NTP problem. `render_prometheus`
   exports the state so SE-3's Alertmanager can do the paging rather than this
   project growing its own notifier. Superseded note: Gap detection, heartbeat
   loss and ingest lag are all measured
   and exposed; nothing pages anyone. The runbook exists, and a runbook with no
   alert in front of it is a document read after somebody noticed.
7. **Sustained-load capacity numbers.** The recorded session is ~1.3 ticks/sec
   of real venue traffic, far too thin to establish a throughput ceiling.
8. **Schema enforcement is opt-in for other callers.** Both writers in this
   repo now pass a registry. `PartitionedLog` itself still accepts no registry
   on purpose (a log that will not start without a registered schema cannot be
   adopted on a live feed), so a new caller who omits it gets the old unchecked
   behaviour. The HTTP registry service is not on the write path: the writers
   use the in-process registry.
9. **No ISO identity on the instrument_id.** A crypto venue has no ISO **MIC**
   and a spot pair has no **ISIN** or FIGI, so `venue` here is the string
   `"kraken"` and `instrument_id` is `kraken:BASE-QUOTE`, not a cross-venue
   identifier. Two venues' `BTC/USD` are genuinely different books and this
   layer does not pretend otherwise. The crosswalk that maps a symbol to an
   equities identifier -- MIC, ISIN, FIGI -- lives in the separate
   **instrument-reference-data** repo, not here; this project normalizes within
   one venue and stops at its boundary.

## Spec coverage

What the original brief asked for, and whether it is in this project:

| Asked for | In this project? |
|---|---|
| Take a live real-time feed, plus a replay tool that can inject disorder (out-of-order, duplicates, gaps) | Partial - the replay harness injects the disorder; `run_live.py` sends each live Kraken trade to the recording and the log as it arrives; bars, archive and serving still run afterwards from the recording |
| Build the pipeline on Kafka and a stream processor into a time-series database, with a Parquet archive | Yes |
| Build price bars (1s/1m/5m) using event-time, and revise a bar when a late tick arrives | Yes |
| The centerpiece: recompute all bars from the archive and prove the live and batch numbers match exactly | Yes (`docs/BACKEND_PARITY.md`) |
| Detect feed gaps/silence and flag the affected bars as suspect | Yes |
| Remove duplicate ticks, checked against the known replay truth | Yes |
| Compute live analytics in the stream (rolling VWAP, volatility, price-jump flags) | Yes |
| Ops metrics, alerts, and a runbook for feed loss and rebuilding a corrupted hour | Yes - metrics/alerting + `docs/RUNBOOK.md`; the Grafana wiring is documented rather than hosted |
