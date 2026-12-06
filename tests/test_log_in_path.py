"""The log must be IN the path that builds the bars, not beside it.

Regression: run_pipeline.py and run_pipeline_backend.py wrote every tick into
the log, drained it with a consumer group, and then built the bars (and the
archive) from the RECORDING instead of from the drained records. The log was
written, read and thrown away, so a lossy broker or a mangled record could not
change a single bar -- and the "identical fingerprint on Kafka" check could not
fail whatever the broker returned.

These tests corrupt what comes OUT of the log and require the bars to notice.
Both fail on the old code. Synthetic ticks keep them independent of the
gitignored recording, so they run in CI.
"""
import json
import sys
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import run_pipeline
import run_pipeline_backend as rpb
from src import backend as be
from src.bars import build_streaming
from src.feed import LiveTick, to_engine_ticks
from src.instruments import load_reference_table
from src.log import ConsumerGroup
from src.serving import ServingStore

SYMBOLS = ("BTC/USD", "ETH/USD")


def _ticks(n: int = 600) -> list:
    """Ten minutes of trades, one a second, on two symbols, prices moving."""
    base = 1_787_237_000_000
    return [LiveTick(seq=1_000 + i, event_time_ms=base + i * 1_000,
                     recv_time_ms=base + i * 1_000 + 400,
                     price_minor=7_000_000 + (i * 37) % 5_000, size=1_000 + i,
                     symbol=SYMBOLS[0] if i % 3 else SYMBOLS[1], side="buy")
            for i in range(n)]


def _direct_fingerprint(ticks) -> str:
    return rpb._fingerprint({
        s: build_streaming(to_engine_ticks(ticks, s), rpb.WIDTH_MS, rpb.BOUND_MS)[0]
        for s in SYMBOLS})


def test_backend_bars_are_built_from_the_drained_records(tmp_path, monkeypatch):
    monkeypatch.setattr(rpb, "LOG_DIR", tmp_path / "log")
    ticks = _ticks()

    honest = rpb.run_once("file", ticks)["fingerprint"]
    # The log is faithful, so bars from its records equal bars from the source.
    assert honest == _direct_fingerprint(ticks)

    drain = be.FileConsumer.drain_all

    def corrupted(self):
        records = drain(self)
        for r in records:
            r.value["price_minor"] = 1
        return records

    monkeypatch.setattr(be.FileConsumer, "drain_all", corrupted)
    tampered = rpb.run_once("file", ticks)["fingerprint"]
    assert tampered != honest, (
        "every record drained from the log was corrupted and the bar "
        "fingerprint did not change -- the bars are not built from the log")


def _run_pipeline(tmp_path, monkeypatch, ticks):
    rec = tmp_path / "session.jsonl"
    rec.write_text("\n".join(json.dumps(asdict(t)) for t in ticks) + "\n",
                   encoding="utf-8")
    monkeypatch.setattr(run_pipeline, "RECORDING", rec)
    monkeypatch.setattr(run_pipeline, "LOG_DIR", tmp_path / "log")
    monkeypatch.setattr(run_pipeline, "ARCHIVE", tmp_path / "archive")
    monkeypatch.setattr(run_pipeline, "default_table", load_reference_table)  # offline
    assert run_pipeline.main() == 0
    return ServingStore(tmp_path / "archive")


def test_pipeline_bars_and_archive_come_from_the_log(tmp_path, monkeypatch):
    poll = ConsumerGroup.poll

    def corrupted(self, partition, max_records=500):
        records = poll(self, partition, max_records)
        for r in records:
            r.value["price_minor"] = 1
        return records

    monkeypatch.setattr(ConsumerGroup, "poll", corrupted)
    store = _run_pipeline(tmp_path, monkeypatch, _ticks())

    for symbol in SYMBOLS:
        bars = store.bars(symbol)
        assert len(bars) and (bars.close_minor == 1).all(), (
            "{}: the log handed out price 1 on every record and the archived "
            "bars still show real prices -- they were not built from the log"
            .format(symbol))
        hour = store.hours_available(symbol)[0]
        archived = store.ticks_for_hour(symbol, hour)
        assert (archived.price_minor == 1).all(), (
            "{}: archived ticks did not come from the archiver group".format(symbol))


def test_pipeline_bars_match_the_source_when_the_log_is_honest(tmp_path, monkeypatch):
    """The guard in the other direction: building from the log must not change
    a single bar compared with building straight from the source ticks."""
    ticks = _ticks()
    store = _run_pipeline(tmp_path, monkeypatch, ticks)
    for symbol in SYMBOLS:
        expected = build_streaming(to_engine_ticks(ticks, symbol),
                                   run_pipeline.WIDTH_MS, run_pipeline.BOUND_MS)[0]
        got = store.bars(symbol)
        assert [int(x) for x in got.bucket_start_ms] == list(expected)
        for row in got.itertuples():
            b = expected[int(row.bucket_start_ms)]
            assert (row.open_minor, row.high_minor, row.low_minor, row.close_minor,
                    row.volume, row.tick_count) == (
                b.open_minor, b.high_minor, b.low_minor, b.close_minor,
                b.volume, b.tick_count)


def test_pipeline_log_records_are_schema_checked_and_stamped(tmp_path, monkeypatch):
    """run_pipeline.py's log now checks every record against log_trade v1 on
    the write and stamps the version, so a reader knows which shape wrote it."""
    import json
    _run_pipeline(tmp_path, monkeypatch, _ticks(50))
    lines = [json.loads(l) for f in sorted((tmp_path / "log").glob("partition-*.log"))
             for l in f.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 50
    assert all(l["value"]["__subject"] == "log_trade" and l["value"]["__version"] == 1
               for l in lines)
