"""Symbol-normalization tests.

Four claims:
  1. every recorded tick in the existing session resolves to exactly one id;
  2. the alias mapping is total (over the reference data) and injective;
  3. an unknown pair is rejected with a reason, not dropped;
  4. the README parity numbers are unchanged now that the layer exists.
"""
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.feed import load_recording
from src.instruments import (ASSET_ALIASES, BUNDLED_REFERENCE, canonical_asset,
                             load_reference_table, resolve_ticks)

RECORDING = ROOT / "data" / "kraken_session.jsonl"


class _FakeTick:
    """A tick shaped like a LiveTick, for the reject path."""
    def __init__(self, symbol, seq=0):
        self.symbol = symbol
        self.seq = seq


@pytest.fixture(scope="module")
def table():
    # The committed snapshot, so the test is deterministic and offline -- it must
    # not depend on a live AssetPairs call to decide correctness.
    return load_reference_table()


@pytest.fixture(scope="module")
def reference():
    return json.loads(BUNDLED_REFERENCE.read_text(encoding="utf-8"))["result"]


@pytest.mark.skipif(not RECORDING.exists(),
                    reason="recorded session is gitignored; run record_session.py")
def test_every_recorded_tick_resolves_to_exactly_one_instrument(table):
    live = load_recording(RECORDING)
    assert live, "recording is empty"
    resolved, rejects = resolve_ticks(live, table)
    # Total: nothing fell between the two buckets.
    assert len(resolved) + len(rejects) == len(live)
    # Every recorded tick resolved, and each to a single id (resolve returns one
    # string, never a set) that exists in the table.
    assert rejects == [], "unresolved recorded ticks: {}".format(rejects[:5])
    for _tick, iid in resolved:
        assert isinstance(iid, str)
        assert table.get(iid) is not None
    # The session is BTC/USD + ETH/USD however the wire spelled them.
    assert {iid for _, iid in resolved} == {"kraken:BTC-USD", "kraken:ETH-USD"}


def test_alias_mapping_is_injective():
    # No two Kraken codes collapse to one canonical symbol -- normalization can
    # never merge two distinct assets.
    values = list(ASSET_ALIASES.values())
    assert len(set(values)) == len(values), "alias table maps two codes to one symbol"
    # And a canonical symbol is not itself an alias key (canonicalization is
    # idempotent), so resolving twice is a no-op.
    for code in ASSET_ALIASES:
        assert canonical_asset(canonical_asset(code)) == canonical_asset(code)


def test_alias_mapping_is_total_over_the_reference_data(table, reference):
    # Total: every asset code in the reference data canonicalizes, and every pair
    # resolves by all of its own spellings to one and the same id. Nothing legacy
    # leaks through -- no instrument_id contains a raw X-/Z-prefixed code.
    assert table.collisions == [], "two pairs collapsed to one id: {}".format(
        table.collisions)
    assert len(table) == len(reference), "a reference pair was dropped or merged"

    for pair_key, p in reference.items():
        ins = table.get("kraken:{}-{}".format(
            canonical_asset(p["base"]), canonical_asset(p["quote"])))
        assert ins is not None, "{} did not build an instrument".format(pair_key)
        ids = {table.resolve(pair_key), table.resolve(p["wsname"]),
               table.resolve(p["altname"]), table.resolve(ins.canonical_slash),
               table.resolve(ins.instrument_id)}
        assert ids == {ins.instrument_id}, \
            "{} resolves inconsistently across its spellings: {}".format(pair_key, ids)
        # Whenever a raw code differs from its canonical form, that difference
        # came from the explicit alias table, never from an accident.
        for raw in (p["base"], p["quote"]):
            if canonical_asset(raw) != raw:
                assert raw in ASSET_ALIASES


def test_unknown_pair_is_rejected_with_a_reason(table):
    ticks = [_FakeTick("BTC/USD", seq=1),      # resolves
             _FakeTick("FOO/BAR", seq=2),      # unknown pair
             _FakeTick(None, seq=3)]           # missing symbol
    resolved, rejects = resolve_ticks(ticks, table)
    assert [iid for _, iid in resolved] == ["kraken:BTC-USD"]
    assert len(rejects) == 2
    by_seq = {r.seq: r for r in rejects}
    assert "FOO/BAR" in by_seq[2].reason and by_seq[2].reason.strip()
    assert by_seq[3].reason.strip()          # missing-symbol also carries a reason
    # A reject is never a silent drop: it is a row with the offending symbol.
    assert by_seq[2].symbol == "FOO/BAR"


def test_readme_parity_numbers_are_unchanged():
    """The normalization layer touches identity, not the bar maths. run_parity.py
    is the source of the README's parity table, so its numbers must still hold."""
    out = subprocess.run([sys.executable, str(ROOT / "run_parity.py")],
                         capture_output=True, text=True, timeout=300)
    assert out.returncode == 0, out.stderr
    text = out.stdout
    expected = [
        "bars emitted              : 247",
        "duplicates suppressed     : 967",
        "late, within bound        : 124",
        "late, beyond bound        : 68",
        "bars flagged suspect      : 61",
        "mismatched bars           : 54",
        "bars only in one side     : 0 / 0",
        "match batch after their own late ticks go back  : 54",
        "still differ (UNEXPLAINED)                      : 0",
        "VERDICT                   : EXACT except 54 bars, each proved to differ "
        "only by its own late ticks",
    ]
    for line in expected:
        assert line in text, "README parity number changed or missing: {!r}".format(line)
