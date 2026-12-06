"""Symbol normalization: one venue symbol string in, one instrument_id out.

The pipeline ingests whatever string the venue puts on the wire, and that string
is not stable. Kraken alone speaks four dialects for the same instrument:

  wire (WebSocket v2)   BTC/USD
  REST wsname           XBT/USD      -- the *same* pair, spelled with XBT
  REST altname          XBTUSD
  REST pair key         XXBTZUSD     -- legacy X-/Z-prefixed asset codes

A downstream join keyed on the raw string double-counts BTC/USD against XBT/USD
and silently loses the ticks that used the other spelling. So every tick is
resolved to a single canonical `instrument_id` *before* it enters the log, and a
tick that cannot be resolved goes to a rejects table with a reason rather than
being dropped where nobody will see it.

The legacy asset codes are handled with an **explicit alias table**, not string
surgery. "Strip a leading X" happens to work for XXBT and XLTC and then quietly
mangles XRP (XXRP -> RP) and every asset whose real name starts with X. An
alias is a fact about one asset; a prefix rule is a guess about all of them.

`instrument_id` is `"<venue>:<BASE>-<QUOTE>"` built from the *canonical* base and
quote, so BTC/USD, XBT/USD, XBTUSD and XXBTZUSD all resolve to `kraken:BTC-USD`.
The id is a string and carries no ISO identity -- see the limits note in the
README: crypto venues have no MIC and these pairs have no ISIN.
"""
from __future__ import annotations

import json
import urllib.request
from dataclasses import dataclass
from pathlib import Path

VENUE = "kraken"

ROOT = Path(__file__).resolve().parents[1]
# Committed, curated snapshot of the AssetPairs response. Reference data comes
# from the venue and cannot be regenerated from a seed the way the synthetic
# session can, so unlike data/ it is checked in -- deterministically resolving
# the recorded session must not depend on a live network call.
BUNDLED_REFERENCE = ROOT / "reference" / "kraken_assetpairs.json"
# Runtime cache written by a live fetch. Gitignored (under data/); the fetch
# writes here and every later load reads the cache instead of the network.
DEFAULT_CACHE = ROOT / "data" / "kraken_assetpairs.json"

ASSETPAIRS_URL = "https://api.kraken.com/0/public/AssetPairs"

# Kraken's legacy asset codes -> the canonical asset symbol. This map is the
# whole point of the module and it has two invariants a test enforces:
#   total     -- every legacy-coded asset in the reference data appears here, so
#                nothing legacy leaks through unmapped into an instrument_id.
#   injective -- no two Kraken codes collapse to one canonical symbol, so two
#                distinct assets can never be merged by normalization.
# Modern Kraken assets (SOL, USDT, ADA, ...) already ship canonical and are
# intentionally absent: `canonical_asset` falls through to identity for them.
ASSET_ALIASES: dict[str, str] = {
    "XXBT": "BTC",   # bitcoin; Kraken also spells it XBT on the wsname
    "XETH": "ETH",
    "XLTC": "LTC",
    "XXRP": "XRP",
    "XXDG": "DOGE",
    "XXMR": "XMR",
    "XXLM": "XLM",
    "XZEC": "ZEC",
    "XETC": "ETC",
    "XREP": "REP",
    "XMLN": "MLN",
    "ZUSD": "USD",
    "ZEUR": "EUR",
    "ZGBP": "GBP",
    "ZJPY": "JPY",
    "ZCAD": "CAD",
    "ZAUD": "AUD",
    "ZCHF": "CHF",
}


def canonical_asset(code: str) -> str:
    """A single Kraken asset code -> its canonical symbol.

    Total by construction: an aliased legacy code maps through the table, and
    anything else is already canonical and maps to itself.
    """
    code = code.strip().upper()
    return ASSET_ALIASES.get(code, code)


def make_instrument_id(base: str, quote: str) -> str:
    return "{}:{}-{}".format(VENUE, base, quote)


@dataclass(frozen=True)
class Instrument:
    instrument_id: str
    kraken_pair: str      # the REST pair key, e.g. XXBTZUSD
    ws_name: str          # the REST wsname, e.g. XBT/USD
    base: str             # canonical, e.g. BTC
    quote: str            # canonical, e.g. USD
    venue: str            # "kraken" -- a string; crypto venues have no ISO MIC
    pair_decimals: int
    lot_decimals: int

    @property
    def canonical_slash(self) -> str:   # e.g. BTC/USD
        return "{}/{}".format(self.base, self.quote)


@dataclass(frozen=True)
class Reject:
    """A tick that resolved to no instrument. Never silently dropped."""
    symbol: str
    reason: str
    seq: int | None = None


class InstrumentTable:
    """Resolves any Kraken symbol spelling to one instrument_id.

    Built from an AssetPairs response by `build_instrument_table`. Resolution
    consults explicit indices keyed on every spelling the reference data carries
    (pair key, wsname, altname, canonical BASE/QUOTE, and the id itself), plus a
    canonicalized split for the wire form -- no prefix stripping, no substring
    guessing.
    """

    def __init__(self, instruments: list[Instrument],
                 extra_spellings: dict[str, str] | None = None):
        self._by_id: dict[str, Instrument] = {}
        self._index: dict[str, str] = {}   # any spelling -> instrument_id
        self.collisions: list[tuple[str, str, str]] = []

        for ins in instruments:
            prior = self._by_id.get(ins.instrument_id)
            if prior is not None and prior.kraken_pair != ins.kraken_pair:
                # Two distinct Kraken pairs canonicalizing to one id would merge
                # two instruments. Recorded, and asserted absent by a test.
                self.collisions.append(
                    (ins.instrument_id, prior.kraken_pair, ins.kraken_pair))
                continue
            self._by_id[ins.instrument_id] = ins
            for spelling in (ins.kraken_pair, ins.ws_name,
                             ins.canonical_slash, ins.instrument_id):
                if spelling:
                    self._index[spelling.upper()] = ins.instrument_id
        for spelling, iid in (extra_spellings or {}).items():
            if spelling and iid in self._by_id:
                self._index.setdefault(spelling.upper(), iid)

    def __len__(self) -> int:
        return len(self._by_id)

    def get(self, instrument_id: str) -> Instrument | None:
        return self._by_id.get(instrument_id)

    def instruments(self) -> list[Instrument]:
        return list(self._by_id.values())

    def resolve(self, symbol: str | None) -> str | None:
        """Return the one instrument_id for `symbol`, or None if it resolves to
        nothing. None is a decision the caller must route to a reject, never a
        value to drop."""
        if symbol is None:
            return None
        key = symbol.strip().upper()
        hit = self._index.get(key)
        if hit is not None:
            return hit
        # Wire form the reference data does not spell the same way (BTC/USD vs
        # the wsname XBT/USD): canonicalize each side through the alias table and
        # look the resulting id up. Still explicit -- the split is on the venue's
        # own delimiter, and each token goes through `canonical_asset`.
        if "/" in key:
            base_raw, _, quote_raw = key.partition("/")
            candidate = make_instrument_id(
                canonical_asset(base_raw), canonical_asset(quote_raw))
            if candidate in self._by_id:
                return candidate
        return None


def build_instrument_table(response: dict) -> InstrumentTable:
    """Build the table from a raw AssetPairs response (`{"error", "result"}`)."""
    if response.get("error"):
        raise ValueError("AssetPairs returned errors: {}".format(response["error"]))
    result = response["result"]
    instruments: list[Instrument] = []
    extra: dict[str, str] = {}
    for pair_key, p in result.items():
        base = canonical_asset(p["base"])
        quote = canonical_asset(p["quote"])
        iid = make_instrument_id(base, quote)
        instruments.append(Instrument(
            instrument_id=iid,
            kraken_pair=pair_key,
            ws_name=p.get("wsname", ""),
            base=base,
            quote=quote,
            venue=VENUE,
            pair_decimals=int(p["pair_decimals"]),
            lot_decimals=int(p["lot_decimals"]),
        ))
        altname = p.get("altname")
        if altname:
            extra[altname] = iid   # e.g. XBTUSD -> kraken:BTC-USD
    return InstrumentTable(instruments, extra)


def load_asset_pairs(cache_path: Path = DEFAULT_CACHE,
                     *, allow_network: bool = True, force: bool = False,
                     timeout: float = 20.0) -> dict:
    """Return the AssetPairs response, caching it on first fetch.

    Order: an existing cache (unless `force`), then a live fetch that writes the
    cache, then the committed reference snapshot. The snapshot last means a build
    with no cache and no network is still deterministic rather than a failure.
    """
    if cache_path.exists() and not force:
        return json.loads(cache_path.read_text(encoding="utf-8"))
    if allow_network:
        try:
            with urllib.request.urlopen(ASSETPAIRS_URL, timeout=timeout) as r:
                payload = json.loads(r.read().decode("utf-8"))
            if payload.get("error"):
                raise ValueError(payload["error"])
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_path.write_text(json.dumps(payload), encoding="utf-8")
            return payload
        except Exception:
            # Network is a convenience for refreshing the cache, not a hard
            # dependency: fall back to the pinned snapshot.
            pass
    return json.loads(BUNDLED_REFERENCE.read_text(encoding="utf-8"))


def load_reference_table() -> InstrumentTable:
    """Deterministic table from the committed snapshot. No cache, no network."""
    return build_instrument_table(
        json.loads(BUNDLED_REFERENCE.read_text(encoding="utf-8")))


def default_table(**kwargs) -> InstrumentTable:
    """Table from the cache-or-fetch-or-snapshot response."""
    return build_instrument_table(load_asset_pairs(**kwargs))


def resolve_ticks(ticks, table: InstrumentTable):
    """Split an iterable of ticks into (resolved, rejects).

    `resolved` is a list of (tick, instrument_id). Anything the table cannot
    place goes to `rejects` with a reason -- the invariant is that every tick
    lands in exactly one of the two lists, so nothing is lost between the wire
    and the log.
    """
    resolved = []
    rejects: list[Reject] = []
    for t in ticks:
        symbol = getattr(t, "symbol", None)
        iid = table.resolve(symbol) if symbol is not None else None
        if iid is None:
            reason = ("missing symbol on tick" if symbol is None else
                      "no instrument in the {} reference table for '{}'"
                      .format(VENUE, symbol))
            rejects.append(Reject(symbol=symbol or "", reason=reason,
                                  seq=getattr(t, "seq", None)))
        else:
            resolved.append((t, iid))
    return resolved, rejects
