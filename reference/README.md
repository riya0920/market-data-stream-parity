# Instrument reference data

`kraken_assetpairs.json` is a small, curated snapshot of Kraken's public
[`AssetPairs`](https://api.kraken.com/0/public/AssetPairs) response, trimmed to
the fields `src/instruments.py` uses (`altname`, `wsname`, `base`, `quote`,
`pair_decimals`, `lot_decimals`, `status`).

Unlike everything under `data/`, this file is **committed**. Generated data is
gitignored because it is reproducible from a seed; reference data is not: it
comes from the venue and cannot be regenerated locally. Pinning a snapshot is
what lets the tests resolve the recorded session deterministically and offline,
without a live network call deciding whether the build passes.

To refresh it against the live endpoint (writes the runtime cache under `data/`):

```bash
python -c "from src.instruments import load_asset_pairs; load_asset_pairs(force=True)"
```

The pairs kept here exercise the cases that matter: a legacy-coded base *and*
quote (`XXBTZUSD → kraken:BTC-USD`), a cross pair where both sides alias
(`XETHXXBT → kraken:ETH-BTC`), and modern already-canonical assets that need no
alias (`SOLUSD`, `USDTZUSD`, `ADAUSD`).
