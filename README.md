# capital-data

Daily market-data JSON for **Capital Intelligence** (ChatGPT Sites app).
Data generation lives here (GitHub Actions); the Sites app is
display-only and reads `data/latest.json`.

- Latest JSON (raw, CORS `Access-Control-Allow-Origin: *`):
  https://raw.githubusercontent.com/hachiware8008/capital-data/main/data/latest.json
- Snapshots: `data/snapshots/<YYYY-MM-DD>.json` (one per run, JST date)

## Schedule

`.github/workflows/update.yml` runs `scripts/fetch_data.py` at
**16:30 JST, Mon-Fri** (07:30 UTC) — after the Tokyo close, when the
latest US session is also final — and commits the result.
`workflow_dispatch` allows manual runs.

## Sources (free, no API key)

| Class | Source | Price type |
| --- | --- | --- |
| JP / US equities, indices, USD/JPY | Yahoo Finance chart API (`query1.finance.yahoo.com/v8/finance/chart`) | End-of-day close |
| Crypto (BTC / ETH / SOL) | CoinGecko free API (`simple/price`) | Spot at fetch time |

Notes and honesty rules:

- The Yahoo chart API is an **unofficial endpoint**. Values are
  end-of-day **reference prices for personal use**, not a licensed
  market-data feed. Do not redistribute commercially.
- Stooq was tested first and was unreachable from the build
  environment (connection timeout on every symbol), so it is not used.
- Each equity entry's `date` is the exchange session that close
  belongs to. If the newest session's bar is not yet published, the
  previous completed session is used — never a fabricated value.
- Crypto has no daily close in this pipeline: entries are spot
  prices, labelled `price_type: "spot"`, with `date: null`.
- Failures are never dropped silently: every symbol carries
  `status: "ok" | "error"` and an `error` message, and the workflow's
  health-check step fails the run when any symbol errored (after the
  data commit, so partial data is still published and labelled).

## JSON schema (`data/latest.json`)

```jsonc
{
  "schema_version": 1,
  "generated_at_utc": "2026-12-05T07:30:00Z",
  "generated_at_jst": "2026-12-05T16:30:00+09:00",
  "run_date_jst": "2026-12-05",
  "sources": { "...": "..." },
  "summary": { "total": 33, "ok": 33, "error": 0 },
  "symbols": [
    {
      "symbol": "7203", "name": "トヨタ自動車", "market": "JP",
      "currency": "JPY", "price_type": "daily_close",
      "date": "2026-12-04", "close": 3447.0, "prev_close": 3409.0,
      "change_pct": 1.11, "source": "yahoo_chart",
      "status": "ok", "error": null, "yahoo_symbol": "7203.T"
    }
    // crypto entries add "close_jpy" and "source_updated_at"
  ]
}
```

**Consumers must always display `generated_at_jst` next to the data**
so stale data can never masquerade as current prices.

## Universe

JP: 7203, 7974, 9984, 8593, 7011, 1605, 6857, 8035, 285A, 5016,
3350, 3231, 8306, 9432, 1911, 9434, 3391, 4222, 4404.
US: NVDA, MSFT, AMZN, PLTR, IONQ, RGTI, AEHR.
Indices: ^N225, ^GSPC, ^IXIC. FX: USD/JPY. Crypto: BTC, ETH, SOL.
Edit the lists at the top of `scripts/fetch_data.py` to change them.
This repository holds only public market data — no personal or
portfolio information.
