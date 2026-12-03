# Multi-Asset Quote Pipeline

Automated real-time market data pipeline tracking 33 financial instruments across European and US indices, interest-rate futures, FX pairs, commodities, and commodity ETCs. Built for continuous cycle-based execution in Google Colab as well as local Python environments, with OAuth2 refresh-token authentication and cloud synchronization to Dropbox (`/multi-asset-quote-pipeline`).

## Key Features

- **33-Asset Coverage:** Collects quotes concurrently via `ThreadPoolExecutor` (`MAX_WORKERS = 12`) across six asset groups:
  - *Indizes DE/EU:* DE 40 L&S, DAX®, MDAX, TecDAX, SDAX, EUWAX Sentiment, EURO STOXX 50, ATX, SMI
  - *Anleihen:* Bund-Future, Bobl-Future, Schatz-Future
  - *Indizes USA/Int:* US Industrial TTMZ, US 500 TTMZ, US Tech 100 TTMZ, Japan 225 TTMZ, Hang Seng
  - *Währungen:* EUR / USD, EUR / GBP, EUR / CHF, EUR / JPY, USD / JPY, EUR / NOK, EUR / AUD
  - *Rohstoffe:* Gold, Silber, Platin, L&S Brent Crude, L&S WTI Crude, L&S Natural Gas
  - *BS Commodities:* Euwax Gold II, Euwax Gold Core, Euwax Gold Traceable
- **Resilient Data Sourcing:** Queries Stooq CSV feeds first and falls back to Yahoo Finance intraday chart endpoints per symbol, with configured fallback values where needed.
- **SQLite History & Modern Export Formats:** Stores every poll snapshot in SQLite (`multi_asset_quotes.db`) and exports datasets to Apache Parquet (`multi_asset_quotes.parquet`, Snappy compression) and JSON Lines (`multi_asset_quotes.jsonl`).
- **Unattended Dropbox Sync:** Uses a persistent OAuth2 `refresh_token` together with `app_key` and `app_secret` to refresh short-lived access tokens automatically.
- **Secret-Safe Configuration:** Reads credentials from environment variables or Google Colab Secrets (`userdata`), keeping secrets out of the repository.

## Repository Structure

multi-asset-quote-pipeline/
├── .gitignore
├── README.md
├── requirements.txt
└── quote_pipeline.py

## Configuration & Secrets

Configure the following credentials via environment variables or Google Colab Secrets (key icon in the left sidebar):

| Variable / Secret | Description |
| :--- | :--- |
| `DROPBOX_APP_KEY` | Dropbox app key from the App Console |
| `DROPBOX_APP_SECRET` | Dropbox app secret from the App Console |
| `DROPBOX_REFRESH_TOKEN` | Long-lived OAuth2 refresh token (`token_access_type=offline`) |

### Obtaining a Refresh Token

1. Open the authorization URL in your browser (replace `<APP_KEY>`):
   https://www.dropbox.com/oauth2/authorize?client_id=<APP_KEY>&response_type=code&token_access_type=offline
2. Approve access and copy the authorization code.
3. Exchange the code for a `refresh_token` via `https://api.dropbox.com/oauth2/token` (`grant_type=authorization_code`), then save the `refresh_token` in your environment or Colab Secrets.

## Running in Google Colab

1. Upload `quote_pipeline.py` or paste its code into a Colab notebook.
2. Add `DROPBOX_APP_KEY`, `DROPBOX_APP_SECRET`, and `DROPBOX_REFRESH_TOKEN` to Colab Secrets (or set them in `os.environ`).
3. Run the pipeline. Each cycle (~30s interval by default):
   - Fetches all 33 instruments concurrently.
   - Saves rows to `multi_asset_quotes.db`.
   - Exports `multi_asset_quotes.parquet` and `multi_asset_quotes.jsonl`.
   - Uploads `multi_asset_quotes.parquet`, `multi_asset_quotes.jsonl`, and `multi_asset_quotes.db` to `/multi-asset-quote-pipeline` in Dropbox.

## Output Data Formats

### SQLite (`multi_asset_quotes.db`)

Table `quotes` stores collected records with columns: `id`, `fetched_at`, `category`, `asset_name`, `source_used`, `kurs`, `perf_pct`, `quote_time`, and `status`.

### Apache Parquet (`multi_asset_quotes.parquet`)

Written with Snappy compression for fast analytical queries in `pandas`, `pyarrow`, or `duckdb`:

import pandas as pd

df = pd.read_parquet("multi_asset_quotes.parquet")
print(df.tail(10))

### JSON Lines (`multi_asset_quotes.jsonl`)

One UTF-8 JSON object per line for streaming ingestion and inspection:

head -n 5 multi_asset_quotes.jsonl

## Notes & Limitations

- Public market endpoints (Stooq and Yahoo Finance) may rate-limit, delay responses, or return partial data outside trading hours; fallback values or `None` are recorded without stopping the loop.
- If a cycle takes longer than `POLL_INTERVAL_SECONDS` (`30s`), the next cycle starts immediately without negative sleep.
