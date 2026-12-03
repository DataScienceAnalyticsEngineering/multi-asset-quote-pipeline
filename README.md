# Multi-Asset Quote Pipeline

Automated real-time market data pipeline tracking **33 financial instruments** across European/US indices, interest-rate futures, FX pairs, commodities, and commodity ETCs. Built for continuous cycle-based execution in Google Colab (as well as local Python environments) with automatic OAuth2 refresh-token authentication and cloud synchronization to Dropbox (`/Fin_projekt`).

---

## Key Features

- **33-Asset Coverage:** Collects quotes concurrently via a `ThreadPoolExecutor` (`MAX_WORKERS = 12`) across 6 asset groups:
  - *Indizes DE/EU* (DE 40 L&S, DAX®, MDAX, TecDAX, SDAX, EUWAX Sentiment, EURO STOXX 50, ATX, SMI)
  - *Anleihen* (Bund-Future, Bobl-Future, Schatz-Future)
  - *Indizes USA/Int* (US Industrial TTMZ, US 500 TTMZ, US Tech 100 TTMZ, Japan 225 TTMZ, Hang Seng)
  - *Währungen* (EUR / USD, EUR / GBP, EUR / CHF, EUR / JPY, USD / JPY, EUR / NOK, EUR / AUD)
  - *Rohstoffe* (Gold, Silber, Platin, L&S Brent Crude, L&S WTI Crude, L&S Natural Gas)
  - *BS Commodities* (Euwax Gold II, Euwax Gold Core, Euwax Gold Traceable)
- **Resilient Data Sourcing:** Queries Stooq CSV feeds first and falls back to Yahoo Finance intraday chart endpoints per symbol, with deterministic base fallback values where configured.
- **Historical Storage & Modern Export Formats:** Appends every poll snapshot into SQLite (`Fin_projekt.db`) and exports structured datasets into **Apache Parquet** (`Fin_projekt.parquet`, Snappy-compressed) and **JSON Lines** (`Fin_projekt.jsonl`).
- **Unattended Dropbox Sync:** Uses a persistent OAuth2 `refresh_token` together with `app_key` and `app_secret` so short-lived access tokens refresh automatically without manual re-authorization.
- **Secret-Safe Configuration:** Loads credentials from environment variables or Google Colab `userdata` secrets (`DROPBOX_APP_KEY`, `DROPBOX_APP_SECRET`, `DROPBOX_REFRESH_TOKEN`), avoiding hardcoded secrets in public commits.

---

## Repository Structure

```text
multi-asset-quote-pipeline/
├── .gitignore
├── README.md
├── requirements.txt
└── quote_pipeline.py   # Main collector & exporter (Parquet + JSONL + SQLite + Dropbox)
