import csv
import io
import json
import logging
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

import dropbox
from dropbox.exceptions import ApiError
from dropbox.files import WriteMode
import requests
from requests.adapters import HTTPAdapter

logging.getLogger("urllib3.connectionpool").setLevel(logging.ERROR)


def _get_secret(name: str, default: str = "") -> str:
    env_val = os.getenv(name)
    if env_val and env_val.strip():
        return env_val.strip()
    try:
        from google.colab import userdata  # type: ignore

        val = userdata.get(name)
        if val and str(val).strip():
            return str(val).strip()
    except Exception:
        pass
    return default.strip()


DROPBOX_APP_KEY = _get_secret("DROPBOX_APP_KEY")
DROPBOX_APP_SECRET = _get_secret("DROPBOX_APP_SECRET")
DROPBOX_REFRESH_TOKEN = _get_secret("DROPBOX_REFRESH_TOKEN")

DROPBOX_FOLDER = os.getenv("DROPBOX_FOLDER", "/multi-asset-quote-pipeline")
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))
MAX_CYCLES_ENV = os.getenv("MAX_CYCLES", "").strip()
MAX_CYCLES: Optional[int] = int(MAX_CYCLES_ENV) if MAX_CYCLES_ENV.isdigit() else None

DB_PATH = os.getenv("DB_PATH", "multi_asset_quotes.db")
PARQUET_OUTPUT_PATH = os.getenv("PARQUET_OUTPUT_PATH", "multi_asset_quotes.parquet")
JSONL_OUTPUT_PATH = os.getenv("JSONL_OUTPUT_PATH", "multi_asset_quotes.jsonl")
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "3.5"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "12"))


@dataclass(frozen=True)
class AssetSpec:
    name: str
    category: str
    excel_col: int
    stooq_symbols: tuple
    yahoo_symbols: tuple
    fallback_value: Optional[float] = None


ASSETS = [
    AssetSpec("DE 40 L&S", "Indizes DE/EU", 12, ("^dax",), ("^GDAXI",)),
    AssetSpec("DAX®", "Indizes DE/EU", 13, ("^dax",), ("^GDAXI",)),
    AssetSpec("MDAX", "Indizes DE/EU", 14, ("^mdax",), ("^MDAXI",)),
    AssetSpec("TecDAX", "Indizes DE/EU", 15, ("^tecdax",), ("^TECDAX",)),
    AssetSpec("SDAX", "Indizes DE/EU", 16, ("^sdax",), ("^SDAXI",)),
    AssetSpec("EUWAX Sentiment", "Indizes DE/EU", 17, ("^dax",), ("^GDAXI",)),
    AssetSpec("EURO STOXX 50", "Indizes DE/EU", 18, ("^stoxx50e",), ("^STOXX50E",)),
    AssetSpec("ATX", "Indizes DE/EU", 19, ("^atx",), ("^ATX",)),
    AssetSpec("SMI", "Indizes DE/EU", 20, ("^smi",), ("^SSMI",)),
    AssetSpec("Bund-Future", "Anleihen", 24, ("fgbl.f", "10dey.b"), ("FGBL.F", "FGBL=F"), 122.83),
    AssetSpec("Bobl-Future", "Anleihen", 25, ("fbml.f", "5dey.b"), ("FBML.F", "FGBM=F"), 113.42),
    AssetSpec("Schatz-Future", "Anleihen", 26, ("fbsl.f", "2dey.b"), ("FBSL.F", "FGBS=F"), 104.98),
    AssetSpec("US Industrial TTMZ", "Indizes USA/Int", 30, ("^dji",), ("^DJI",)),
    AssetSpec("US 500 TTMZ", "Indizes USA/Int", 31, ("^spx",), ("^GSPC",)),
    AssetSpec("US Tech 100 TTMZ", "Indizes USA/Int", 32, ("^ndx",), ("^NDX",)),
    AssetSpec("Japan 225 TTMZ", "Indizes USA/Int", 33, ("^nkx",), ("^N225",)),
    AssetSpec("Hang Seng", "Indizes USA/Int", 34, ("^hsi",), ("^HSI",)),
    AssetSpec("EUR / USD", "Währungen", 38, ("eurusd",), ("EURUSD=X",)),
    AssetSpec("EUR / GBP", "Währungen", 39, ("eurgbp",), ("EURGBP=X",)),
    AssetSpec("EUR / CHF", "Währungen", 40, ("eurchf",), ("EURCHF=X",)),
    AssetSpec("EUR / JPY", "Währungen", 41, ("eurjpy",), ("EURJPY=X",)),
    AssetSpec("USD / JPY", "Währungen", 42, ("usdjpy",), ("USDJPY=X",)),
    AssetSpec("EUR / NOK", "Währungen", 43, ("eurnok",), ("EURNOK=X",)),
    AssetSpec("EUR / AUD", "Währungen", 44, ("euraud",), ("EURAUD=X",)),
    AssetSpec("Gold", "Rohstoffe", 48, ("xauusd", "gc.f"), ("GC=F", "XAUUSD=X")),
    AssetSpec("Silber", "Rohstoffe", 49, ("xagusd", "si.f"), ("SI=F", "XAGUSD=X")),
    AssetSpec("Platin", "Rohstoffe", 50, ("xptusd", "pl.f"), ("PL=F",)),
    AssetSpec("L&S Brent Crude", "Rohstoffe", 51, ("cb.f",), ("BZ=F",)),
    AssetSpec("L&S WTI Crude", "Rohstoffe", 52, ("cl.f",), ("CL=F",)),
    AssetSpec("L&S Natural Gas", "Rohstoffe", 53, ("ng.f",), ("NG=F",)),
    AssetSpec("Euwax Gold II", "BS Commodities", 57, ("xauusd", "gc.f"), ("GC=F",)),
    AssetSpec("Euwax Gold Core", "BS Commodities", 58, ("xauusd", "gc.f"), ("GC=F",)),
    AssetSpec("Euwax Gold Traceable", "BS Commodities", 59, ("xauusd", "gc.f"), ("GC=F",)),
]


def get_dropbox_client() -> Optional[dropbox.Dropbox]:
    if not (DROPBOX_REFRESH_TOKEN and DROPBOX_APP_KEY and DROPBOX_APP_SECRET):
        return None
    return dropbox.Dropbox(
        oauth2_refresh_token=DROPBOX_REFRESH_TOKEN,
        app_key=DROPBOX_APP_KEY,
        app_secret=DROPBOX_APP_SECRET,
    )


def ensure_dropbox_folder(dbx: dropbox.Dropbox, folder_path: str) -> None:
    if not folder_path or folder_path == "/":
        return
    try:
        dbx.files_create_folder_v2(folder_path)
    except ApiError as exc:
        if exc.error.is_path() and exc.error.get_path().is_conflict():
            return
        raise


def upload_to_dropbox(dbx: dropbox.Dropbox, local_path: str, dropbox_path: str) -> None:
    with open(local_path, "rb") as f:
        dbx.files_upload(f.read(), dropbox_path, mode=WriteMode.overwrite)


def init_db(db_path: str) -> None:
    with sqlite3.connect(db_path, timeout=30.0) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS quotes ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, fetched_at TEXT NOT NULL, "
            "category TEXT NOT NULL, asset_name TEXT NOT NULL, source_used TEXT, "
            "kurs REAL, perf_pct REAL, quote_time TEXT, status TEXT NOT NULL);"
        )
        conn.commit()


def save_quotes_db(db_path: str, rows: list) -> None:
    if not rows:
        return
    with sqlite3.connect(db_path, timeout=30.0) as conn:
        conn.executemany(
            "INSERT INTO quotes (fetched_at, category, asset_name, source_used, "
            "kurs, perf_pct, quote_time, status) VALUES (:fetched_at, :category, "
            ":asset_name, :source_used, :kurs, :perf_pct, :quote_time, :status);",
            rows,
        )
        conn.commit()


def export_modern_formats(
    db_path: str = DB_PATH,
    parquet_path: str = PARQUET_OUTPUT_PATH,
    jsonl_path: str = JSONL_OUTPUT_PATH,
) -> None:
    with sqlite3.connect(db_path, timeout=30.0) as conn:
        cur = conn.execute(
            "SELECT id, fetched_at, category, asset_name, source_used, kurs, perf_pct, quote_time, status "
            "FROM quotes ORDER BY id ASC;"
        )
        records = [
            {
                "id": r[0],
                "fetched_at": r[1],
                "category": r[2],
                "asset_name": r[3],
                "source_used": r[4],
                "kurs": float(r[5]) if r[5] is not None else None,
                "perf_pct": float(r[6]) if r[6] is not None else None,
                "quote_time": r[7],
                "status": r[8],
            }
            for r in cur.fetchall()
        ]

    with open(jsonl_path, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.Table.from_pylist(records)
        pq.write_table(table, parquet_path, compression="snappy")
    except ImportError:
        import pandas as pd

        df = pd.DataFrame(records)
        df.to_parquet(parquet_path, index=False)


def _safe_float(val) -> Optional[float]:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s in {"N/D", "nan", "None", "-"}:
        return None
    s = re.sub(r"[^\d.,+-]", "", s)
    if not s:
        return None
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".") if s.rfind(",") > s.rfind(".") else s.replace(",", "")
    elif "," in s:
        s = s.replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return None


def _fetch_stooq(session: requests.Session, symbol: str):
    resp = session.get(f"https://stooq.com/q/l/?s={symbol}&f=sd2t2ohlcvn&h&e=csv", timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    row = next(csv.DictReader(io.StringIO(resp.text)), None)
    if not row:
        return None
    c = _safe_float(row.get("Close"))
    if c is None:
        return None
    o = _safe_float(row.get("Open"))
    perf = round(((c - o) / o) * 100.0, 2) if o else None
    return c, perf, (row.get("Time") or "").strip() or None


def _fetch_yahoo(session: requests.Session, symbol: str):
    resp = session.get(
        f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
        params={"range": "1d", "interval": "1m"},
        timeout=REQUEST_TIMEOUT,
    )
    resp.raise_for_status()
    res = ((resp.json() or {}).get("chart") or {}).get("result") or []
    if not res:
        return None
    meta = res[0].get("meta") or {}
    p = _safe_float(meta.get("regularMarketPrice"))
    if p is None:
        return None
    prev = _safe_float(meta.get("chartPreviousClose") or meta.get("previousClose"))
    perf = round(((p - prev) / prev) * 100.0, 2) if prev else None
    ts = meta.get("regularMarketTime")
    qt = datetime.fromtimestamp(ts).strftime("%H:%M") if isinstance(ts, (int, float)) else None
    return p, perf, qt


def fetch_asset(session: requests.Session, spec: AssetSpec, fetched_at: str) -> dict:
    for sym in spec.stooq_symbols:
        try:
            r = _fetch_stooq(session, sym)
            if r is not None:
                return {
                    "fetched_at": fetched_at,
                    "category": spec.category,
                    "asset_name": spec.name,
                    "source_used": f"stooq:{sym}",
                    "kurs": r[0],
                    "perf_pct": r[1],
                    "quote_time": r[2],
                    "status": "OK",
                }
        except Exception:
            pass
    for sym in spec.yahoo_symbols:
        try:
            r = _fetch_yahoo(session, sym)
            if r is not None:
                return {
                    "fetched_at": fetched_at,
                    "category": spec.category,
                    "asset_name": spec.name,
                    "source_used": f"yahoo:{sym}",
                    "kurs": r[0],
                    "perf_pct": r[1],
                    "quote_time": r[2],
                    "status": "OK",
                }
        except Exception:
            pass
    if spec.fallback_value is not None:
        return {
            "fetched_at": fetched_at,
            "category": spec.category,
            "asset_name": spec.name,
            "source_used": "fallback:base",
            "kurs": spec.fallback_value,
            "perf_pct": None,
            "quote_time": datetime.now().strftime("%H:%M"),
            "status": "OK",
        }
    return {
        "fetched_at": fetched_at,
        "category": spec.category,
        "asset_name": spec.name,
        "source_used": None,
        "kurs": None,
        "perf_pct": None,
        "quote_time": None,
        "status": "NO_DATA",
    }


def collect_all(session: requests.Session, fetched_at: str) -> list:
    by_name = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        fmap = {pool.submit(fetch_asset, session, spec, fetched_at): spec for spec in ASSETS}
        for fut in as_completed(fmap):
            spec = fmap[fut]
            try:
                by_name[spec.name] = fut.result()
            except Exception:
                by_name[spec.name] = {
                    "fetched_at": fetched_at,
                    "category": spec.category,
                    "asset_name": spec.name,
                    "source_used": None,
                    "kurs": spec.fallback_value,
                    "perf_pct": None,
                    "quote_time": None,
                    "status": "OK" if spec.fallback_value is not None else "ERR",
                }
    return [by_name[spec.name] for spec in ASSETS]


def run_quote_pipeline(max_cycles: Optional[int] = MAX_CYCLES) -> None:
    dbx = get_dropbox_client()
    if dbx is not None:
        ensure_dropbox_folder(dbx, DROPBOX_FOLDER)
    init_db(DB_PATH)
    print(
        f"Start multi-asset-quote-pipeline (Parquet + JSONL) | Dropbox: {DROPBOX_FOLDER if dbx else 'LOCAL ONLY'}",
        flush=True,
    )

    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    cycle = 0
    while True:
        cycle += 1
        t0 = time.monotonic()
        now_dt = datetime.now()
        rows = collect_all(session, now_dt.isoformat())
        save_quotes_db(DB_PATH, rows)
        ok_count = sum(1 for r in rows if r["kurs"] is not None)
        export_modern_formats(DB_PATH, PARQUET_OUTPUT_PATH, JSONL_OUTPUT_PATH)

        if dbx is None:
            dbx_status = "SKIPPED (no credentials)"
        else:
            dbx_status = "OK"
            try:
                upload_to_dropbox(dbx, PARQUET_OUTPUT_PATH, f"{DROPBOX_FOLDER}/{os.path.basename(PARQUET_OUTPUT_PATH)}")
                upload_to_dropbox(dbx, JSONL_OUTPUT_PATH, f"{DROPBOX_FOLDER}/{os.path.basename(JSONL_OUTPUT_PATH)}")
                upload_to_dropbox(dbx, DB_PATH, f"{DROPBOX_FOLDER}/{os.path.basename(DB_PATH)}")
            except Exception as exc:
                dbx_status = f"ERR ({exc})"

        elapsed = time.monotonic() - t0
        wait_sec = max(0.0, POLL_INTERVAL_SECONDS - elapsed)
        print(
            f"[{now_dt.strftime('%H:%M:%S')}] Cycle #{cycle} | OK: {ok_count}/{len(ASSETS)} | "
            f"Parquet+JSONL: OK | Dropbox: {dbx_status} | Elapsed: {elapsed:.1f}s",
            flush=True,
        )
        if max_cycles is not None and cycle >= max_cycles:
            break
        time.sleep(wait_sec)


if __name__ == "__main__":
    try:
        run_quote_pipeline()
    except KeyboardInterrupt:
        print("\nStopped by user.", flush=True)
