"""
validate_outputs.py
===================



Expected input files 
  data/processed/clean_ai_ml_data_jobs.csv
  data/processed/metrics_summary.csv
  data/raw/raw_arbeitnow_jobs.csv
  data/raw/raw_remoteok_jobs.csv
  data/raw/raw_himalayas_jobs.csv
  data/raw/raw_remotejobs_jobs.csv
  data/merged/merged_raw_jobs.csv

Run:
  python validate_outputs.py
"""

import os
import sys
import json
import logging
from datetime import datetime, date
from pathlib import Path

import pandas as pd
import numpy as np
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
PROCESSED_DIR = DATA_DIR / "processed"
RAW_DIR = DATA_DIR / "raw"
MERGED_DIR = DATA_DIR / "merged"
LOG_FILE = PROCESSED_DIR / "validation_log.txt"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

# ─────────────────────────── logging ────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE, mode="w", encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)

# ─────────────────────────── paths ──────────────────────────────────────────

RAW_FILES = {
    "Arbeitnow":    RAW_DIR / "raw_arbeitnow_jobs.csv",
    "RemoteOK":     RAW_DIR / "raw_remoteok_jobs.csv",
    "Himalayas":    RAW_DIR / "raw_himalayas_jobs.csv",
    "RemoteJobs.org": RAW_DIR / "raw_remotejobs_jobs.csv",
}

MERGED_FILE   = MERGED_DIR / "merged_raw_jobs.csv"
CLEAN_FILE    = PROCESSED_DIR / "clean_ai_ml_data_jobs.csv"
METRICS_FILE  = PROCESSED_DIR / "metrics_summary.csv"
REPORT_FILE   = PROCESSED_DIR / "quality_report.json"

# Mandatory columns that the final standardised dataset must contain
MANDATORY_COLUMNS = [
    "source", "job_id", "title", "company_name", "location_raw",
    "remote_status", "job_type", "category_raw", "tags_raw", "description",
    "publication_date", "job_url", "salary_text_raw", "salary_min_raw",
    "salary_max_raw", "currency_raw", "salary_min_usd", "salary_max_usd",
    "salary_mid_usd", "experience_years_min", "experience_years_max",
    "experience_bracket", "extracted_skills", "job_category_clean",
    "scrape_date",
]

VALID_REMOTE_STATUSES  = {"Remote", "On-site", "Hybrid", "Unknown"}
VALID_EXP_BRACKETS     = {"0-1", "1-3", "3-5", "5-8", "8+", "Not mentioned"}
SALARY_MISSING_COLS    = ["salary_min_raw", "salary_max_raw",
                          "salary_min_usd", "salary_max_usd", "salary_mid_usd"]

# ─────────────────────────── helpers ────────────────────────────────────────

def sep(title: str) -> None:
    """Print a visible section separator."""
    log.info("")
    log.info("=" * 70)
    log.info(f"  CHECK: {title}")
    log.info("=" * 70)


def load_csv(path: str, label: str = "") -> pd.DataFrame | None:
    """Load a CSV and return a DataFrame, or None on failure."""
    try:
        df = pd.read_csv(path, low_memory=False)
        log.info(f"  Loaded {label or path}  ->  {len(df):,} rows x {len(df.columns)} cols")
        return df
    except FileNotFoundError:
        log.error(f"  FILE NOT FOUND: {path}")
        return None
    except Exception as exc:
        log.error(f"  Failed to load {path}: {exc}")
        return None

# ─────────────────────────── CHECK 1 ────────────────────────────────────────

def check_api_response() -> dict:
    """
    CHECK 1 — API Response Check
    Verify that each source URL is still reachable and returns ≥1 job record.
    NOTE: this check does a LIVE probe; if you are offline it will fail gracefully.
    """
    sep("1 - API Response Check")

    sources = {
        "Arbeitnow":      "https://www.arbeitnow.com/api/job-board-api",
        "RemoteOK":        "https://remoteok.com/api",
        "Himalayas":       "https://himalayas.app/jobs/api/search?q=data&sort=recent&page=1",
        "RemoteJobs.org":  "https://remotejobs.org/api/v1/jobs?category=data-science&limit=5",
    }

    results = {}
    for name, url in sources.items():
        try:
            r = requests.get(url, timeout=15,
                             headers={"User-Agent": "Mozilla/5.0 (academic research)"})
            if r.status_code == 200:
                # Try to count records — each API has a different shape
                try:
                    data = r.json()
                    if isinstance(data, list):
                        count = len(data)
                    elif isinstance(data, dict):
                        # Arbeitnow wraps in {"data": [...]}
                        # Himalayas wraps in {"jobs": [...]}
                        for key in ("data", "jobs", "results", "items"):
                            if key in data and isinstance(data[key], list):
                                count = len(data[key])
                                break
                        else:
                            count = 1  # at least one top-level object
                    else:
                        count = 0
                except Exception:
                    count = -1  # non-JSON body

                status = "PASS" if count > 0 else "WARN (0 records)"
                log.info(f"  [{status:20s}]  {name}  ->  HTTP {r.status_code}, ~{count} records")
            else:
                status = f"FAIL (HTTP {r.status_code})"
                log.warning(f"  [{status:20s}]  {name}")
                count = 0
        except requests.RequestException as exc:
            status = f"FAIL ({type(exc).__name__})"
            log.warning(f"  [{status:20s}]  {name}  ->  {exc}")
            count = 0

        results[name] = {"url": url, "status": status, "record_count": count}

    return results


# ─────────────────────────── CHECK 2 ────────────────────────────────────────

def check_source_counts() -> dict:
    """
    CHECK 2 — Source Count Check
    Show raw job count from each individual raw CSV before merging.
    """
    sep("2 - Source Count Check (raw files before merging)")

    counts = {}
    total = 0
    for source, path in RAW_FILES.items():
        df = load_csv(path, source)
        n = len(df) if df is not None else 0
        counts[source] = n
        total += n
        flag = "OK" if n > 0 else "EMPTY"
        log.info(f"  {source:<20s}  {n:>6,} rows   [{flag}]")

    log.info(f"  {'TOTAL':<20s}  {total:>6,} rows")

    # Also report merged file count
    merged_df = load_csv(MERGED_FILE, "merged_raw_jobs.csv")
    merged_n = len(merged_df) if merged_df is not None else 0
    log.info(f"  {'merged_raw_jobs':<20s}  {merged_n:>6,} rows")

    counts["TOTAL_RAW"]  = total
    counts["MERGED_RAW"] = merged_n
    return counts


# ─────────────────────────── CHECK 3 ────────────────────────────────────────

def check_schema(df: pd.DataFrame) -> dict:
    """
    CHECK 3 — Schema Check
    Confirm all mandatory columns are present in the cleaned dataset.
    """
    sep("3 - Schema Check (mandatory columns)")

    present  = [c for c in MANDATORY_COLUMNS if c in df.columns]
    missing  = [c for c in MANDATORY_COLUMNS if c not in df.columns]
    extra    = [c for c in df.columns if c not in MANDATORY_COLUMNS]

    log.info(f"  Mandatory columns present : {len(present)} / {len(MANDATORY_COLUMNS)}")
    if missing:
        log.error(f"  MISSING COLUMNS: {missing}")
    else:
        log.info(f"  [PASS]  All mandatory columns present.")

    if extra:
        log.info(f"  Extra columns (not penalised): {extra}")

    return {
        "mandatory_total":   len(MANDATORY_COLUMNS),
        "present":           present,
        "missing":           missing,
        "extra_columns":     extra,
        "pass":              len(missing) == 0,
    }


# ─────────────────────────── CHECK 4 ────────────────────────────────────────

def check_duplicates(df: pd.DataFrame) -> dict:
    """
    CHECK 4 — Duplicate Check
    Show duplicate count in the clean file (should be 0 after KNIME dedup).
    Also show what the count looked like in the merged raw file.
    """
    sep("4 - Duplicate Check")

    # ── Clean file ──────────────────────────────────────────────────────────
    total_clean = len(df)

    # Primary dedup key: job_url (if column exists and non-null)
    if "job_url" in df.columns:
        url_dupes = df.duplicated(subset=["job_url"], keep="first").sum()
        url_non_null = df["job_url"].notna().sum()
        log.info(f"  Clean file rows              : {total_clean:,}")
        log.info(f"  Rows with non-null job_url   : {url_non_null:,}")
        log.info(f"  Duplicates by job_url        : {url_dupes:,}")
    else:
        url_dupes = None
        log.warning("  Column 'job_url' not found; skipping URL-based dedup check.")

    # Fallback key: title + company_name + source
    fallback_keys = [k for k in ["title", "company_name", "source"] if k in df.columns]
    if fallback_keys:
        fallback_dupes = df.duplicated(subset=fallback_keys, keep="first").sum()
        log.info(f"  Duplicates by {fallback_keys}: {fallback_dupes:,}")
    else:
        fallback_dupes = None

    # ── Merged raw file (before KNIME) ──────────────────────────────────────
    merged_df = load_csv(MERGED_FILE, "merged_raw_jobs")
    if merged_df is not None:
        merged_url_dupes = None
        if "job_url" in merged_df.columns:
            merged_url_dupes = merged_df.duplicated(subset=["job_url"], keep="first").sum()
            log.info(f"  Merged raw rows              : {len(merged_df):,}")
            log.info(f"  Duplicates in merged raw     : {merged_url_dupes:,}")
            log.info(f"  Removed by KNIME dedup       : {merged_url_dupes - (url_dupes or 0):,}")

    verdict = "PASS" if (url_dupes == 0 or url_dupes is None) else "WARN"
    log.info(f"  [{verdict}]")

    return {
        "clean_rows":           total_clean,
        "url_duplicates":       url_dupes,
        "fallback_duplicates":  fallback_dupes,
        "pass":                 url_dupes == 0 if url_dupes is not None else None,
    }


# ─────────────────────────── CHECK 5 ────────────────────────────────────────

def check_relevance_filter() -> dict:
    """
    CHECK 5 — Relevance Filter Check
    Show row count before (merged raw) and after (clean) AI/ML/Data filtering.
    """
    sep("5 - Relevance Filter Check (AI/ML/Data filtering)")

    merged_df = load_csv(MERGED_FILE, "merged_raw_jobs")
    clean_df  = load_csv(CLEAN_FILE,  "clean_ai_ml_data_jobs")

    merged_n = len(merged_df) if merged_df is not None else 0
    clean_n  = len(clean_df)  if clean_df  is not None else 0

    removed   = merged_n - clean_n
    kept_pct  = round(clean_n / merged_n * 100, 1) if merged_n else 0

    log.info(f"  Rows before filtering (merged raw)  : {merged_n:,}")
    log.info(f"  Rows after  filtering (clean)        : {clean_n:,}")
    log.info(f"  Rows removed                         : {removed:,}")
    log.info(f"  Retention rate                       : {kept_pct}%")
    verdict = "PASS" if clean_n > 0 else "FAIL (0 rows after filter)"
    log.info(f"  [{verdict}]")

    return {
        "before_filter": merged_n,
        "after_filter":  clean_n,
        "removed":       removed,
        "retention_pct": kept_pct,
        "pass":          clean_n > 0,
    }


# ─────────────────────────── CHECK 6 ────────────────────────────────────────

def check_missing_values(df: pd.DataFrame) -> dict:
    """
    CHECK 6 — Missing Value Check
    Show missing % for all key columns.
    """
    sep("6 - Missing Value Check")

    key_cols = [
        "title", "company_name", "job_url", "description",
        "publication_date", "salary_min_raw", "salary_max_raw",
        "salary_min_usd", "salary_max_usd", "salary_mid_usd",
    ]

    n = len(df)
    results = {}
    log.info(f"  {'Column':<25s}  {'Missing':>8s}  {'%Missing':>10s}  Status")
    log.info(f"  {'-'*25}  {'-'*8}  {'-'*10}  ------")

    for col in key_cols:
        if col in df.columns:
            missing = df[col].isna().sum()
            pct     = round(missing / n * 100, 2) if n else 0
            status  = "OK" if pct < 50 else "HIGH"
            # Salary fields are expected to have high missing rate — downgrade to INFO
            if col.startswith("salary") and pct >= 50:
                status = "EXPECTED"
            log.info(f"  {col:<25s}  {missing:>8,}  {pct:>9.1f}%  {status}")
            results[col] = {"missing": int(missing), "missing_pct": pct}
        else:
            log.warning(f"  {col:<25s}  (column not found)")
            results[col] = {"missing": None, "missing_pct": None}

    return results


# ─────────────────────────── CHECK 7 ────────────────────────────────────────

def check_dates(df: pd.DataFrame) -> dict:
    """
    CHECK 7 — Date Check
    Validate publication_date is parseable. Count invalid dates.
    """
    sep("7 - Date Check (publication_date)")

    if "publication_date" not in df.columns:
        log.warning("  Column 'publication_date' not found.")
        return {"pass": False, "reason": "column missing"}

    col = df["publication_date"].copy()
    total = len(col)
    null_before = col.isna().sum()

    parsed = pd.to_datetime(col, errors="coerce", infer_datetime_format=True)
    null_after  = parsed.isna().sum()
    invalid     = null_after - null_before          # newly turned NaT
    valid       = total - null_after

    # Date-range sanity: jobs should not be from the future or before 2010
    today = pd.Timestamp.today()
    future_dates  = (parsed > today).sum()
    ancient_dates = (parsed < pd.Timestamp("2010-01-01")).sum()

    log.info(f"  Total rows              : {total:,}")
    log.info(f"  Already null            : {null_before:,}")
    log.info(f"  Unparseable (became NaT): {invalid:,}")
    log.info(f"  Valid parsed dates      : {valid:,}")
    log.info(f"  Future dates (anomaly)  : {future_dates:,}")
    log.info(f"  Pre-2010 dates (anomaly): {ancient_dates:,}")

    if invalid == 0:
        log.info("  [PASS]  All non-null dates parsed successfully.")
    else:
        log.warning(f"  [WARN]  {invalid} date(s) could not be parsed.")

    return {
        "total":         total,
        "null_original": int(null_before),
        "invalid":       int(invalid),
        "valid":         int(valid),
        "future_dates":  int(future_dates),
        "ancient_dates": int(ancient_dates),
        "pass":          invalid == 0,
    }


# ─────────────────────────── CHECK 8 ────────────────────────────────────────

def check_remote_status(df: pd.DataFrame) -> dict:
    """
    CHECK 8 — Remote Status Check
    Every row must have one of: Remote, On-site, Hybrid, Unknown.
    """
    sep("8 - Remote Status Check")

    if "remote_status" not in df.columns:
        log.warning("  Column 'remote_status' not found.")
        return {"pass": False, "reason": "column missing"}

    value_counts = df["remote_status"].value_counts(dropna=False).to_dict()
    invalid_vals = {
        k: v for k, v in value_counts.items()
        if str(k) not in VALID_REMOTE_STATUSES and pd.notna(k)
    }
    null_count = df["remote_status"].isna().sum()

    log.info("  Distribution:")
    for status in VALID_REMOTE_STATUSES:
        cnt = value_counts.get(status, 0)
        pct = round(cnt / len(df) * 100, 1) if len(df) else 0
        log.info(f"    {status:<12s}: {cnt:>6,}  ({pct:.1f}%)")

    if null_count:
        log.warning(f"  NULL values   : {null_count:,}  ← should be 'Unknown'")
    if invalid_vals:
        log.warning(f"  Invalid values: {invalid_vals}")
    else:
        log.info("  [PASS]  No invalid remote_status values.")

    return {
        "distribution":   {str(k): int(v) for k, v in value_counts.items()},
        "null_count":     int(null_count),
        "invalid_values": {str(k): int(v) for k, v in invalid_vals.items()},
        "pass":           null_count == 0 and len(invalid_vals) == 0,
    }


# ─────────────────────────── CHECK 9 ────────────────────────────────────────

def check_salary(df: pd.DataFrame) -> dict:
    """
    CHECK 9 — Salary Check
    - Salary 0 should be null (not a real salary).
    - salary_mid_usd must not be computed from missing raw salary.
    """
    sep("9 - Salary Check (zeros -> null, USD integrity)")

    results = {}

    for col in ["salary_min_raw", "salary_max_raw", "salary_min_usd",
                "salary_max_usd", "salary_mid_usd"]:
        if col not in df.columns:
            continue
        zeros = (df[col] == 0).sum()
        if zeros:
            log.warning(f"  {col:<20s}: {zeros:,} zero values - should be null!")
        else:
            log.info(f"  {col:<20s}: 0 zero values   [OK]")
        results[f"{col}_zeros"] = int(zeros)

    # USD integrity: rows where salary_mid_usd is not null but salary_min_raw AND
    # salary_max_raw are both null -> that is a calculation from missing data
    if all(c in df.columns for c in ["salary_mid_usd", "salary_min_raw", "salary_max_raw"]):
        suspicious = df[
            df["salary_mid_usd"].notna() &
            df["salary_min_raw"].isna() &
            df["salary_max_raw"].isna()
        ]
        n_suspicious = len(suspicious)
        if n_suspicious:
            log.warning(
                f"  {n_suspicious:,} rows have salary_mid_usd but no raw salary - "
                "possible imputation error!"
            )
        else:
            log.info("  USD integrity check  [PASS] - no USD value calculated from missing raw salary.")
        results["usd_from_missing_raw"] = int(n_suspicious)
        results["pass"] = (
            results.get("salary_min_raw_zeros", 0) == 0 and
            results.get("salary_max_raw_zeros", 0) == 0 and
            n_suspicious == 0
        )

    return results


# ─────────────────────────── CHECK 10 ───────────────────────────────────────

def check_currency_conversion(df: pd.DataFrame) -> dict:
    """
    CHECK 10 — Currency Conversion Check
    Show detected currencies and verify Frankfurter API exchange-rate probe.
    """
    sep("10 - Currency Conversion Check")

    currency_info: dict = {}

    if "currency_raw" in df.columns:
        detected = df["currency_raw"].value_counts(dropna=False).to_dict()
        log.info("  Currencies detected in dataset:")
        for cur, cnt in detected.items():
            log.info(f"    {str(cur):<8s}: {cnt:,} rows")
        currency_info["detected"] = {str(k): int(v) for k, v in detected.items()}
    else:
        log.warning("  Column 'currency_raw' not found.")

    # Live Frankfurter probe
    log.info("  Probing Frankfurter API for exchange rates …")
    fx_rates: dict = {}
    fx_date  = "N/A"
    api_ok   = False

    for pair in [("EUR", "USD"), ("GBP", "USD"), ("PKR", "USD")]:
        try:
            url = f"https://api.frankfurter.dev/v2/rate/{pair[0]}/{pair[1]}"
            r   = requests.get(url, timeout=10)
            if r.status_code == 200:
                data = r.json()
                # Frankfurter v2 response: {"amount":1,"base":"EUR","target":"USD","rate":X,"date":"YYYY-MM-DD"}
                rate    = data.get("rate", data.get("rates", {}).get(pair[1]))
                fx_date = data.get("date", date.today().isoformat())
                fx_rates[f"{pair[0]}/USD"] = rate
                log.info(f"    {pair[0]}/USD = {rate}  (date: {fx_date})  [OK]")
                api_ok = True
            else:
                log.warning(f"    Frankfurter {pair[0]}/USD  HTTP {r.status_code}")
        except Exception as exc:
            log.warning(f"    Frankfurter {pair[0]}/USD failed: {exc}")

    currency_info["fx_rates"]     = fx_rates
    currency_info["fx_date"]      = fx_date
    currency_info["fx_source"]    = "Frankfurter API (https://frankfurter.dev/)"
    currency_info["api_reachable"] = api_ok

    if api_ok:
        log.info(f"  [PASS]  Exchange-rate source: Frankfurter API, date: {fx_date}")
    else:
        log.warning("  [WARN]  Frankfurter API unreachable; rates may have been cached at extraction time.")

    return currency_info


# ─────────────────────────── CHECK 11 ───────────────────────────────────────

def check_experience_brackets(df: pd.DataFrame) -> dict:
    """
    CHECK 11 — Experience Bracket Check
    Every row must have one valid experience bracket or 'Not mentioned'.
    """
    sep("11 - Experience Bracket Check")

    if "experience_bracket" not in df.columns:
        log.warning("  Column 'experience_bracket' not found.")
        return {"pass": False, "reason": "column missing"}

    value_counts = df["experience_bracket"].value_counts(dropna=False).to_dict()
    null_count   = df["experience_bracket"].isna().sum()
    invalid_vals = {
        k: v for k, v in value_counts.items()
        if str(k) not in VALID_EXP_BRACKETS and pd.notna(k)
    }
    total = len(df)

    log.info("  Distribution:")
    for bracket in ["0-1", "1-3", "3-5", "5-8", "8+", "Not mentioned"]:
        cnt = value_counts.get(bracket, 0)
        pct = round(cnt / total * 100, 1) if total else 0
        log.info(f"    {bracket:<15s}: {cnt:>6,}  ({pct:.1f}%)")

    if null_count:
        log.warning(f"  NULL values      : {null_count:,}  ← each row must have a bracket")
    if invalid_vals:
        log.warning(f"  Invalid brackets : {invalid_vals}")
    else:
        log.info("  [PASS]  No invalid experience brackets.")

    # Highlight 0-1 year jobs for the mandatory analysis question
    entry_level = value_counts.get("0-1", 0)
    log.info(f"  * Jobs for 0-1 year candidates: {entry_level:,}  ({round(entry_level/total*100,1) if total else 0}%)")

    return {
        "distribution":   {str(k): int(v) for k, v in value_counts.items()},
        "null_count":     int(null_count),
        "invalid_values": {str(k): int(v) for k, v in invalid_vals.items()},
        "entry_level_count": int(entry_level),
        "pass":           null_count == 0 and len(invalid_vals) == 0,
    }


# ─────────────────────────── CHECK 12 ───────────────────────────────────────

def check_output_files() -> dict:
    """
    CHECK 12 — Output File Check
    clean_ai_ml_data_jobs.csv and metrics_summary.csv must exist and be non-empty.
    """
    sep("12 - Output File Check")

    required_files = {
        "clean_ai_ml_data_jobs.csv": CLEAN_FILE,
        "metrics_summary.csv":       METRICS_FILE,
    }

    results = {}
    all_ok  = True

    for label, path in required_files.items():
        exists = os.path.isfile(path)
        if exists:
            size = os.path.getsize(path)
            try:
                df   = pd.read_csv(path, nrows=1)
                with open(path, encoding='utf-8', errors='replace') as f:
                    rows = sum(1 for _ in f) - 1  # fast row count
                empty = rows <= 0
            except Exception:
                rows  = -1
                empty = True

            status = "PASS" if (not empty) else "FAIL (empty)"
            log.info(f"  {label:<35s}  exists=Yes  rows~={rows:,}  size={size:,}B  [{status}]")
            results[label] = {"exists": True, "approx_rows": rows, "size_bytes": size, "pass": not empty}
            if empty:
                all_ok = False
        else:
            log.error(f"  {label:<35s}  exists=NO  [FAIL]")
            results[label] = {"exists": False, "pass": False}
            all_ok = False

    results["all_pass"] = all_ok
    return results


# ─────────────────────────── SUMMARY WRITER ─────────────────────────────────

def write_report(report: dict) -> None:
    """Write the full quality report to JSON."""
    Path("data/processed").mkdir(parents=True, exist_ok=True)
    with open(REPORT_FILE, "w") as f:
        json.dump(report, f, indent=2, default=str)
    log.info(f"\n  Quality report written -> {REPORT_FILE}")


def print_summary(report: dict) -> None:
    """Print a one-line pass/fail table at the end."""
    checks = [
        ("1  API Response Check",         report.get("check_1_api_response")),
        ("2  Source Count Check",          report.get("check_2_source_counts")),
        ("3  Schema Check",                report.get("check_3_schema")),
        ("4  Duplicate Check",             report.get("check_4_duplicates")),
        ("5  Relevance Filter Check",      report.get("check_5_filter")),
        ("6  Missing Value Check",         None),  # no single pass flag
        ("7  Date Check",                  report.get("check_7_dates")),
        ("8  Remote Status Check",         report.get("check_8_remote_status")),
        ("9  Salary Check",                report.get("check_9_salary")),
        ("10 Currency Conversion Check",   report.get("check_10_currency")),
        ("11 Experience Bracket Check",    report.get("check_11_experience")),
        ("12 Output File Check",           report.get("check_12_output_files")),
    ]

    log.info("")
    log.info("=" * 70)
    log.info("  VALIDATION SUMMARY")
    log.info("=" * 70)
    log.info(f"  {'Check':<40s}  {'Result':>8s}")
    log.info(f"  {'-'*40}  {'-'*8}")

    overall_pass = True
    for name, data in checks:
        if data is None:
            result = "N/A"
        elif isinstance(data, dict):
            p = data.get("pass") or data.get("all_pass")
            result = "PASS" if p else ("FAIL" if p is False else "INFO")
            if p is False:
                overall_pass = False
        else:
            result = "~ INFO"
        log.info(f"  {name:<40s}  {result:>8s}")

    log.info("=" * 70)
    overall = "ALL CHECKS PASSED" if overall_pass else "SOME CHECKS FAILED - see log for details"
    log.info(f"  {overall}")
    log.info("=" * 70)


# ─────────────────────────── MAIN ───────────────────────────────────────────

def main() -> None:
    log.info("")
    log.info("+----------------------------------------------------------------------+")
    log.info("|         DATA QUALITY VALIDATION                            |")
    log.info(f"|         {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}                                 |")
    log.info("+----------------------------------------------------------------------+")

    # Load cleaned file once — reused across multiple checks
    clean_df = load_csv(CLEAN_FILE, "clean_ai_ml_data_jobs.csv")
    if clean_df is None:
        log.error("Cannot load cleaned file. Aborting further checks that depend on it.")
        clean_df = pd.DataFrame()   # empty → downstream checks will report issues

    report: dict = {
        "run_timestamp": datetime.now().isoformat(),
        "clean_file":    CLEAN_FILE,
    }

    report["check_1_api_response"]   = check_api_response()
    report["check_2_source_counts"]  = check_source_counts()
    report["check_3_schema"]         = check_schema(clean_df)
    report["check_4_duplicates"]     = check_duplicates(clean_df)
    report["check_5_filter"]         = check_relevance_filter()
    report["check_6_missing_values"] = check_missing_values(clean_df)
    report["check_7_dates"]          = check_dates(clean_df)
    report["check_8_remote_status"]  = check_remote_status(clean_df)
    report["check_9_salary"]         = check_salary(clean_df)
    report["check_10_currency"]      = check_currency_conversion(clean_df)
    report["check_11_experience"]    = check_experience_brackets(clean_df)
    report["check_12_output_files"]  = check_output_files()

    print_summary(report)
    write_report(report)


if __name__ == "__main__":
    main()