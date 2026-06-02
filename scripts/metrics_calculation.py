"""
METRICS GENERATION
Run inside container: python /app/scripts/metrics_calculation.py
"""

import os
import json
import pandas as pd
from datetime import datetime
from pathlib import Path

# =====================================================
# PATHS (project-root relative; works inside container or locally)
# =====================================================

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
PROCESSED_DIR = DATA_DIR / "processed"

INPUT_FILE = PROCESSED_DIR / "clean_ai_ml_data_jobs.csv"
OUTPUT_FILE_CSV = PROCESSED_DIR / "metrics_summary.csv"
OUTPUT_FILE_JSON = PROCESSED_DIR / "metrics_summary.json"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

if not INPUT_FILE.exists():
    raise FileNotFoundError(f"Clean data missing at: {INPUT_FILE}. Please run the preprocessing step first.")

df = pd.read_csv(INPUT_FILE)
metrics = {}

# =====================================================
# BASIC STATS
# =====================================================

metrics["total_jobs"] = int(len(df))

# =====================================================
# DATA EXTRACTION SOURCE VOLUMES
# =====================================================

if "source" in df.columns:
    for k, v in df["source"].value_counts().items():
        key = str(k).lower().replace(" ", "_").replace(".", "_")
        metrics[f"jobs_{key}"] = int(v)

# =====================================================
# CATEGORY DISTRIBUTION
# =====================================================

if "job_category_clean" in df.columns:
    for k, v in df["job_category_clean"].value_counts().items():
        key = str(k).lower().replace(' ', '_').replace('/', '_')
        metrics[f"category_{key}"] = int(v)

# =====================================================
# SENIORITY DISTRIBUTION
# =====================================================

if "seniority_level" in df.columns:
    for k, v in df["seniority_level"].value_counts().items():
        metrics[f"seniority_{str(k).lower()}"] = int(v)

# =====================================================
# REMOTE METRICS (Handles both binary flags and text strings)
# =====================================================
if "remote_status" in df.columns:
    rc = df["remote_status"].value_counts().to_dict()
    # Looks for integer 1, string '1', or string 'remote' case-insensitive
    metrics["remote_jobs"] = int(rc.get(1, 0) + rc.get('1', 0) + rc.get('Remote', 0) + rc.get('remote', 0))
    metrics["non_remote_jobs"] = int(metrics["total_jobs"] - metrics["remote_jobs"])
else:
    metrics["remote_jobs"] = 0
    metrics["non_remote_jobs"] = 0

# =====================================================
# SKILLS & EXPERIENCE ANALYTICS
# =====================================================

if "experience_years_min" in df.columns:
    valid_exp = df[df["experience_years_min"] > 0]["experience_years_min"]
    metrics["avg_experience_years"] = round(float(valid_exp.mean()), 2) if not valid_exp.empty else 0.0

if "num_skills" in df.columns:
    metrics["avg_skills_per_job"] = round(float(df["num_skills"].mean()), 2)

# =====================================================
# UNIQUE ENTITY CARDINALITIES
# =====================================================

if "company_name" in df.columns:
    metrics["unique_companies"] = int(df[df["company_name"] != "Not Specified"]["company_name"].nunique())

if "location_raw" in df.columns:
    metrics["unique_locations"] = int(df[df["location_raw"] != "Not Specified"]["location_raw"].nunique())

# =====================================================
# FINANCES & FRESHNESS
# =====================================================

salary_mask = df["salary_mid_usd"] > 0
salary_count = int(salary_mask.sum())
metrics["jobs_with_salary"] = salary_count

if salary_count > 0:
    metrics["avg_salary_usd"] = round(float(df[salary_mask]["salary_mid_usd"].mean()), 2)
else:
    metrics["avg_salary_usd"] = 0.0

if "days_since_posted" in df.columns:
    metrics["avg_days_since_posted"] = round(float(df["days_since_posted"].mean()), 2)

# =====================================================
# METADATA RUN INFORMATION
# =====================================================

metrics["pipeline_run_date"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
metrics["pipeline_status"] = "Success"

# =====================================================
# SAVE SUMMARY FILES (Both CSV and JSON formats)
# =====================================================

# 1. Save standard CSV summary
pd.DataFrame([metrics]).to_csv(OUTPUT_FILE_CSV, index=False)

# 2. Save JSON file for n8n Webhook Consumption
with open(OUTPUT_FILE_JSON, "w") as f:
    json.dump(metrics, f, indent=4)

# =====================================================
# CONSOLE OUTPUT LOGS
# =====================================================
print("-" * 50)
print("METRICS CALCULATION COMPLETE")
print("-" * 50)
print(f"Total Processed Listings : {metrics['total_jobs']}")
print(f"Salary Available Rate    : {salary_count} positions")
if salary_count > 0:
    print(f"Calculated Mean Salary   : ${metrics['avg_salary_usd']:,.2f} USD/yr")
print(f"CSV Metrics Manifest Saved: {OUTPUT_FILE_CSV}")
print(f"JSON Webhook Manifest Saved: {OUTPUT_FILE_JSON}")
print("-" * 50)