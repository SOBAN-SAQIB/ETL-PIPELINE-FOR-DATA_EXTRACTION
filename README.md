# 🚀 Automated Job Market Data Orchestration Pipeline

An end-to-end containerized data engineering pipeline that automatically scrapes, processes, computes analytical aggregates, and delivers real-time email reports on the **AI/ML and Data Science** job market.

The infrastructure is fully containerized via **Docker Compose**, cleanly separating the orchestration core (**Apache Airflow**) from the downstream automation service (**n8n**).

---

## 📋 Table of Contents

- [Architecture Overview](#architecture-overview)
- [DAG Execution Graph](#dag-execution-graph)
- [n8n Notification Workflow](#n8n-notification-workflow)
- [Repository Structure](#repository-structure)
- [Infrastructure Configuration](#infrastructure-configuration)
- [Pipeline Phases](#pipeline-phases)
- [Deployment Guide](#deployment-guide)
- [Data Outputs](#data-outputs)

---

## 🏗️ Architecture Overview

```
[ Airflow DAG Scheduler ]
          │
          ▼
   1. setup_directories  ──► Initializes shared data volume structure
          │
          ▼
   2. Parallel Extractors ──► Spins up isolated DockerOperator containers
      ├── extract_remoteok
      ├── extract_arbeitnow
      ├── extract_himalayas
      └── extract_remotejobs
          │
          ▼
   3. merge_raw_data      ──► Consolidates multi-source CSVs into unified dataset
          │
          ▼
   4. transform_data      ──► Cleans, normalizes, filters for AI/ML/Data roles
          │
          ▼
   5. metrics_calculation ──► Computes analytical aggregates & JSON summary
          │
          ▼
   6. validate_data       ──► Runs quality checks & generates validation report
          │
          ▼
   7. trigger_n8n_webhook ──► HTTP POST payload → n8n REST endpoint
          │
          ▼
    [ Gmail API ]          ──► Dispatches formatted HTML email report
```

---

## 🔀 DAG Execution Graph

The Airflow DAG uses a fan-out → sequential pattern:

- `setup_directories` (PythonOperator) fans out to **4 parallel DockerOperators**
- All extractors converge into `merge_raw_data`
- Then a strict sequential chain: `transform_data_script` → `metrics_calculation` → `validate_data` → `trigger_n8n_webhook`

All tasks in a successful run show ✅ **success** status.

---

## 📡 n8n Notification Workflow

The downstream automation layer runs a 4-node workflow:

| Step | Node | Description |
|------|------|-------------|
| 1 | **Webhook** | Receives POST from Airflow at `/webhook/pipeline-completed` |
| 2 | **Code in JavaScript** | Extracts & formats payload variables via `$input.all()` |
| 3 | **Send a message** | Dispatches HTML email report via Gmail OAuth 2.0 |
| 4 | **Respond to Webhook** | Returns `200 OK` handshake back to Airflow |

---

## 📁 Repository Structure

```
DATA_ORCHESTRATION_PROJECT/
├── config/                        # Apache Airflow core system configurations
├── dags/
│   └── airflow_pipeline.py        # Core DAG layout & webhook trigger logic
├── data/
│   ├── merged/
│   │   └── merged_raw_jobs.csv    # Consolidated multi-source raw data
│   ├── processed/
│   │   ├── clean_ai_ml_data_jobs.csv   # Filtered & normalized job records
│   │   ├── metrics_summary.csv         # Aggregated metrics in tabular form
│   │   ├── metrics_summary.json        # JSON payload dispatched to n8n
│   │   ├── quality_report.json         # Data quality validation results
│   │   └── validation_log.txt          # Human-readable validation output
│   └── raw/
│       ├── raw_arbeitnow_jobs.csv
│       ├── raw_himalayas_jobs.csv
│       ├── raw_remotejobs_jobs.csv
│       └── raw_remoteok_jobs.csv
├── logs/                          # Airflow task execution logs
├── n8n/                           # n8n persistent storage
│   ├── nodes/
│   ├── storage/
│   ├── config
│   ├── crash.journal
│   ├── database.sqlite            # n8n workflow & credential store
│   ├── job_market_alert_workflow.json  # Exportable n8n workflow canvas
│   └── n8nEventLog.log
├── plugins/                       # Custom Airflow plugin attachments
├── requirements/
│   └── requirements.txt           # Python dependencies
├── scripts/                       # Core Python engine tasks
│   ├── extract_himalayas.py       # Himalayas job board scraper
│   ├── extract_remotejobs.py      # RemoteJobs scraper
│   ├── extract_remoteok.py        # RemoteOK scraper
│   ├── extraction_arbeitnow.py    # Arbeitnow scraper
│   ├── merge_sources.py           # Multi-source CSV consolidation
│   ├── metrics_calculation.py     # Analytical aggregation engine
│   ├── transform_data.py          # Schema normalization & cleaning
│   └── validate_outputs.py        # Data quality validation checks
├── .env                           # Environment variables (Git ignored)
├── .gitignore
├── docker-compose.yaml            # Airflow cluster (Postgres + Redis + Workers)
├── Dockerfile.runner              # Base image for scraper containers
├── n8n-dockerfile.yaml            # Isolated n8n service definition
└── README.md
```

---

## 🛠️ Infrastructure Configuration

The project operates across **two distinct Docker environments** to maintain operational modularity and prevent service conflicts.

### 1. Core Orchestration Layer — `docker-compose.yaml`

Manages the Airflow cluster using a **CeleryExecutor** pattern backed by:

- **PostgreSQL 16** — metadata & task state database
- **Redis 7.2** — Celery task broker

Workers run with explicit root socket mounts (`/var/run/docker.sock`), enabling them to dynamically launch isolated child scraper containers (DockerOperator) on demand.

### 2. Isolated Automation Layer — `n8n-dockerfile.yaml`

Manages the n8n low-code workflow agent independently, mounting a persistent `./n8n` local directory to securely retain custom analytical flows and credentials across restarts.

---

## 📈 Pipeline Phases

### Phase 1 — Dynamic Parallel Extraction

Four independent scrapers launch concurrently as DockerOperator tasks:

| Source | Script |
|--------|--------|
| Arbeitnow | `extraction_arbeitnow.py` |
| RemoteOK | `extract_remoteok.py` |
| Himalayas | `extract_himalayas.py` |
| RemoteJobs | `extract_remotejobs.py` |

Raw outputs land in `data/raw/` as source-specific CSV files.

### Phase 2 — Merge & Schema Standardization

`merge_sources.py` consolidates all raw CSVs into `merged_raw_jobs.csv`.

`transform_data.py` then:
- Eliminates duplicate records across sources
- Filters explicitly for AI / ML / Data Science roles
- Normalizes experience level fields
- Handles multi-currency salary adjustments to unified USD bounds

### Phase 3 — Analytical Aggregations

`metrics_calculation.py` executes vector math across pandas DataFrames to compute:

**General metrics**
- `total_jobs` — total listings collected
- `jobs_with_salary` — count of roles with salary data

**Continuous averages**
- `avg_salary_usd`
- `avg_experience_years`
- `avg_skills_per_job`

**Per-source counts**
- `jobs_arbeitnow`
- `jobs_remoteok`
- `jobs_himalayas`
- `jobs_remotejobs`

### Phase 4 — Data Validation

`validate_outputs.py` runs quality checks and writes:
- `quality_report.json` — structured validation results
- `validation_log.txt` — human-readable log

### Phase 5 — Downstream Notification

The final `trigger_n8n_webhook` PythonOperator reads the local `metrics_summary.json` and performs a JSON HTTP POST to:

```
http://host.docker.internal:5678/webhook/pipeline-completed
```

n8n processes the payload and dispatches a formatted HTML email report via the Gmail API.

---

## 🚀 Deployment Guide

### Prerequisites

- Docker & Docker Compose installed
- Google OAuth 2.0 credentials configured in n8n for Gmail

### Step 1 — Launch Both Clusters

```bash
# Boot Airflow orchestration cluster
docker compose up -d

# Boot isolated n8n automation agent
docker compose -f n8n-dockerfile.yaml up -d
```

### Step 2 — Import the n8n Workflow

1. Navigate to **http://localhost:5678**
2. Create a new blank workflow canvas
3. Import `n8n/job_market_alert_workflow.json` into the canvas
4. Configure the following nodes:
   - **Webhook** — set POST endpoint path to `pipeline-completed`
   - **Code in JavaScript** — extracts payload variables via `$input.all()`
   - **Gmail** — authorize via Google OAuth 2.0 credentials
   - **Respond to Webhook** — returns `200 OK` to Airflow

### Step 3 — Trigger the Pipeline

1. Open the Airflow Dashboard at **http://localhost:8080**
2. Locate the primary pipeline DAG
3. Toggle its status to **Active**
4. Click **Trigger DAG**

Once complete, a polished HTML analytical report will arrive directly in your configured email inbox.

---

## 📊 Data Outputs

| File | Location | Description |
|------|----------|-------------|
| `raw_*_jobs.csv` | `data/raw/` | Per-source raw extractions |
| `merged_raw_jobs.csv` | `data/merged/` | Unified pre-transform dataset |
| `clean_ai_ml_data_jobs.csv` | `data/processed/` | Filtered & normalized records |
| `metrics_summary.csv` | `data/processed/` | Aggregated metrics (tabular) |
| `metrics_summary.json` | `data/processed/` | JSON payload sent to n8n |
| `quality_report.json` | `data/processed/` | Validation results |
| `validation_log.txt` | `data/processed/` | Human-readable quality log |

---

*Developed as an automated Data Engineering & Orchestration pipeline targeting the AI/ML job market.*
