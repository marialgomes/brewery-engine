# Brewery Engine

Pipeline that pulls brewery data from the [Open Brewery DB](https://www.openbrewerydb.org/) API, processes it on Google Cloud (GCS + Dataproc/Spark), and loads aggregated tables into BigQuery. Orchestration is done with **Apache Airflow**.

---

## Architecture

Data flows in three layers:

```
Open Brewery DB API
        │
        ▼
   ┌─────────┐     Ingestion (Python)      ┌─────────┐
   │  Bronze │ ◄────────────────────────── │   API   │
   │  (GCS)  │   raw JSON by date           └─────────┘
   └────┬────┘
        │
        ▼  Spark on Dataproc
   ┌─────────┐
   │ Silver  │  cleaned, partitioned Parquet
   │  (GCS)  │
   └────┬────┘
        │
        ▼  Spark on Dataproc
   ┌─────────┐     Load jobs              ┌───────────┐
   │  Gold   │ ──────────────────────────► │ BigQuery  │
   │  (GCS)  │  aggregated Parquet         │  (gold.*) │
   └─────────┘                             └───────────┘
```

- **Bronze:** Raw API response (JSON) in GCS, partitioned by date.
- **Silver:** Cleaned and normalized data (Parquet) in GCS.
- **Gold:** Aggregations (e.g. by type, state, city) written to GCS and then loaded into BigQuery.

The **Airflow DAG** runs: ingest API → Bronze → create Dataproc cluster → Bronze→Silver (Spark) → Silver→Gold (Spark) → load Gold into BigQuery → delete cluster.

Code and config for the ingestion and processing engines are stored in a **GCS “engines” bucket**; the DAG downloads and runs them.

---

## Improvements

Planned or possible enhancements:

- **Per-table config with fixed schema** — Define the expected schema per table in config; if the API changes and fields no longer match, the job fails and the team is notified. The same config can drive column descriptions in BigQuery.
- **Terraform for datasets and tables** — Create BigQuery datasets and tables (and optionally GCS buckets) via Terraform so infrastructure is versioned and reproducible.
- **Data quality tests via data catalog** — Add data quality checks (e.g. code-based tests or catalog rules) and expose results in a data catalog for visibility and alerting when rules fail. Examples: assert tables are not empty after each layer; in Gold, assert uniqueness on business keys (e.g. `(brewery_type, state)` per `refdate`) so duplicate rows are detected; validate that required columns exist and row counts are within expected bounds.
- **Pipeline monitoring and alerts** — Use Grafana (or similar) dashboards to observe pipeline metrics: task duration per run, which tasks failed and when, which day and time the DAG ran, and success/failure history over time. Add an `on_failure_callback` on the DAG to send email, Slack, or Telegram notifications (e.g. a Telegram bot that receives an alert when the DAG fails).
- **Partition BigQuery tables by `refdate`** — Create Gold tables partitioned by the `refdate` column for cheaper and faster queries.
- **Separate Gold DAG with Airflow Datasets** — It is possible to split the pipeline into two DAGs: one that runs up to the Silver layer, and a second DAG dedicated to the Gold layer (and loading into BigQuery). The Gold DAG would have one task per table (or per aggregation), and would be triggered by **Airflow Datasets (assets)**: the Silver DAG would update a dataset on success, and the Gold DAG would be scheduled on that dataset. When the Silver DAG completes successfully, the Gold DAG would start automatically, keeping Silver and Gold runs clearly separated and easier to monitor.
- **Spark on Kubernetes** — In the future, move from Dataproc to running Spark on Kubernetes (e.g. Spark Operator on GKE) for better resource sharing and scaling.

---

## What you need

- **Python 3.10+**
- **Google Cloud SDK** (`gcloud`, `gsutil`) — [install](https://cloud.google.com/sdk/docs/install)
- A **GCP project** and a **Service Account** with access to GCS, BigQuery, and Dataproc

---

## Setup (run the project)

### 1. GCP project and APIs

Create a project (or use an existing one) and enable:

- Cloud Storage API  
- BigQuery API  
- Cloud Dataproc API  

```bash
gcloud config set project YOUR_PROJECT_ID
gcloud services enable storage.googleapis.com bigquery.googleapis.com dataproc.googleapis.com
```

### 2. Service Account (SA)

Create a Service Account that the pipeline and Airflow will use:

```bash
# Create the SA
gcloud iam service-accounts create brewery-pipeline \
  --display-name="Brewery pipeline"

# Get its email (replace YOUR_PROJECT_ID)
export SA_EMAIL="brewery-pipeline@YOUR_PROJECT_ID.iam.gserviceaccount.com"
```

Grant it the roles it needs (Storage, BigQuery, Dataproc):

```bash
gcloud projects add-iam-policy-binding YOUR_PROJECT_ID \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.admin"

gcloud projects add-iam-policy-binding YOUR_PROJECT_ID \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding YOUR_PROJECT_ID \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/dataproc.editor"
```

Create a key (you will paste it into Airflow; then delete the file):

```bash
gcloud iam service-accounts keys create key.json --iam-account="${SA_EMAIL}"
```

**Add the key to Airflow as a Connection**

1. Open the Airflow UI → **Admin** → **Connections** → **+** (Add).
2. Set **Connection Id:** `google_cloud_default`.
3. Set **Connection Type:** `Google Cloud`.
4. In **Keyfile JSON**, paste the **entire contents** of `key.json` (then delete `key.json` from your machine if you created it in a safe place).
5. Save.

The DAG uses this connection for GCS, BigQuery, and Dataproc. Do not commit the key file; if you keep it on disk, store it outside the repo and add that path to `.gitignore`.

**Optional (local script):** If you put the key at `credentials/service-account-key.json`, `start_airflow.sh` will set `GOOGLE_APPLICATION_CREDENTIALS` for you. You can still use the Airflow Connection as above; the script is only a convenience when running Airflow locally.

### 3. Buckets

Create four GCS buckets (names can follow your convention; the code uses env vars):

```bash
export PROJECT="YOUR_PROJECT_ID"
export REGION="southamerica-east1"   # or your region

# Engines: code + config (ingestion + processing)
gsutil mb -l ${REGION} gs://${PROJECT}-engines-${REGION}-std

# Bronze: raw ingestion
gsutil mb -l ${REGION} gs://${PROJECT}-bronze-${REGION}-std

# Silver: cleaned data
gsutil mb -l ${REGION} gs://${PROJECT}-silver-${REGION}-std

# Gold: aggregated data (then loaded to BigQuery)
gsutil mb -l ${REGION} gs://${PROJECT}-gold-${REGION}-std
```

If you use different names, set the corresponding environment variables (see step 5).

### 4. BigQuery dataset

Create the dataset where Gold tables will be loaded (e.g. `gold`):

```bash
bq mk --location=${REGION} --dataset ${PROJECT}:gold
```

### 5. Clone and install

```bash
git clone <repository-url>
cd brewery-engine

python3 -m venv .venv
source .venv/bin/activate  
pip install -r requirements.txt
```

### 6. Deploy engines to GCS

The DAG runs the ingestion and processing engines from GCS. Upload them (and their config) to the **engines** bucket.

Edit `deploy.sh` and set `BUCKET` to your engines bucket, e.g.:

```bash
BUCKET="gs://YOUR_PROJECT_ID-engines-southamerica-east1-std"
```

Then run:

```bash
./deploy.sh
```

This uploads the two engines (folders + zips) and the config (e.g. `brewery_processing_engine/config/breweries.json`) so the DAG can find them.

### 7. Run Airflow locally

From the repo root:

```bash
source .venv/bin/activate
./start_airflow.sh
```

The script will:

- Create a venv with Python 3.10+ if needed  
- Install Airflow (with Google provider) if not already installed  
- Set `AIRFLOW_HOME` and `AIRFLOW__CORE__DAGS_FOLDER` to the repo’s `dags/` folder  
- Optionally set `GOOGLE_APPLICATION_CREDENTIALS` if `credentials/service-account-key.json` exists (otherwise GCP auth comes from the Airflow Connection `google_cloud_default`)  

Then:

1. Open **http://localhost:8080** (login/password are printed in the terminal on first run).  
2. Find the DAG **brewery_pipeline_process**, turn it **On**, and trigger a run.

**Optional:** If your bucket/project names differ from the defaults in the DAG, set before starting Airflow:

```bash
export GCP_PROJECT_ID="YOUR_PROJECT_ID"
export GCS_ENGINES_BUCKET="YOUR_PROJECT_ID-engines-southamerica-east1-std"
export GCS_GOLD_BUCKET="YOUR_PROJECT_ID-gold-southamerica-east1-std"
export BQ_GOLD_DATASET="gold"
export DATAPROC_REGION="southamerica-east1"
./start_airflow.sh
```

---

## Project layout

| Path | Description |
|------|-------------|
| `brewery_ingestion_engine/` | Fetches API → Bronze (GCS). See [brewery_ingestion_engine/README.md](brewery_ingestion_engine/README.md). |
| `brewery_processing_engine/` | Bronze → Silver → Gold (Spark). See [brewery_processing_engine/README.md](brewery_processing_engine/README.md). |
| `dags/` | Airflow DAGs. Main pipeline: `dags/dags/brewery_pipeline.py`. |
| `deploy.sh` | Uploads engines and config to the GCS engines bucket. |
| `start_airflow.sh` | Installs and starts Airflow locally, points to `dags/`. |

- **requirements.txt** — dependencies for the engines.  
- **requirements-airflow.txt** — Airflow + Google provider (used by `start_airflow.sh` when installing Airflow).

---

## Tools used in the engines

| Area | Tools |
|------|--------|
| **Orchestration** | Apache Airflow (with Google Cloud provider) |
| **Ingestion engine** | Python, `requests` (API), `google-cloud-storage` (GCS) |
| **Processing engine** | PySpark, `google-cloud-storage`, `google-cloud-bigquery` |
| **Runtime** | Google Cloud Storage, Dataproc (Spark), BigQuery |

---

## Summary checklist

1. GCP project + APIs (Storage, BigQuery, Dataproc) enabled  
2. Service Account created; key created and added to Airflow as Connection `google_cloud_default` (Google Cloud, Keyfile JSON)  
3. Four buckets created: engines, bronze, silver, gold  
4. BigQuery dataset `gold` created  
5. Repo cloned, venv created, `pip install -r requirements.txt`  
6. `deploy.sh` run (with your engines bucket in `BUCKET`)  
7. `./start_airflow.sh` → open UI → enable and run `brewery_pipeline_process`

---

*This documentation was written with the assistance of artificial intelligence.*
