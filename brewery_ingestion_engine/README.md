# Brewery Ingestion Engine

Fetches data from the [Open Brewery DB](https://www.openbrewerydb.org/) API and writes it to the **Bronze** layer on GCS. It runs as a simple Python process (no Spark), once per day from Airflow.

---

## What it does

1. **Extract** — Calls the API with pagination and saves each page as a JSON file locally.
2. **Transform** — Merges all pages into one JSON file and compresses it with gzip.
3. **Load** — Uploads the gzipped file to the Bronze bucket under a date path: `{engine_name}/{table_name}/{year}/{month}/{day}/`.

**Why keep raw data (Bronze)?** So we can reprocess any date without calling the API again. The date partition makes it easy to backfill or fix a single day.

**Why gzip?** To reduce storage and transfer; the processing engine reads `.gz` directly from GCS.

**Why Python instead of Spark?** The API returns a small, manageable volume. A single Python process is enough and avoids spinning up a cluster for ingestion.

---

## Configuration

Table name, paths, and API URL come from **config in GCS**:  
`gs://{GCS_ENGINES_BUCKET}/{ingestion_engine}/config/{table_name}.json`

The engine does not create this file; you deploy it (e.g. with `deploy.sh`) so the same config is used in Airflow and locally.

---

## How to run

Arguments (parsed when the workflow starts):

- `ingestion_engine` — e.g. `brewery_ingestion_engine` (used for config path and GCS paths).
- `table` — e.g. `breweries`.
- `airflow_date` — *(optional)* Execution date `YYYY-MM-DD`; defaults to today.

**Local:**

```bash
export PYTHONPATH="$(pwd)/brewery_ingestion_engine"
python brewery_ingestion_engine/main.py brewery_ingestion_engine breweries 2026-02-15
```

**From Airflow:** The DAG downloads the engine zip from GCS and runs the same command with the logical date.

---

## Env vars

| Variable | Purpose |
|----------|---------|
| `GCS_ENGINES_BUCKET` | Bucket where config (and engine code) lives |
| `GCS_BUCKET_BRONZE` | Bronze bucket for output |
| `GCP_PROJECT` | GCP project ID |
| `GOOGLE_APPLICATION_CREDENTIALS` | Path to SA key JSON (or use ADC) |

---

## Code layout

- `main.py` — Entry point; runs the workflow.
- `libs/workflow.py` — Orchestrates extract → transform → load.
- `libs/extraction.py` — Paginated API calls; writes JSON per page.
- `libs/transform.py` — Merge + gzip.
- `libs/load.py` — Upload to GCS.
- `libs/config.py` — CLI args and config loaded from GCS.

Dependencies: `requests`, `google-cloud-storage` (see root `requirements.txt`).

---

## If the API fails

- **Retries** — The extract step retries the full pagination run up to 2 times (with a 10-second delay between attempts). If the API fails on page 8, the run stops, logs the error, and on retry it starts again from page 1.
- **Logging** — Each page and each failure is logged (page number, status code, errors). After all retries are used, the engine raises an exception so Airflow marks the task as failed.
- **Fail-fast vs partial success** — The current behaviour is fail-fast: if any page fails, we stop and retry from the beginning. We do not commit a partial load (e.g. “pages 1–7 only”) to Bronze; either the full run for that date succeeds or the task fails and can be retried by Airflow.

*This documentation was written with the assistance of artificial intelligence.*

