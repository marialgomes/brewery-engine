# Brewery Processing Engine

Reads **Bronze** data from GCS, builds **Silver** (cleaned, partitioned Parquet) and **Gold** (aggregated Parquet) with Spark, and writes back to GCS. It runs on Dataproc (or any Spark cluster), once per layer per date, from Airflow.

---

## What it does

### Silver layer

- **Read** — Bronze JSON (gzipped) from GCS.
- **Transform:**
  - Add `extraction_date` and `extraction_timestamp`.
  - Fill nulls per config (`null_fill`).
  - Apply case rules: uppercase or title case on configured columns (e.g. `state` upper, `city` title) so filters and joins are consistent.
  - Cast all columns to string for a uniform schema.
  - Sanitize partition columns (replace special chars) so GCS paths are valid.
- **Write** — Parquet with Snappy compression, partitioned by config (e.g. `state`). Partition count is tuned to avoid too many small files.

**Why Silver?** A single cleaned, typed layer that downstream jobs and BigQuery can rely on. Partitioning by `state` (or similar) keeps queries and backfills efficient.

**Why config-driven?** Columns to uppercase, title-case, partition, or fill are in the table config JSON. Adding a new table or changing rules does not require code changes.

### Gold layer

- **Read** — Silver Parquet from GCS.
- **Transform** — For each aggregation in config (e.g. `by_type_state`, `by_state`, `by_type`): group by the configured columns, count breweries, add a `refdate` column (execution date).
- **Write** — One Parquet dataset per aggregation under `{table_name}/{aggregation_name}/{date}/`, then the DAG loads these into BigQuery.

**Why Gold?** Pre-aggregated tables for dashboards and reporting; BigQuery only does a load, not heavy aggregation.

**Why multiple aggregations in one config?** So we can add or change aggregations (e.g. by type + city) by editing the config instead of the code.

---

## Idempotency and overwrite

Writes use **overwrite** for the **specific execution date path**, so re-running the same date does not create duplicates.

- **Silver** — Path includes the date (`silver/{table}/{year}/{month}/{day}/`). Spark is set to dynamic partition overwrite, so only that date’s partitions are replaced. Running the job twice for the same day overwrites that day’s data with the same result.
- **Gold** — Each aggregation is written to `{table}/{aggregation_name}/{year}/{month}/{day}/` with `mode("overwrite")`. Same date re-run overwrites that day’s Gold output.

So the pipeline is **idempotent per execution date**: re-runs produce the same state and do not duplicate data.

---

## Data quality

- **Null handling** — Configurable `null_fill` per column in Silver.
- **Case normalization** — `upper_columns` and `title_columns` in config so filters and joins are consistent.
- **Uniform types** — All Silver columns are cast to string for a predictable schema.
- **Column checks** — Before aggregating in Gold, the engine checks that each `group_by` column exists. If a column is missing, that aggregation is **skipped** and a warning is logged; it does not fail the whole job. A stricter option would be to **fail the job** if required columns are missing or if an aggregation config is invalid (e.g. empty `name` or `group_by`), so the team is always notified. Schema enforcement (e.g. validating Bronze/Silver schema against a declared config) would make this even stronger.

---

## Observability and failure behaviour

- **Missing columns** — If a Silver config column (e.g. for null_fill or partition) is not in the data, that step is skipped for that column and the rest runs. In Gold, if any `group_by` column is missing, that aggregation is skipped and a warning is logged.
- **Logging** — Each layer uses a standard Python logger (module name, level, message). Logs include record counts, paths written, and warnings for skipped columns or aggregations. In Airflow you see these in the task logs.
- **Strict failure for the business** — If it is critical for the business team that the pipeline never continues with partial or invalid data, the engine can be changed so that missing required columns or invalid aggregation config **fails the job** (e.g. raise an exception). The DAG would then stop and not continue processing, making failures visible and ensuring only valid data is published.


---

## Configuration

Config is in GCS:  
`gs://{GCS_ENGINES_BUCKET}/brewery_processing_engine/config/{table_name}.json`

The JSON has:

- **silver** — `partition_columns`, `null_fill`, `upper_columns`, `title_columns`.
- **gold** — `aggregations`: list of `{ "name", "group_by" }`.

Example: `by_type_state` with `group_by: ["brewery_type", "state"]` produces counts per type and state.

---

## How to run

Arguments:

- `processing_engine` — e.g. `brewery_processing_engine`.
- `table` — e.g. `breweries`.
- `airflow_date` — *(optional)* `YYYY-MM-DD`; defaults to today.
- `--layer` — `silver`, `gold`, or `all` (default: `all`).

**Local (Spark installed):**

```bash
export PYTHONPATH="$(pwd)"
python -m brewery_processing_engine.main brewery_processing_engine breweries 2026-02-15 --layer silver
python -m brewery_processing_engine.main brewery_processing_engine breweries 2026-02-15 --layer gold
```

**From Airflow:** The DAG submits a PySpark job to Dataproc with the engine zip and the same args (with `{{ ds }}` as the date).

---

## Env vars

| Variable | Purpose |
|----------|---------|
| `GCS_ENGINES_BUCKET` | Bucket for config (and engine zip) |
| `GCS_BUCKET_BRONZE` / `GCS_BUCKET_SILVER` / `GCS_BUCKET_GOLD` | Layer buckets |
| `GCP_PROJECT` | GCP project ID |
| `GOOGLE_APPLICATION_CREDENTIALS` | SA key path or ADC |

---

## Code layout

- `main.py` — Entry point; parses args, loads config, runs Silver and/or Gold.
- `config.py` — CLI and config from GCS.
- `libs/layers/silver.py` — Bronze → Silver (read JSON, transform, write Parquet).
- `libs/layers/gold.py` — Silver → Gold (read Parquet, aggregate by config, write Parquet).
- `libs/utils/log.py` — Logging.

Dependencies: `pyspark`, `google-cloud-storage`, `google-cloud-bigquery` (see root `requirements.txt`). Spark must be available (e.g. Dataproc or local install).

*This documentation was written with the assistance of artificial intelligence.*

