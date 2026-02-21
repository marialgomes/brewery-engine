"""
Brewery pipeline DAG.

Orchestrates the full data flow: ingestion from Open Brewery DB API to Bronze (GCS),
Bronze to Silver and Gold on Dataproc (Spark), and loading Gold Parquet files into BigQuery.
"""
from __future__ import annotations

import os
import subprocess
import tempfile
import zipfile
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.task_group import TaskGroup
from google.cloud import storage

# Config via env with fallback defaults (do not commit secrets; set in Airflow env)
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "dataeng-prod-487914")
DATAPROC_REGION = os.environ.get("DATAPROC_REGION", "southamerica-east1")
ENGINES_BUCKET = os.environ.get("GCS_ENGINES_BUCKET", "dataeng-prod-engines-sa-east1-std")
GOLD_BUCKET = os.environ.get("GCS_GOLD_BUCKET", "dataeng-prod-gold-sa-east1-std")
GOLD_DATASET = os.environ.get("BQ_GOLD_DATASET", "gold")

GS_ENGINES = f"gs://{ENGINES_BUCKET}"
PROCESSING_MAIN = f"{GS_ENGINES}/brewery_processing_engine/main.py"
PROCESSING_ZIP = f"{GS_ENGINES}/brewery_processing_engine.zip"

GOLD_TABLES = ("by_type_state", "by_type_city", "by_state", "by_type")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}


def run_engine_from_zip(
    bucket_name: str, zip_blob_path: str, engine_folder_name: str
) -> None:
    """Download engine zip from GCS, extract, and run main.py with given args."""
    client = storage.Client(project=GCP_PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(zip_blob_path)
    temp_dir = tempfile.mkdtemp()
    zip_path = os.path.join(temp_dir, "engine.zip")
    blob.download_to_filename(zip_path)

    with zipfile.ZipFile(zip_path, "r") as zip_ref:
        zip_ref.extractall(temp_dir)

    main_path = None
    for root, _dirs, files in os.walk(temp_dir):
        if "main.py" in files:
            main_path = os.path.join(root, "main.py")
            break
    if main_path is None:
        raise FileNotFoundError("main.py not found in the extracted zip")

    env = os.environ.copy()
    env["PYTHONPATH"] = temp_dir
    subprocess.run(
        ["python", main_path, engine_folder_name, "breweries"],
        check=True,
        env=env,
    )


with DAG(
    dag_id="brewery_pipeline_process",
    start_date=datetime(2026, 2, 15),
    schedule="0 7 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["brewery", "dataproc", "bigquery"],
) as dag:
    cluster_name = "brewery-cluster-{{ ds_nodash }}"

    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        project_id=GCP_PROJECT_ID,
        cluster_name=cluster_name,
        region=DATAPROC_REGION,
        cluster_config={
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "e2-standard-2",
                "disk_config": {"boot_disk_size_gb": 50},
            },
            "worker_config": {
                "num_instances": 2,
                "machine_type_uri": "e2-standard-2",
                "disk_config": {"boot_disk_size_gb": 50},
            },
        },
    )

    api_to_bronze = PythonOperator(
        task_id="api_to_bronze",
        python_callable=run_engine_from_zip,
        op_args=[
            ENGINES_BUCKET,
            "brewery_ingestion_engine.zip",
            "brewery_ingestion_engine",
        ],
    )

    bronze_to_silver_job = {
        "placement": {"cluster_name": cluster_name},
        "pyspark_job": {
            "main_python_file_uri": PROCESSING_MAIN,
            "python_file_uris": [PROCESSING_ZIP],
            "args": [
                "brewery_processing_engine",
                "breweries",
                "{{ ds }}",
                "--layer",
                "silver",
            ],
        },
    }

    bronze_to_silver = DataprocSubmitJobOperator(
        task_id="bronze_to_silver",
        job=bronze_to_silver_job,
        region=DATAPROC_REGION,
        project_id=GCP_PROJECT_ID,
    )

    silver_to_gold_job = {
        "placement": {"cluster_name": cluster_name},
        "pyspark_job": {
            "main_python_file_uri": PROCESSING_MAIN,
            "python_file_uris": [PROCESSING_ZIP],
            "args": [
                "brewery_processing_engine",
                "breweries",
                "{{ ds }}",
                "--layer",
                "gold",
            ],
        },
    }

    silver_to_gold = DataprocSubmitJobOperator(
        task_id="silver_to_gold",
        job=silver_to_gold_job,
        region=DATAPROC_REGION,
        project_id=GCP_PROJECT_ID,
    )

    with TaskGroup("load_gold_tables") as load_gold_group:
        for table in GOLD_TABLES:
            GCSToBigQueryOperator(
                task_id=f"load_{table}_to_bq",
                bucket=GOLD_BUCKET,
                source_objects=[
                    f"breweries/{table}/{{{{ ds | replace('-', '/') }}}}/part-*.parquet"
                ],
                destination_project_dataset_table=(
                    f"{GCP_PROJECT_ID}.{GOLD_DATASET}.breweries_{table}"
                ),
                source_format="PARQUET",
                write_disposition="WRITE_TRUNCATE",
                create_disposition="CREATE_IF_NEEDED",
            )

    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=GCP_PROJECT_ID,
        cluster_name=cluster_name,
        region=DATAPROC_REGION,
        trigger_rule="all_done",
    )

    (
        api_to_bronze
        >> create_cluster
        >> bronze_to_silver
        >> silver_to_gold
        >> load_gold_group
        >> delete_cluster
    )
