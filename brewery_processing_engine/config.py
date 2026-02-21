import os
import json
from typing import Dict, Any
from google.cloud import storage
import argparse
from datetime import datetime, date
from brewery_processing_engine.libs.utils.log import set_logger


def get_args() -> argparse.Namespace:
    """
    Parse command line arguments for the processing engine.

    Returns:
        argparse.Namespace: Parsed arguments containing:
            - processing_engine (str): Name of the processing engine to use
            - table (str): Name of the table/source to process
            - airflow_date (date): Execution date in format %Y-%m-%d (optional, defaults to today)
            - layer (str): Layer to process ('silver', 'gold', or 'all', default: 'all')
    """
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "processing_engine",
        type=str,
        help="Name of the processing engine"
    )
    parser.add_argument(
        "table",
        type=str,
        help="Name of the table/source to process"
    )
    parser.add_argument(
        "airflow_date",
        type=lambda s: datetime.strptime(s, '%Y-%m-%d').date(),
        nargs="?",
        default=date.today(),
        help="Execution date in format %Y-%m-%d"
    )
    parser.add_argument(
        "--layer",
        type=str,
        choices=("silver", "gold", "all"),
        default="all",
        help="Run only silver, only gold, or both (default: all)"
    )
    return parser.parse_args()


def get_config_file(table_name: str) -> Dict[str, Any]:
    """
    Retrieve configuration file from Google Cloud Storage.

    Args:
        table_name: Name of the table to get configuration for

    Returns:
        dict: Configuration dictionary loaded from JSON file

    Raises:
        FileNotFoundError: If the configuration file does not exist in GCS
        json.JSONDecodeError: If the configuration file is not valid JSON
    """
    bucket_name = os.environ.get(
        "GCS_ENGINES_BUCKET",
        "dataeng-prod-engines-sa-east1-std"
    )

    blob_path = f"brewery_processing_engine/config/{table_name}.json"

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)

    if not blob.exists():
        raise FileNotFoundError(
            f"Config file not found: gs://{bucket_name}/{blob_path}"
        )

    content = blob.download_as_text(encoding="utf-8")
    return json.loads(content)


class Config:
    """
    Configuration class for brewery data processing engine.

    Handles command line arguments, environment variables, and sets up
    local and remote paths for data processing across Bronze, Silver, and Gold layers.

    Attributes:
        args (argparse.Namespace): Parsed command line arguments
        table_name (str): Name of the table being processed
        processing_engine (str): Name of the processing engine
        layer (str): Layer to process ('silver', 'gold', or 'all')
        table_config (dict): Configuration dictionary for the table
        env (str): Environment name (stag/prod)
        airflow_date (date): Execution date from Airflow
        blob_fill_path (str): Date path in format YYYY/MM/DD
        engine_name (str): Extracted engine name from processing_engine
        project (str): GCP project ID
        bucket_bronze (str): GCS bucket name for bronze layer
        bucket_silver (str): GCS bucket name for silver layer
        bucket_gold (str): GCS bucket name for gold layer
        bigquery_dataset (str): BigQuery dataset name for gold layer
        gcs_temp_bucket (str): GCS bucket for temporary files
        skip_gcs_upload (bool): Flag to skip GCS upload (for local testing)
        skip_bigquery (bool): Flag to skip BigQuery upload (for local testing)
        bronze_gcs_prefix (str): GCS prefix path for bronze layer files
        silver_gcs_prefix (str): GCS prefix path for silver layer files
        logger: Logger instance
    """
    def __init__(self) -> None:
        """Initialize configuration from command line arguments and environment variables."""
        self.args = get_args()
        self.table_name = self.args.table
        self.processing_engine = self.args.processing_engine
        self.layer = getattr(self.args, 'layer', 'all')
        self.table_config = get_config_file(self.table_name)
        self.env = os.environ.get('ENV', 'stag').lower()
        self.airflow_date = self.args.airflow_date
        self.airflow_day = self.airflow_date.strftime('%d')
        self.airflow_month = self.airflow_date.strftime('%m')
        self.airflow_year = self.airflow_date.strftime('%Y')
        self.airflow_ds_nodash = self.airflow_date.strftime('%Y%m%d')
        self.airflow_ds = self.airflow_date.strftime('%Y-%m-%d')
        self.blob_fill_path = (
            f'{self.airflow_year}/{self.airflow_month}/{self.airflow_day}'
        )
        self.engine_name = (
            self.table_config.get('engine_name')
            or self.processing_engine.replace('_processing_engine', '').split('_')[0]
        )
        self.project = os.environ.get('GCP_PROJECT', 'dataeng-prod-487914')
        self.bucket_bronze = os.environ.get(
            'GCS_BUCKET_BRONZE', 'dataeng-prod-bronze-sa-east1-std'
        )
        self.bucket_silver = os.environ.get(
            'GCS_BUCKET_SILVER', 'dataeng-prod-silver-sa-east1-std'
        )
        self.bucket_gold = os.environ.get(
            'GCS_BUCKET_GOLD', 'dataeng-prod-gold-sa-east1-std'
        )
        self.bigquery_dataset = os.environ.get('BIGQUERY_DATASET', 'gold')
        self.gcs_temp_bucket = os.environ.get(
            'GCS_TEMP_BUCKET', self.bucket_silver
        )
        self.skip_gcs_upload = os.environ.get(
            'SKIP_GCS_UPLOAD', 'false'
        ).lower() == 'true'
        self.skip_bigquery = os.environ.get(
            'SKIP_BIGQUERY', 'false'
        ).lower() == 'true'
        self.bronze_gcs_prefix = (
            f'bronze/{self.table_name}/{self.blob_fill_path}'
        )
        self.silver_gcs_prefix = (
            f'silver/{self.table_name}/{self.blob_fill_path}'
        )
        self.logger = set_logger(__name__)
