import os
import json
import argparse
from datetime import datetime, date
from typing import Dict, Any
from google.cloud import storage
from libs.utils.log import set_logger


def get_args() -> argparse.Namespace:
    """
    Parse command line arguments for the ingestion engine.

    Returns:
        argparse.Namespace: Parsed arguments containing:
            - ingestion_engine (str): Name of the ingestion engine to use
            - table (str): Name of the table to execute
            - airflow_date (date): Execution date in format %Y-%m-%d (optional, defaults to today)
    """
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "ingestion_engine",
        type=str,
        help="Name of the ingestion engine to be used"
    )
    parser.add_argument(
        "table",
        type=str,
        help="Name of the table to be executed"
    )
    parser.add_argument(
        "airflow_date",
        type=lambda s: datetime.strptime(s, '%Y-%m-%d').date(),
        nargs="?",
        default=date.today(),
        help="Airflow execution date in format %Y-%m-%d"
    )
    return parser.parse_args()


def get_config_file(ingestion_engine: str, table_name: str) -> Dict[str, Any]:
    """
    Retrieve configuration file from Google Cloud Storage.

    Args:
        ingestion_engine: Name of the ingestion engine (e.g., 'brewery_ingestion_engine')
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

    blob_path = f"{ingestion_engine}/config/{table_name}.json"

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
    Configuration class for Open Brewery DB API ingestion.

    Handles command line arguments, environment variables, and sets up
    local and remote paths for data processing, along with API-specific settings.

    Attributes:
        args (argparse.Namespace): Parsed command line arguments
        table_name (str): Name of the table being processed
        ingestion_engine (str): Name of the ingestion engine
        table_config (dict): Configuration dictionary for the table
        env (str): Environment name (stag/prod)
        airflow_date (date): Execution date from Airflow
        local_base_path (str): Base path for local temporary files
        local_input_workdir (str): Directory for input files
        local_output_workdir (str): Directory for output files
        local_bronze_workdir (str): Directory for bronze layer files
        remote_base_path (str): Base path for remote GCS storage
        project (str): GCP project ID
        bucket_bronze (str): GCS bucket name for bronze layer
        url (str): API endpoint URL
        headers (dict): HTTP headers for API requests
        logger: Logger instance
    """
    def __init__(self) -> None:
        """Initialize configuration from command line arguments and environment variables."""
        self.args = get_args()
        self.table_name = self.args.table
        self.ingestion_engine = self.args.ingestion_engine
        self.table_config = get_config_file(self.ingestion_engine, self.table_name)
        self.env = os.environ.get('ENV', 'stag').lower()
        self.airflow_date = self.args.airflow_date
        self.airflow_day = self.airflow_date.strftime('%d')
        self.airflow_month = self.airflow_date.strftime('%m')
        self.airflow_year = self.airflow_date.strftime('%Y')
        self.year_month = self.airflow_date.strftime('%Y%m')
        self.airflow_ds_nodash = self.airflow_date.strftime('%Y%m%d')
        self.airflow_ds = self.airflow_date.strftime('%Y-%m-%d')
        self.engine_name = self.ingestion_engine.split('_')[0]
        self.local_base_path = f'/tmp/{self.engine_name}'
        self.local_input_workdir = f'{self.local_base_path}/workdir/input'
        self.local_output_workdir = f'{self.local_base_path}/workdir/output'
        self.local_bronze_workdir = f'{self.local_base_path}/workdir/bronze'
        os.makedirs(self.local_input_workdir, exist_ok=True)
        os.makedirs(self.local_output_workdir, exist_ok=True)
        os.makedirs(self.local_bronze_workdir, exist_ok=True)
        self.blob_fill_path = f'{self.airflow_year}/{self.airflow_month}/{self.airflow_day}'
        self.remote_base_path = (
            f'{self.engine_name}/{self.table_name}/{self.blob_fill_path}'
        )
        self.project = os.environ.get('GCP_PROJECT', 'dataeng-prod-487914')
        self.bucket_bronze = os.environ.get(
            'GCS_BUCKET_BRONZE', 'dataeng-prod-bronze-sa-east1-std'
        )
        self.bucket = self.bucket_bronze
        self.logger = set_logger(__name__)
        self.url = 'https://api.openbrewerydb.org/v1/breweries'
        self.headers = {
            'Content-Type': 'application/json'
        }
        self.logger.info(f'Config initialized with API URL: {self.url}')
