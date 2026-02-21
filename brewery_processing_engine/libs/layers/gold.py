"""
Gold layer processor for brewery data.

Creates aggregated datasets from Silver layer data for analytics and reporting.
"""
from typing import Optional, Dict, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from brewery_processing_engine.libs.layers.base import LayerProcessor


class GoldProcessor(LayerProcessor):
    """
    Processor for Gold layer aggregations.

    Loads data from Silver layer, creates aggregated datasets according to
    configuration, and writes to Gold layer as Parquet files.

    Attributes:
        spark: SparkSession instance for data processing
        config: Configuration object with settings and paths
        logger: Logger instance for logging operations
    """
    def __init__(self, config: Any) -> None:
        """
        Initialize Gold processor with optimized Spark session.

        Args:
            config: Configuration object with settings and paths
        """
        super().__init__(config)
        self.spark = SparkSession.builder \
            .appName("BreweryGoldLayer") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.hadoop.fs.gs.performance.cache.enable", "true") \
            .config("spark.hadoop.fs.gs.metadata.cache.enable", "true") \
            .config("spark.hadoop.fs.gs.status.parallel.enable", "true") \
            .getOrCreate()

    def load_source(self) -> Optional[DataFrame]:
        """
        Load data from Silver layer GCS bucket.

        Reads Parquet files from Silver layer and returns as Spark DataFrame.

        Returns:
            Spark DataFrame containing Silver layer data, or None if no data found

        Raises:
            pyspark.sql.utils.AnalysisException: If GCS path is invalid or inaccessible
        """
        silver_path = f"gs://{self.config.bucket_silver}/{self.config.silver_gcs_prefix}/"
        df = self.spark.read.parquet(silver_path)

        if df.rdd.isEmpty():
            self.logger.warning(f"No data found in Silver layer: {silver_path}")
            return None

        df = df.cache()
        self.logger.info(f"Silver data loaded and cached: {df.count()} records")
        return df

    def transform(self, df: Optional[DataFrame]) -> Optional[Dict[str, DataFrame]]:
        """
        Transform Silver data into Gold layer aggregations.

        Creates multiple aggregated datasets based on configuration,
        grouping by specified columns and counting records.

        Args:
            df: Spark DataFrame from Silver layer

        Returns:
            Dictionary mapping aggregation names to aggregated DataFrames,
            or None if input is None

        Raises:
            pyspark.sql.utils.AnalysisException: If groupBy columns don't exist
        """
        if df is None:
            return None

        gold_cfg = self.config.table_config.get('gold', {})
        aggregations = gold_cfg.get('aggregations', [])
        result: Dict[str, DataFrame] = {}

        for agg in aggregations:
            name = agg.get('name')
            group_by = agg.get('group_by', [])
        
            if not name or not group_by:
                self.logger.warning(
                    f'Skipping aggregation: missing name or group_by. '
                    f'name={name}, group_by={group_by}'
                )
                continue
            
            missing_cols = [col for col in group_by if col not in df.columns]
            if missing_cols:
                self.logger.warning(
                    f'Skipping aggregation "{name}": columns not found: {missing_cols}'
                )
                continue
            
            agg_df = (
                df.groupBy(*group_by)
                .agg(F.count('*').alias('brewery_count'))
                .withColumn("refdate", F.lit(self.config.airflow_ds))
            )
        
            result[name] = agg_df
        
            self.logger.info(
                f'Created aggregation "{name}" grouped by {group_by}'
            )

        if not result:
            self.logger.warning('No valid aggregations created')
            return None

        self.logger.info(f'Transformation completed: {len(result)} aggregation(s)')
        return result

    def write_output(self, data: Optional[Dict[str, DataFrame]]) -> None:
        """
        Write aggregated data to Gold layer GCS bucket.

        Writes each aggregation as a separate Parquet file with Snappy compression.
        Stops Spark session after writing all aggregations.

        Args:
            data: Dictionary mapping aggregation names to aggregated DataFrames

        Raises:
            pyspark.sql.utils.AnalysisException: If write operation fails
        """
        if not data:
            self.logger.warning('No data to write to Gold layer')
            return

        for name, df in data.items():
            df = df.coalesce(1)

            gold_path = (
                f"gs://{self.config.bucket_gold}/"
                f"{self.config.table_name}/{name}/"
                f"{self.config.blob_fill_path}/"
            )

            record_count = df.count()
            df.write \
                .mode("overwrite") \
                .option("compression", "snappy") \
                .parquet(gold_path)

            self.logger.info(
                f'Gold written to {gold_path}: {record_count} records'
            )

        self.logger.info(f'All Gold aggregations written: {len(data)} dataset(s)')
        self.spark.stop()