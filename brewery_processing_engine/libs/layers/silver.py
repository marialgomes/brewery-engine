"""
Silver layer processor for brewery data.

Transforms Bronze layer data by applying data quality rules, type conversions,
and partitioning for efficient storage and querying.
"""
from typing import Optional, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from brewery_processing_engine.libs.layers.base import LayerProcessor


class SilverProcessor(LayerProcessor):
    """
    Processor for Silver layer transformations.

    Loads data from Bronze layer, applies data quality transformations
    (null filling, case conversions, type casting), and writes to Silver
    layer as partitioned Parquet files.

    Attributes:
        spark: SparkSession instance for data processing
        config: Configuration object with settings and paths
        logger: Logger instance for logging operations
    """
    def __init__(self, config: Any) -> None:
        """
        Initialize Silver processor with Spark session.

        Args:
            config: Configuration object with settings and paths
        """
        super().__init__(config)
        self.spark = SparkSession.builder \
            .appName("BrewerySilverLayer") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "1") \
            .config("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "200") \
            .config("spark.sql.files.maxPartitionBytes", "134217728") \
            .config("spark.sql.shuffle.partitions", "200") \
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "134217728") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .getOrCreate()

        self.spark.conf.set(
            "spark.sql.sources.partitionOverwriteMode", "dynamic"
        )

    def load_source(self) -> Optional[DataFrame]:
        """
        Load data from Bronze layer GCS bucket.

        Reads compressed JSON files from Bronze layer and returns as Spark DataFrame.

        Returns:
            Spark DataFrame containing Bronze layer data, or None if no data found

        Raises:
            pyspark.sql.utils.AnalysisException: If GCS path is invalid or inaccessible
        """
        gcs_path = f"gs://{self.config.bucket_bronze}/{self.config.bronze_gcs_prefix}/*.gz"

        df = (
            self.spark.read
            .option("multiline", "true")
            .json(gcs_path)
        )

        if df.rdd.isEmpty():
            self.logger.warning(f"No data found in Bronze layer: {gcs_path}")
            return None

        record_count = df.count()
        df = df.cache()
        self.logger.info(f"Bronze data loaded and cached: {record_count} records")
        return df

    def transform(self, df: Optional[DataFrame]) -> Optional[DataFrame]:
        """
        Transform Bronze data to Silver layer format.

        Applies data quality transformations:
        - Adds extraction metadata (date, timestamp)
        - Fills null values according to configuration
        - Converts columns to uppercase/title case as configured
        - Casts all columns to StringType for consistency
        - Sanitizes partition column values

        Args:
            df: Spark DataFrame from Bronze layer

        Returns:
            Transformed Spark DataFrame, or None if input is None
        """
        if df is None:
            return None

        silver_cfg = self.config.table_config.get('silver', {})

        df = df.withColumn('extraction_date', F.lit(self.config.airflow_ds)) \
               .withColumn('extraction_timestamp', F.current_timestamp())

        null_fill = silver_cfg.get('null_fill', {})
        for col_name, fill_value in null_fill.items():
            if col_name in df.columns:
                df = df.fillna({col_name: fill_value})
                self.logger.debug(f'Applied null fill for column: {col_name}')

        for col_name in silver_cfg.get('upper_columns', []):
            if col_name in df.columns:
                df = df.withColumn(col_name, F.upper(F.col(col_name)))
                self.logger.debug(f'Applied uppercase to column: {col_name}')

        for col_name in silver_cfg.get('title_columns', []):
            if col_name in df.columns:
                df = df.withColumn(col_name, F.initcap(F.col(col_name)))
                self.logger.debug(f'Applied title case to column: {col_name}')

        for col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(StringType()))

        partition_cols = silver_cfg.get('partition_columns', [])
        for col_name in partition_cols:
            if col_name in df.columns:
                df = df.withColumn(
                    col_name,
                    F.regexp_replace(F.col(col_name), r'[^\w\d_\-]', '_')
                )
                self.logger.debug(f'Sanitized partition column: {col_name}')

        self.logger.info('Transformation completed')
        return df

    def write_output(self, df: Optional[DataFrame]) -> None:
        """
        Write transformed data to Silver layer GCS bucket.

        Writes data as partitioned Parquet files with Snappy compression.
        Uses dynamic partition overwrite mode to update only affected partitions.

        Args:
            df: Transformed Spark DataFrame to write

        Raises:
            pyspark.sql.utils.AnalysisException: If write operation fails
        """
        if df is None:
            self.logger.warning('No data to write to Silver layer')
            return

        silver_cfg = self.config.table_config.get('silver', {})
        partition_cols = [
            c for c in silver_cfg.get('partition_columns', [])
            if c in df.columns
        ]

        num_partitions = self._calculate_optimal_partitions(df, partition_cols)
        if num_partitions != df.rdd.getNumPartitions():
            df = df.coalesce(num_partitions)
            self.logger.info(f'Repartitioned to {num_partitions} partition(s)')

        gcs_path = f'gs://{self.config.bucket_silver}/{self.config.silver_gcs_prefix}'

        writer = df.write.mode('overwrite').option('compression', 'snappy')

        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
            self.logger.info(f'Writing with partitions: {partition_cols}')

        writer.parquet(gcs_path)

        self.logger.info(
            f'Silver written to {gcs_path}: {num_partitions} partition(s), '
            f'{len(partition_cols)} partition column(s)'
        )

    def _calculate_optimal_partitions(
        self, df: DataFrame, partition_cols: list
    ) -> int:
        """
        Calculate optimal number of partitions to avoid small files.

        Target: Each partition should produce files between 128MB-256MB.
        For partitioned writes, ensures each partition directory has reasonable file count.
        Uses heuristics to avoid expensive count() operations when possible.

        Args:
            df: DataFrame to partition
            partition_cols: List of partition column names

        Returns:
            int: Optimal number of partitions
        """
        current_partitions = df.rdd.getNumPartitions()
        target_file_size_mb = 200
        min_partitions = 1
        max_partitions = 200

        if partition_cols and len(partition_cols) > 0:
            try:
                num_unique_partitions = df.select(*partition_cols).distinct().count()
                if num_unique_partitions > 0:
                    partitions_per_partition_value = max(
                        1,
                        min(10, current_partitions // max(num_unique_partitions, 1))
                    )
                    optimal = max(min_partitions, min(
                        num_unique_partitions * partitions_per_partition_value,
                        max_partitions
                    ))
                    self.logger.debug(
                        f'Partitioned write: {num_unique_partitions} unique partition values, '
                        f'optimal partitions: {optimal}'
                    )
                    return optimal
            except Exception as e:
                self.logger.warning(
                    f'Could not calculate unique partitions, using default: {e}'
                )

        if current_partitions <= 2:
            return current_partitions

        estimated_size_mb = current_partitions * 50
        optimal = max(min_partitions, min(
            estimated_size_mb // target_file_size_mb,
            max_partitions
        ))

        if optimal < current_partitions:
            self.logger.debug(
                f'Coalescing from {current_partitions} to {optimal} partitions '
                f'(estimated size: {estimated_size_mb}MB)'
            )
        else:
            optimal = current_partitions

        return optimal