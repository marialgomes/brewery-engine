"""
Base class for layer processors in the medallion architecture.

Provides abstract interface for Silver and Gold layer processing.
"""
from abc import ABC, abstractmethod
from typing import Any, Optional


class LayerProcessor(ABC):
    """
    Abstract base class for processing data layers.

    Defines the interface for loading, transforming, and writing data
    in the medallion architecture (Bronze -> Silver -> Gold).

    Attributes:
        config: Configuration object containing settings and paths
        logger: Logger instance for logging operations
    """
    def __init__(self, config: Any) -> None:
        """
        Initialize layer processor with configuration.

        Args:
            config: Configuration object with settings and paths
        """
        self.config = config
        self.logger = config.logger

    @abstractmethod
    def load_source(self) -> Optional[Any]:
        """
        Load source data for processing.

        Returns:
            Source data (typically a Spark DataFrame or None if no data available)
        """
        pass

    @abstractmethod
    def transform(self, data: Any) -> Optional[Any]:
        """
        Transform the loaded data according to layer-specific rules.

        Args:
            data: Source data to transform

        Returns:
            Transformed data (typically a Spark DataFrame or dict of DataFrames)
        """
        pass

    @abstractmethod
    def write_output(self, data: Any) -> None:
        """
        Write transformed data to the target storage.

        Args:
            data: Transformed data to write
        """
        pass

    def run(self) -> None:
        """
        Execute the complete processing pipeline.

        Orchestrates loading, transformation, and writing of data.
        Skips processing if no source data is available.
        """
        data = self.load_source()
        if data is None:
            self.logger.warning('No data to process')
            return
        transformed = self.transform(data)
        if transformed is not None:
            self.write_output(transformed)
