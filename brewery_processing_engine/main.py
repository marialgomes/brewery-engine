"""
Main entry point for the brewery processing engine.

This module orchestrates the data processing pipeline from Bronze to Silver
and Gold layers using Apache Spark.
"""
import sys
from brewery_processing_engine.config import Config
from brewery_processing_engine.libs.layers.silver import SilverProcessor
from brewery_processing_engine.libs.layers.gold import GoldProcessor


def run() -> None:
    """
    Execute the processing pipeline.

    Runs Silver and/or Gold layer processing based on the configured layer parameter.

    Raises:
        Exception: If any layer processing fails
    """
    cfg = Config()
    layer = cfg.layer
    if layer in ("silver", "all"):
        SilverProcessor(cfg).run()
    if layer in ("gold", "all"):
        GoldProcessor(cfg).run()
    cfg.logger.info(f'Processing pipeline (layer={layer}) finished successfully')


def main() -> int:
    """
    Execute the processing pipeline.

    Returns:
        int: Exit code (0 for success, 1 for failure)
    """
    try:
        run()
        return 0
    except Exception as e:
        print(f"Error: {e}", flush=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
