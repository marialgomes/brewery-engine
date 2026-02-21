"""
Main entry point for the brewery ingestion engine.

This module orchestrates the data ingestion pipeline from the Open Brewery DB API
to Google Cloud Storage Bronze layer.
"""
import sys
from libs.workflow import Workflow


def main() -> int:
    """
    Execute the ingestion pipeline.

    Returns:
        int: Exit code (0 for success, 1 for failure)
    """
    try:
        pipeline = Workflow()
        pipeline.run()
        return 0
    except Exception as e:
        print(f"Error: {e}", flush=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
