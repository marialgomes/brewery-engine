from libs.extraction import Extraction
from libs.transform import Transform
from libs.load import Load


class Workflow:
    """
    Main workflow orchestrator for the ingestion pipeline.

    Coordinates the ETL process: extraction from API, transformation/compression,
    and loading to GCS Bronze layer.

    Attributes:
        extraction (Extraction): Instance for data extraction
        transform (Transform): Instance for data transformation
        load (Load): Instance for data loading
    """
    def __init__(self) -> None:
        """Initialize workflow with extraction, transform, and load components."""
        self.extraction = Extraction()
        self.transform = Transform()
        self.load = Load()

    def run(self) -> None:
        """
        Execute the complete ingestion pipeline.

        Runs the ETL process in sequence:
        1. Extract data from API
        2. Transform and compress data
        3. Upload to GCS Bronze layer

        Raises:
            Exception: If any step of the pipeline fails
        """
        self.extraction.extract_data()
        self.transform.transform_and_compress()
        self.load.upload_to_bronze()
