import os
import json
import gzip
from typing import List
from libs.extraction import Extraction
from libs.utils.log import set_logger


class Transform(Extraction):
    """
    Class for transforming and compressing JSON data files.

    Combines multiple JSON files from extraction into a single file,
    then compresses it using gzip for storage in the Bronze layer.

    Attributes:
        logger: Logger instance for transform operations
    """
    def __init__(self) -> None:
        """Initialize Transform class with logger and parent configuration."""
        super().__init__()
        self.logger = set_logger(__name__)
        self.logger.info('Initializing Transform class')

    def process_bronze(self) -> None:
        """
        Process JSON files for Bronze layer.

        Combines all JSON files from input directory into a single file,
        then compresses it with gzip. The original uncompressed file is removed
        after compression.

        Raises:
            FileNotFoundError: If input directory does not exist
            json.JSONDecodeError: If any JSON file is invalid
        """
        files: List[str] = sorted([
            f for f in os.listdir(self.local_input_workdir)
            if f.endswith('.json')
        ])
    
        if not files:
            self.logger.warning('No JSON files found to process')
            return
    
        self.logger.info(f'Found {len(files)} JSON file(s)')
    
        combined_data = []
    
        for file_name in files:
            input_file_path = os.path.join(
                self.local_input_workdir,
                file_name
            )
    
            with open(input_file_path, 'r', encoding='utf-8') as input_file:
                data = json.load(input_file)
                if isinstance(data, list):
                    combined_data.extend(data)
                else:
                    combined_data.append(data)
    
        bronze_file_name = (
            f'{self.table_name}-{self.airflow_ds_nodash}.json'
        )
    
        bronze_file_path = os.path.join(
            self.local_bronze_workdir,
            bronze_file_name
        )
    
        with open(bronze_file_path, 'w', encoding='utf-8') as output_file:
            json.dump(combined_data, output_file, ensure_ascii=False)
    
        output_gz_path = f'{bronze_file_path}.gz'
    
        with open(bronze_file_path, 'rb') as input_file:
            with gzip.open(output_gz_path, 'wb') as compressed_file:
                compressed_file.writelines(input_file)
    
        os.remove(bronze_file_path)
    
        self.logger.info(
            f'Bronze completed: {len(files)} files -> 1 compressed file'
        )

    def transform_and_compress(self) -> None:
        """
        Transform and compress data for Bronze layer.

        Processes files for Bronze layer by combining and compressing JSON files.
        This method orchestrates the transformation process, combining multiple
        JSON files into a single compressed file ready for upload to GCS.

        Raises:
            FileNotFoundError: If input directory does not exist
            json.JSONDecodeError: If any JSON file is invalid
        """
        self.process_bronze()