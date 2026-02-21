import json
from time import sleep
from typing import Tuple, Optional
import requests
from libs.config import Config
from libs.utils.log import set_logger


class Extraction(Config):
    """
    Class for extracting data from the Open Brewery DB API.

    Inherits configuration from Config class and handles paginated API requests,
    saving responses to local JSON files.

    Attributes:
        logger: Logger instance for extraction operations
    """
    def __init__(self) -> None:
        """Initialize Extraction class with logger and parent configuration."""
        super().__init__()
        self.logger = set_logger(__name__)
        self.logger.info('Initializing Extraction class')

    def get_response(self) -> Tuple[int, Optional[requests.Response]]:
        """
        Fetch data from the API with pagination support.

        Iterates through API pages, saves each page to a JSON file,
        and continues until no more data is available.

        Returns:
            tuple: A tuple containing:
                - status_code (int): HTTP status code of the last response
                - response (Optional[requests.Response]): Last response object, or None if no requests were made

        Raises:
            requests.exceptions.RequestException: If a request fails
            json.JSONDecodeError: If response is not valid JSON
        """
        page = 1
        per_page = 200
        last_response = None
        total_records = 0
        
        self.logger.info(f'Starting data extraction from API: {self.url}')
        self.logger.info(f'Pagination configured: {per_page} records per page')
        
        while True:
            url = f"{self.url}?per_page={per_page}&page={page}"
            self.logger.info(f'Fetching data from page {page}: {url}')
            
            try:
                response = requests.get(url=url, headers=self.headers, stream=True)
                last_response = response
                
                if response.status_code != 200:
                    self.logger.error(f'Request failed with status code {response.status_code}')
                    break
                
                json_data = response.json()
                
                if not json_data or len(json_data) == 0:
                    self.logger.info(f'No data returned on page {page}. Ending extraction.')
                    break
                
                records_count = len(json_data)
                total_records += records_count
                self.logger.info(f'Page {page}: {records_count} records found (total so far: {total_records})')
                
                file_path = f'{self.local_input_workdir}/{self.table_name}-{self.airflow_ds_nodash}-{page}.json'
                self.logger.info(f'Writing JSON file: {file_path}')
                
                with open(file_path, 'w', encoding='utf-8') as output:
                    json.dump(json_data, output, ensure_ascii=False)
                
                self.logger.info(f'Successfully saved {records_count} records to {file_path}')
                
                response.close()
                
                if len(json_data) < per_page:
                    self.logger.info(f'Last page reached. Records in this page: {len(json_data)}')
                    break
                
                page += 1
                
            except requests.exceptions.RequestException as e:
                self.logger.error(f'Request exception occurred on page {page}: {str(e)}')
                break
            except json.JSONDecodeError as e:
                self.logger.error(f'Failed to decode JSON response on page {page}: {str(e)}')
                break
            except Exception as e:
                self.logger.error(f'Unexpected error on page {page}: {str(e)}')
                break
        
        self.logger.info(f'Extraction completed. Total records extracted: {total_records}')
        
        if last_response:
            return last_response.status_code, last_response
        else:
            return 200, None

    def extract_data(self) -> Tuple[int, Optional[requests.Response]]:
        """
        Extract data from the API with retry logic.

        Attempts to fetch data with up to 2 retries, waiting 10 seconds
        between attempts in case of failure.

        Returns:
            tuple: A tuple containing:
                - status_code (int): HTTP status code of the successful response
                - response (Optional[requests.Response]): Response object from the request

        Raises:
            Exception: If data extraction fails after all retry attempts
        """
        max_retries = 2
        retry_delay = 10
        
        self.logger.info(f'Starting data extraction with {max_retries} max retries')
        
        for retry in range(max_retries):
            self.logger.info(f'Attempt {retry + 1} of {max_retries}')
            
            if retry > 0:
                self.logger.info(f'Waiting {retry_delay} seconds before retry...')
                sleep(retry_delay)
            
            try:
                status, response = self.get_response()
                
                if status == 200:
                    self.logger.info(f'Data extraction successful on attempt {retry + 1}')
                    return status, response
                else:
                    self.logger.warning(f'Attempt {retry + 1} returned status code {status}')
            except Exception as e:
                self.logger.error(f'Attempt {retry + 1} failed with error: {str(e)}')

        self.logger.error(f'Failed to extract data after {max_retries} attempts')
        raise Exception('Failed to retrieve data from the API after all retry attempts')
