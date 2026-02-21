import os
from typing import List
from google.cloud import storage
from libs.config import Config
from libs.utils.log import set_logger


class Load(Config):
    """
    Class for loading data to Google Cloud Storage Bronze layer.

    Handles uploading compressed JSON files to GCS, including cleanup
    of existing files in the target prefix before upload.

    Attributes:
        logger: Logger instance for load operations
    """
    def __init__(self) -> None:
        """Initialize Load class with logger and parent configuration."""
        super().__init__()
        self.logger = set_logger(__name__)

    def _bronze_remote_prefix(self) -> str:
        """
        Generate the remote prefix path for Bronze layer files.

        Returns:
            str: Remote prefix path in format 'bronze/{table_name}/{year}/{month}/{day}'
        """
        return f'bronze/{self.engine_name}/{self.table_name}/{self.blob_fill_path}'

    def _delete_files_in_prefix(self, bucket_name: str, prefix: str) -> None:
        """
        Delete all files in the specified GCS bucket prefix.

        Args:
            bucket_name: Name of the GCS bucket
            prefix: Prefix path to delete files from

        Raises:
            ValueError: If prefix is empty or invalid
        """
        if not prefix or prefix in ('/', ''):
            raise ValueError(f'Invalid path for deletion: {prefix}')
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blobs_deleted = 0
        for blob in bucket.list_blobs(prefix=prefix):
            blob.delete()
            blobs_deleted += 1
        self.logger.info(f'Cleaned {blobs_deleted} file(s) in prefix {prefix} of bucket {bucket_name}')

    def upload_to_bronze(self) -> None:
        """
        Upload compressed files to GCS Bronze layer.

        Finds all .gz files in the bronze workdir, deletes existing files
        in the target prefix, and uploads new files to GCS.

        If SKIP_GCS_UPLOAD environment variable is set to 'true', this
        method will skip the upload and log a message instead.

        Raises:
            FileNotFoundError: If bronze workdir does not exist
            google.cloud.exceptions.GoogleCloudError: If GCS upload fails
        """
        files: List[str] = [
            f for f in os.listdir(self.local_bronze_workdir)
            if f.endswith('.gz')
        ]
        if not files:
            self.logger.warning('No .gz files in Bronze workdir to upload')
            return
        if self.skip_gcs_upload:
            self.logger.info(
                'SKIP_GCS_UPLOAD enabled - Bronze files remain in '
                f'{self.local_bronze_workdir}'
            )
            return
        prefix = self._bronze_remote_prefix()
        self._delete_files_in_prefix(self.bucket_bronze, prefix)
        storage_client = storage.Client()
        bucket = storage_client.bucket(self.bucket_bronze)
        for file_name in files:
            local_path = os.path.join(self.local_bronze_workdir, file_name)
            remote_path = f'{prefix}/{file_name}'
            blob = bucket.blob(remote_path)
            blob.upload_from_filename(
                local_path, content_type='application/gzip'
            )
            self.logger.info(f'Uploaded {file_name} -> {remote_path}')
        self.logger.info(f'Bronze load to GCS completed: {len(files)} file(s) uploaded')