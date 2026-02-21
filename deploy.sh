#!/usr/bin/env bash
# Run with: bash deploy.sh  or  ./deploy.sh  (do not use: sh deploy.sh)
set -euo pipefail

#!/usr/bin/env bash
set -e

BUCKET="gs://dataeng-prod-engines-sa-east1-std"

echo "Uploading ingestion..."
gsutil -m cp -r brewery_ingestion_engine ${BUCKET}/

echo "Building zip..."
zip -r brewery_ingestion_engine.zip brewery_ingestion_engine -x "*.pyc" -x "*/__pycache__/*"

echo "Uploading zip..."
gsutil cp brewery_ingestion_engine.zip ${BUCKET}/

echo "Uploading processing folder..."
gsutil -m cp -r brewery_processing_engine ${BUCKET}/

echo "Building zip..."
zip -r brewery_processing_engine.zip brewery_processing_engine -x "*.pyc" -x "*/__pycache__/*"

echo "Uploading zip..."
gsutil cp brewery_processing_engine.zip ${BUCKET}/

rm brewery_processing_engine.zip

echo "Done."
gsutil ls -r ${BUCKET}