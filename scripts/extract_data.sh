#!/bin/bash
# Downloads the Olist Brazilian e-commerce dataset from Kaggle and
# extracts the CSV files into the local data directory.
set -euo pipefail

RAW_DIR="/opt/airflow/data/raw"
ZIP_PATH="/opt/airflow/data/brazilian-ecommerce.zip"
DATASET_URL="https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce?datasetVersionNumber=7"

mkdir -p "${RAW_DIR}"

echo "Downloading dataset from Kaggle..."
curl -L -o "${ZIP_PATH}" "${DATASET_URL}"

echo "Extracting zip file..."
python3 -c "import zipfile; zipfile.ZipFile('${ZIP_PATH}', 'r').extractall('${RAW_DIR}/')"

rm "${ZIP_PATH}"
echo "Extraction complete."
