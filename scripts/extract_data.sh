#!/bin/bash
# Lệnh tải bộ data olist từ Kaggle theo yêu cầu của bạn
mkdir -p /opt/airflow/data/raw

echo "Downloading dataset from Kaggle..."
curl -L -o /opt/airflow/data/brazilian-ecommerce.zip \
  https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce?datasetVersionNumber=7

echo "Extracting zip file using Python..."
python3 -c "import zipfile; zipfile.ZipFile('/opt/airflow/data/brazilian-ecommerce.zip', 'r').extractall('/opt/airflow/data/raw/')"

# Dọn dẹp file zip
rm /opt/airflow/data/brazilian-ecommerce.zip

echo "Extraction complete!"
