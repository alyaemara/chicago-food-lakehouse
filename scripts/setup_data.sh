#!/usr/bin/env bash
# Download the full Chicago Food Inspections CSV and load it into HDFS (Raw layer).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data_raw
echo "Download started: $(date)"
curl -L --compressed --retry 5 --retry-delay 10 -o data_raw/food_inspections.csv \
  "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
docker exec spark-master hdfs dfs -mkdir -p /food/raw
docker exec spark-master hdfs dfs -put -f /opt/project/data_raw/food_inspections.csv /food/raw/
docker exec spark-master hdfs dfs -ls -h /food/raw
