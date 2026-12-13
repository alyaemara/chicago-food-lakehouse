#!/usr/bin/env bash
# Run the full pipeline in order. Output of each step is saved to outputs/<step>.txt
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs outputs
for step in 01_profile_raw 02_csv_to_parquet 03_query_comparison 04_bronze 05_silver \
            06_gold 07_delta_operations 08_incremental 09_optimization; do
  echo ">>> ${step}"
  docker exec spark-master spark-submit \
    --properties-file /opt/project/config/spark-project.conf \
    "/opt/project/src/${step}.py" 2> "logs/${step}.err" | tee "outputs/${step}.txt"
done
