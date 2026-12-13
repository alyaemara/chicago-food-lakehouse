# Chicago Food Inspections: Spark Lakehouse Pipeline

CSV (Raw) -> Parquet -> Bronze Delta -> Silver Delta -> Gold Delta, built with Apache Spark 3.5.7
and Delta Lake 3.2.0 on a local Hadoop 3.2.1 (HDFS) + Spark Standalone cluster in Docker.

## Dataset
- Source: City of Chicago, Food Inspections (https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5)
- Downloaded: 13 Dec 2026, 19:04 EET, from the official CSV export link
- Data range: full dataset, inspection dates 2010-01-04 to 2026-12-11
- Size: 341.4 MB CSV, 319,764 records, 17 columns
- The dataset and all generated Parquet/Delta data are not included in this repository.

## Requirements
- Docker Desktop (8 CPUs and about 6 GB memory allocated were used)
- The course Hadoop + Spark Docker project (`docker-hadoop-demo`) with `docker-compose.yml`
  and `docker-compose.spark.yml`
- Internet access on first run (Spark downloads the Delta Lake package from Maven Central)

## Configuration files
- `config/docker-compose.project.yml`: mounts this repository into the Spark containers at
  `/opt/project` and sizes the worker to 2 cores / 2 GB
- `config/spark-project.conf`: Spark master URL, Delta Lake package and SQL extensions,
  executor resources, `spark.sql.shuffle.partitions = 8`

## How to run
1. Start the cluster (from the `docker-hadoop-demo` folder; adjust the path to this repository):
   ```bash
   docker compose -f docker-compose.yml -f docker-compose.spark.yml \
     -f ~/chicago-food-lakehouse/config/docker-compose.project.yml up -d
   docker exec docker-hadoop-demo-namenode-1 hdfs dfsadmin -safemode get   # must be OFF
   ```
2. Download the data and load it into HDFS: `./scripts/setup_data.sh`
3. Run the pipeline: `./scripts/run_all.sh`

## Pipeline steps (`src/`)
| Script | Assignment part | What it does |
|---|---|---|
| `common.py` | 2.1 | Explicit schema, CSV reader, Spark session |
| `01_profile_raw.py` | 2.1 | Load with explicit schema; count, nulls, date range, results |
| `02_csv_to_parquet.py` | 2.2, 2.5 | Parquet partitioned by inspection year; snappy, gzip, zstd; sizes |
| `03_query_comparison.py` | 2.3, 2.4, 2.5 | Same 3 queries on CSV and Parquet; timing and plans |
| `04_bronze.py` | 3.1 | Bronze Delta table with ingestion metadata |
| `05_silver.py` | 3.2, 3.4 | Cleaning, duplicates, data quality rules, quarantine, parsed violations |
| `06_gold.py` | 3.3, 4 | Gold Delta tables and KPIs |
| `07_delta_operations.py` | 3.5 | Constraints, APPEND, schema evolution, MERGE, time travel, history |
| `08_incremental.py` | 5.1, 5.2 | Three date-based batches; idempotent reruns |
| `09_optimization.py` | 5.3, 5.4 | Partition pruning, caching, broadcast join; `explain("formatted")` |

## Outputs
- `outputs/<step>.txt`: console output of each step (evidence used in the report)
- `outputs/plans/`: full `explain("formatted")` plans for the optimization experiments
- `outputs/09_optimization_light_workload.txt` and `outputs/plans_light_workload/`: first
  optimization run with lighter workloads, kept for comparison
