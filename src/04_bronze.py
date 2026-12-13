from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, HDFS

spark = get_spark("04_bronze")

PARQUET = f"{HDFS}/parquet/inspections_snappy"
BRONZE = f"{HDFS}/delta/bronze_inspections"

# Bronze = the ingested data as-is (no cleaning) + ingestion metadata
bronze_df = (spark.read.parquet(PARQUET)
             .withColumn("_ingest_ts", F.current_timestamp())
             .withColumn("_source_file", F.lit("food_inspections.csv")))

(bronze_df.write.format("delta")
    .mode("overwrite")
    .partitionBy("inspection_year")
    .save(BRONZE))

bronze = spark.read.format("delta").load(BRONZE)
print("Bronze rows:", bronze.count())
bronze.printSchema()
bronze.select("inspection_id", "dba_name", "inspection_date", "results",
              "inspection_year", "_ingest_ts", "_source_file").show(3, truncate=False)

print("Bronze table history:")
(DeltaTable.forPath(spark, BRONZE).history()
    .select("version", "timestamp", "operation",
            F.col("operationMetrics.numOutputRows").alias("rows_written"),
            F.col("operationMetrics.numFiles").alias("files"))
    .show(truncate=False))

spark.stop()
