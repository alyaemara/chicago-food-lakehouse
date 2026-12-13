import time
from pyspark.sql import functions as F
from common import get_spark, read_raw, HDFS, RAW_CSV

spark = get_spark("02_csv_to_parquet")

df = (read_raw(spark)
      .drop("_corrupt_record")
      .withColumn("inspection_year", F.year("inspection_date")))

# Same data, partitioned by inspection year, written with three codecs.
# repartition("inspection_year") puts each year in one task, so each
# year folder gets one file instead of many small files.
for codec in ["snappy", "gzip", "zstd"]:
    path = f"{HDFS}/parquet/inspections_{codec}"
    t0 = time.time()
    (df.repartition("inspection_year")
       .write.mode("overwrite")
       .option("compression", codec)
       .partitionBy("inspection_year")
       .parquet(path))
    print(f"[write] {codec:6s}: {time.time() - t0:6.1f} s  ->  {path}")

# Storage size of each copy in HDFS
conf = spark._jsc.hadoopConfiguration()
Path = spark._jvm.org.apache.hadoop.fs.Path

def size_mb(p):
    fs = Path(p).getFileSystem(conf)
    return fs.getContentSummary(Path(p)).getLength() / (1024 * 1024)

csv_mb = size_mb(RAW_CSV)
print(f"\n[size] CSV (raw)       : {csv_mb:8.1f} MB")
for codec in ["snappy", "gzip", "zstd"]:
    mb = size_mb(f"{HDFS}/parquet/inspections_{codec}")
    print(f"[size] Parquet {codec:6s}  : {mb:8.1f} MB  ({100 * mb / csv_mb:4.1f}% of CSV)")

# Check: the Parquet copy has the same rows as the CSV
pq = spark.read.parquet(f"{HDFS}/parquet/inspections_snappy")
print("\nRows in CSV    :", df.count())
print("Rows in Parquet:", pq.count())
pq.printSchema()
pq.groupBy("inspection_year").count().orderBy("inspection_year").show(20)

spark.stop()
