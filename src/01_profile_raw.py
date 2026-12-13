import time
from pyspark.sql import functions as F
from common import get_spark, read_raw

spark = get_spark("01_profile_raw")

# 1) Does any record contain a line break inside quotes?
t0 = time.time(); n_single = read_raw(spark, multiline=False).count(); t_single = time.time() - t0
t0 = time.time(); n_multi = read_raw(spark, multiline=True).count();  t_multi = time.time() - t0
print(f"Rows with multiLine=False: {n_single}  ({t_single:.1f} s)")
print(f"Rows with multiLine=True : {n_multi}  ({t_multi:.1f} s)")

# 2) Profile the raw data
df = read_raw(spark, multiline=False).cache()
df.printSchema()
print("Input partitions:", df.rdd.getNumPartitions())
print("Total records:", df.count())
print("Corrupt records:", df.filter(F.col("_corrupt_record").isNotNull()).count())

print("Inspection date range:")
df.select(F.min("inspection_date").alias("min_date"),
          F.max("inspection_date").alias("max_date")).show()

print("Null values per column:")
cols = [c for c in df.columns if c != "_corrupt_record"]
df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).show(vertical=True)

print("Results distribution:")
df.groupBy("results").count().orderBy(F.desc("count")).show(truncate=False)

spark.stop()
