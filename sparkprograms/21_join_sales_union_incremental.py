# ============================================================================
# 21 - UNION of daily files + removing duplicates (incremental load pattern)
# Datasets: join_sales_20260506.csv  (day 1)
#           join_sales_20260507.csv  (day 2 = day1 rows repeated + new rows)
# Topic   : union / unionByName, dropDuplicates, input_file_name, dedup by date
#
# REAL WORLD : every day a new file lands. You append it and de-duplicate.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("sales_union").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

day1 = spark.read.csv("D:/bigdata/drivers/join_sales_20260506.csv", header=True, inferSchema=True)
day2 = spark.read.csv("D:/bigdata/drivers/join_sales_20260507.csv", header=True, inferSchema=True)
print("day1 rows =", day1.count(), " day2 rows =", day2.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : stack both files with unionByName
# ----------------------------------------------------------------------------
# unionByName matches columns by NAME (safer than union which matches by order).
all_sales = day1.unionByName(day2)
print("========== combined (with duplicates) ==========")
print("combined rows =", all_sales.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : remove exact duplicate sale rows
# ----------------------------------------------------------------------------
# day2 contains all of day1 again, so many rows repeat.
dedup = all_sales.dropDuplicates()
print("========== after dropDuplicates ==========")
print("unique rows =", dedup.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : keep one row per sale_id (latest wins)
# ----------------------------------------------------------------------------
# If a sale_id appears on both days, keep the record with the newest sale_date.
from pyspark.sql.window import Window
w = Window.partitionBy("sale_id").orderBy(F.col("sale_date").desc())
latest = all_sales.withColumn("rn", F.row_number().over(w)) \
                  .filter(F.col("rn") == 1).drop("rn")
print("========== one row per sale_id ==========")
print("distinct sale_id rows =", latest.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : read BOTH files at once with a wildcard path
# ----------------------------------------------------------------------------
# input_file_name() tells you which file each row came from.
multi = spark.read.csv("D:/bigdata/drivers/join_sales_2026050*.csv",
                       header=True, inferSchema=True) \
             .withColumn("source_file", F.input_file_name())
print("========== rows per source file ==========")
multi.groupBy(F.substring_index("source_file", "/", -1).alias("file")).count().show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : daily revenue + revenue per region from clean data
# ----------------------------------------------------------------------------
print("========== revenue per sale_date ==========")
dedup.groupBy("sale_date").agg(
    F.count("*").alias("sales"),
    F.round(F.sum("total_amount"), 2).alias("revenue"),
).orderBy("sale_date").show()

print("========== revenue per region + channel ==========")
dedup.groupBy("region").pivot("channel").agg(F.round(F.sum("total_amount"), 0)).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : NEW sales that appeared only on day2 (left_anti)
# ----------------------------------------------------------------------------
print("========== brand new sales on day2 ==========")
day2.join(day1, on="sale_id", how="left_anti") \
    .select("sale_id", "customer_id", "sale_date", "total_amount").show(truncate=False)

spark.stop()
