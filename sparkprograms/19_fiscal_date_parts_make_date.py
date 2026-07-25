# ============================================================================
# 19 - BUILDING dates from parts + semicolon file + quarter/fiscal logic
# Dataset : D:/bigdata/drivers/fiscal_date_parts.csv  (delimiter = ';')
#           event_id;yr;mo;dy;hr;mi;se;txn_date;start_dt;end_dt;region;category
# Topic   : make_date, make_timestamp, quarter, datediff, between filter
#
# Here the date is stored as SEPARATE columns (yr, mo, dy). We must rebuild it.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("fiscal_dates").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# file uses semicolons, not commas
df = spark.read.option("header", True).option("sep", ";").option("inferSchema", True) \
              .csv("D:/bigdata/drivers/fiscal_date_parts.csv")
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : build a DATE from yr, mo, dy columns
# ----------------------------------------------------------------------------
# make_date(year, month, day) assembles a proper date column.
df = df.withColumn("event_date", F.make_date("yr", "mo", "dy"))
print("========== make_date ==========")
df.select("event_id", "yr", "mo", "dy", "event_date").show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : build a full TIMESTAMP from all 6 parts
# ----------------------------------------------------------------------------
df = df.withColumn(
    "event_ts",
    F.make_timestamp("yr", "mo", "dy", "hr", "mi", "se")
)
print("========== make_timestamp ==========")
df.select("event_id", "event_ts").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (EASY) : parse the already-string txn_date and get quarter
# ----------------------------------------------------------------------------
df = df.withColumn("txn_dt", F.to_date("txn_date", "yyyy-MM-dd"))
df = df.withColumn("txn_quarter", F.quarter("txn_dt"))
df = df.withColumn("txn_year",    F.year("txn_dt"))
print("========== quarter of transaction ==========")
df.select("event_id", "txn_dt", "txn_year", "txn_quarter").show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : duration of the period start_dt -> end_dt (in days)
# ----------------------------------------------------------------------------
df = df.withColumn("start_d", F.to_date("start_dt", "yyyy-MM-dd")) \
       .withColumn("end_d",   F.to_date("end_dt",   "yyyy-MM-dd"))
df = df.withColumn("period_days", F.datediff(F.col("end_d"), F.col("start_d")))
print("========== period length ==========")
df.select("event_id", "start_d", "end_d", "period_days") \
  .orderBy(F.col("period_days").desc()).show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : is the txn_date INSIDE its own start..end period?
# ----------------------------------------------------------------------------
df = df.withColumn(
    "in_period",
    F.when(F.col("txn_dt").between(F.col("start_d"), F.col("end_d")), "YES").otherwise("NO")
)
print("========== txn inside period? ==========")
df.select("event_id", "txn_dt", "start_d", "end_d", "in_period").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : count events per region per quarter (pivot)
# ----------------------------------------------------------------------------
print("========== region x quarter ==========")
df.groupBy("region").pivot("txn_quarter").count().orderBy("region").show()

print("========== events per category ==========")
df.groupBy("category").count().orderBy(F.col("count").desc()).show()

spark.stop()
