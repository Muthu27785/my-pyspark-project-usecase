# ============================================================================
# 37 - UNIX TIMESTAMP + TIMEZONE : "who was born first?"  (mirrors your doc)
# Dataset : D:/bigdata/drivers/unixTimestampData_namedobcity.csv
#           (name, dob=unix seconds, country, birth_date_str)
# Topic   : from_unixtime, unix_timestamp, to_timestamp, order by epoch,
#           from_utc_timestamp / to_utc_timestamp across many zones,
#           window rank + lag gap between births
#
# IDEA : an earlier UNIX timestamp = an earlier absolute moment = older person.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_unixtime, unix_timestamp, to_timestamp, to_date,
    from_utc_timestamp, to_utc_timestamp, date_format, current_timestamp,
    rank, dense_rank, lag, round as sround, expr
)
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("unix_timezone").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/unixTimestampData_namedobcity.csv",
                    header=True, inferSchema=True)
print("========== RAW ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : unix seconds -> timestamp, and timestamp -> back to unix
# ----------------------------------------------------------------------------
df = (df
    .withColumn("dob_ts",  to_timestamp(from_unixtime(col("dob"))))
    .withColumn("dob_unix", unix_timestamp(col("dob_ts"))))     # round trip check
print("========== epoch <-> timestamp ==========")
df.select("name", "dob", "dob_ts", "dob_unix").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 2 : WHO WAS BORN FIRST (oldest) - order ascending by the epoch
# ----------------------------------------------------------------------------
print("========== oldest people first ==========")
df.orderBy(col("dob").asc()).select("name", "country", "dob_ts").show(10, truncate=False)
print("========== youngest people first ==========")
df.orderBy(col("dob").desc()).select("name", "country", "dob_ts").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : show one birth moment in MANY time zones
# ----------------------------------------------------------------------------
# from_utc_timestamp(utc, zone) -> wall-clock reading in that zone.
df3 = (df
    .withColumn("as_IST",    from_utc_timestamp(col("dob_ts"), "Asia/Kolkata"))
    .withColumn("as_EST",    from_utc_timestamp(col("dob_ts"), "America/New_York"))
    .withColumn("as_London", from_utc_timestamp(col("dob_ts"), "Europe/London"))
    .withColumn("as_Sydney", from_utc_timestamp(col("dob_ts"), "Australia/Sydney")))
print("========== same instant, many zones ==========")
df3.select("name", "dob_ts", "as_IST", "as_EST", "as_London", "as_Sydney") \
   .show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : compare current time across zones (to_utc + from_utc combo)
# ----------------------------------------------------------------------------
zones = spark.range(1).withColumn("now", current_timestamp())
zones = (zones
    .withColumn("EST", to_utc_timestamp(from_utc_timestamp(col("now"), "EST"), "IST"))
    .withColumn("PST", to_utc_timestamp(from_utc_timestamp(col("now"), "PST"), "IST"))
    .withColumn("UTC", to_utc_timestamp(from_utc_timestamp(col("now"), "UTC"), "IST")))
print("========== current time viewed via zones ==========")
zones.show(1, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 (WINDOW) : global birth rank + gap in days to the previous birth
# ----------------------------------------------------------------------------
w = Window.orderBy(col("dob").asc())
df5 = (df
    .withColumn("birth_rank",       rank().over(w))
    .withColumn("birth_dense_rank", dense_rank().over(w))
    .withColumn("prev_epoch",       lag("dob").over(w))
    .withColumn("gap_days",         sround((col("dob") - col("prev_epoch")) / 86400.0, 1)))
print("========== birth order + gap ==========")
df5.select("name", "country", "dob_ts", "birth_rank", "gap_days") \
   .orderBy("birth_rank").show(10, truncate=False)


# ----------------------------------------------------------------------------
# STEP 6 : UTC offset (hours) that applied for each country reading
# ----------------------------------------------------------------------------
df6 = (df
    .withColumn("ist_view", from_utc_timestamp(col("dob_ts"), "Asia/Kolkata"))
    .withColumn("offset_hours",
                sround((unix_timestamp("ist_view") - unix_timestamp("dob_ts")) / 3600.0, 1)))
print("========== IST offset per row ==========")
df6.select("name", "dob_ts", "ist_view", "offset_hours").show(5, truncate=False)

spark.stop()
