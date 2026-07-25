# ============================================================================
# 33 - UTC / EPOCH / TIMEZONE masterclass
# Datasets: D:/bigdata/drivers/iot_events_data.csv  (real epoch column)
#           + a small in-code dataframe of events in different time zones
# Topic   : from_unixtime, unix_timestamp, to_utc_timestamp,
#           from_utc_timestamp, date_format, hour bucketing, import time
#
# GOLDEN RULE : store everything in UTC, convert to local ONLY when displaying.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("utc_timestamps").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# PART A : EPOCH seconds -> timestamp (real IoT data)
# ============================================================================
iot = spark.read.csv("D:/bigdata/drivers/iot_events_data.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : epoch seconds -> UTC timestamp and back to epoch
# ----------------------------------------------------------------------------
iot = iot.withColumn("event_ts_utc", F.to_timestamp(F.from_unixtime("event_epoch")))
iot = iot.withColumn("back_to_epoch", F.unix_timestamp("event_ts_utc"))  # should equal input
print("========== epoch <-> timestamp round trip ==========")
iot.select("event_epoch", "event_ts_utc", "back_to_epoch").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : show the SAME instant in three time zones
# ----------------------------------------------------------------------------
# from_utc_timestamp(utc, zone) = what the wall clock reads in that zone.
iot = (iot
    .withColumn("time_kolkata",  F.from_utc_timestamp("event_ts_utc", "Asia/Kolkata"))
    .withColumn("time_newyork",  F.from_utc_timestamp("event_ts_utc", "America/New_York"))
    .withColumn("time_tokyo",    F.from_utc_timestamp("event_ts_utc", "Asia/Tokyo")))
print("========== one instant, three zones ==========")
iot.select("event_ts_utc", "time_kolkata", "time_newyork", "time_tokyo").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : format + extract parts (date_format, hour)
# ----------------------------------------------------------------------------
iot = (iot
    .withColumn("day",       F.to_date("event_ts_utc"))
    .withColumn("hour",      F.hour("event_ts_utc"))
    .withColumn("weekday",   F.date_format("event_ts_utc", "EEEE"))
    .withColumn("pretty",    F.date_format("event_ts_utc", "dd-MMM-yyyy HH:mm")))
print("========== formatted parts ==========")
iot.select("device_id", "pretty", "hour", "weekday").show(5, truncate=False)

print("========== events per hour of day ==========")
iot.groupBy("hour").count().orderBy("hour").show()


# ============================================================================
# PART B : LOCAL wall-clock times -> normalise to UTC
# ============================================================================
# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : several branches log local time; convert all to UTC
# ----------------------------------------------------------------------------
# Build a tiny dataframe: each row is a local reading + its zone.
rows = [
    ("Mumbai",   "Asia/Kolkata",     "2026-01-15 09:30:00"),
    ("London",   "Europe/London",    "2026-01-15 09:30:00"),
    ("New York", "America/New_York", "2026-01-15 09:30:00"),
    ("Tokyo",    "Asia/Tokyo",       "2026-01-15 09:30:00"),
    ("Sydney",   "Australia/Sydney", "2026-01-15 09:30:00"),
]
branches = spark.createDataFrame(rows, ["branch", "zone", "local_time"])
branches = branches.withColumn("local_ts", F.to_timestamp("local_time", "yyyy-MM-dd HH:mm:ss"))

# to_utc_timestamp(local, zone) = the UTC instant for that local reading.
branches = branches.withColumn("utc_ts", F.to_utc_timestamp("local_ts", F.col("zone")))
print("========== local 9:30 in each branch -> UTC ==========")
branches.select("branch", "zone", "local_time", "utc_ts") \
        .orderBy("utc_ts").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : how many hours ahead/behind UTC is each branch
# ----------------------------------------------------------------------------
branches = branches.withColumn(
    "offset_hours",
    (F.unix_timestamp("local_ts") - F.unix_timestamp("utc_ts")) / 3600
)
print("========== UTC offset per branch ==========")
branches.select("branch", "offset_hours").orderBy("offset_hours").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : add a load timestamp + partition-ready date columns
# ----------------------------------------------------------------------------
# Typical for writing partitioned data lakes: year/month/day from UTC.
iot_out = (iot
    .withColumn("load_ts_utc", F.to_utc_timestamp(F.current_timestamp(), "Asia/Kolkata"))
    .withColumn("year",  F.year("event_ts_utc"))
    .withColumn("month", F.month("event_ts_utc"))
    .withColumn("day_p", F.dayofmonth("event_ts_utc")))
print("========== partition columns ==========")
iot_out.select("device_id", "event_ts_utc", "year", "month", "day_p", "load_ts_utc") \
       .show(5, truncate=False)

spark.stop()
