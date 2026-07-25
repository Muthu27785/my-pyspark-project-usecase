# ============================================================================
# 16 - IoT SENSOR data : epoch time + conditional alerts + plant aggregation
# Dataset : D:/bigdata/drivers/iot_events_data.csv
#           (device_id, sensor_name, plant_location, event_epoch,
#            temperature_c, humidity_pct, pressure_bar, alert_flag)
# Topic   : from_unixtime, hour bucketing, when/otherwise, groupBy per plant
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("iot_events").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/iot_events_data.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : convert event_epoch (seconds) to a readable timestamp
# ----------------------------------------------------------------------------
df = df.withColumn("event_time", F.to_timestamp(F.from_unixtime("event_epoch")))
df = df.withColumn("event_hour", F.hour("event_time"))
print("========== epoch -> time ==========")
df.select("device_id", "event_epoch", "event_time", "event_hour").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : split plant_location into city and plant number
# ----------------------------------------------------------------------------
# 'Hyderabad_Plant1' -> city='Hyderabad', plant='Plant1'
df = df.withColumn("city",  F.split("plant_location", "_").getItem(0))
df = df.withColumn("plant", F.split("plant_location", "_").getItem(1))
print("========== plant split ==========")
df.select("plant_location", "city", "plant").distinct().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : temperature status flag with when/otherwise
# ----------------------------------------------------------------------------
df = df.withColumn(
    "temp_status",
    F.when(F.col("temperature_c") >= 100, "CRITICAL")
     .when(F.col("temperature_c") >= 85, "WARNING")
     .otherwise("NORMAL")
)
print("========== temperature status ==========")
df.select("device_id", "temperature_c", "temp_status").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : count alerts (alert_flag = 1) per plant location
# ----------------------------------------------------------------------------
print("========== alerts per plant ==========")
df.groupBy("plant_location").agg(
    F.count("*").alias("total_events"),
    F.sum("alert_flag").alias("alerts"),
    F.round(F.avg("temperature_c"), 1).alias("avg_temp"),
    F.max("temperature_c").alias("max_temp"),
).orderBy(F.col("alerts").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : city level summary + high humidity + pressure check
# ----------------------------------------------------------------------------
print("========== city summary ==========")
df.groupBy("city").agg(
    F.round(F.avg("temperature_c"), 1).alias("avg_temp"),
    F.round(F.avg("humidity_pct"), 1).alias("avg_humidity"),
    F.round(F.avg("pressure_bar"), 3).alias("avg_pressure"),
    F.sum("alert_flag").alias("alerts"),
).orderBy(F.col("avg_temp").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : devices where BOTH temp>85 AND humidity>60 (danger)
# ----------------------------------------------------------------------------
print("========== danger devices ==========")
df.filter((F.col("temperature_c") > 85) & (F.col("humidity_pct") > 60)) \
  .select("device_id", "plant_location", "temperature_c", "humidity_pct", "alert_flag") \
  .show(truncate=False)

spark.stop()
