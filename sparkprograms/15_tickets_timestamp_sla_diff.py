# ============================================================================
# 15 - TIMESTAMP arithmetic : resolution time, SLA breach, open tickets
# Dataset : D:/bigdata/drivers/tickets_data.csv
#           (ticket_id, customer_name, issue_summary, created_at, resolved_at,
#            priority, channel, assigned_agent)
# Topic   : to_timestamp, unix_timestamp diff, hours, null resolved (open)
#
# created_at / resolved_at look like '2024-03-01 09:00:00'.
# Some resolved_at are BLANK -> ticket still OPEN.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("tickets_sla").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/tickets_data.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : convert the two text columns to real timestamps
# ----------------------------------------------------------------------------
fmt = "yyyy-MM-dd HH:mm:ss"
df = df.withColumn("created_ts",  F.to_timestamp("created_at",  fmt))
df = df.withColumn("resolved_ts", F.to_timestamp("resolved_at", fmt))
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : which tickets are still OPEN (no resolved time)
# ----------------------------------------------------------------------------
print("========== open tickets ==========")
df.filter(F.col("resolved_ts").isNull()) \
  .select("ticket_id", "customer_name", "priority", "assigned_agent").show(truncate=False)
print("open count =", df.filter(F.col("resolved_ts").isNull()).count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : resolution time in HOURS (only resolved tickets)
# ----------------------------------------------------------------------------
# Subtract unix seconds of the two timestamps, divide by 3600 to get hours.
df = df.withColumn(
    "resolution_hours",
    F.round((F.unix_timestamp("resolved_ts") - F.unix_timestamp("created_ts")) / 3600, 1)
)
print("========== resolution hours ==========")
df.filter(F.col("resolution_hours").isNotNull()) \
  .select("ticket_id", "priority", "resolution_hours").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : SLA breach check based on priority
# ----------------------------------------------------------------------------
# SLA: Critical 4h, High 8h, Medium 24h, Low 48h.
df = df.withColumn(
    "sla_hours",
    F.when(F.col("priority") == "Critical", 4)
     .when(F.col("priority") == "High", 8)
     .when(F.col("priority") == "Medium", 24)
     .otherwise(48)
)
df = df.withColumn(
    "sla_status",
    F.when(F.col("resolution_hours").isNull(), "OPEN")
     .when(F.col("resolution_hours") > F.col("sla_hours"), "BREACHED")
     .otherwise("MET")
)
print("========== SLA status ==========")
df.select("ticket_id", "priority", "resolution_hours", "sla_hours", "sla_status") \
  .show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : agent performance - avg resolution + breach count
# ----------------------------------------------------------------------------
print("========== agent performance ==========")
df.groupBy("assigned_agent").agg(
    F.count("*").alias("total_tickets"),
    F.round(F.avg("resolution_hours"), 1).alias("avg_hours"),
    F.sum(F.when(F.col("sla_status") == "BREACHED", 1).otherwise(0)).alias("breaches"),
    F.sum(F.when(F.col("sla_status") == "OPEN", 1).otherwise(0)).alias("open_tickets"),
).orderBy(F.col("avg_hours").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : busiest day + tickets by channel and priority
# ----------------------------------------------------------------------------
print("========== tickets per day ==========")
df.groupBy(F.to_date("created_ts").alias("day")).count().orderBy("day").show()
print("========== channel x priority ==========")
df.groupBy("channel").pivot("priority").count().show()

spark.stop()
