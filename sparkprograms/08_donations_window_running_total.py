# ============================================================================
# 08 - WINDOW : running total, lag/lead, cumulative sum, date cleaning
# Dataset : D:/bigdata/drivers/donations_new_tx.csv (name, dt, amount)
#           dt like 10-1-2021 (d-M-yyyy), has a blank row and stray name 'v'
# Topic   : to_date single-digit, running total, previous donation, growth
#
# RUNNING TOTAL = cumulative sum from the first row up to the current row,
#                 done with a window ordered by date.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("donations_window").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/donations_new_tx.csv", header=True, inferSchema=True)
print("========== RAW ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : clean blank rows and parse the date
# ----------------------------------------------------------------------------
# Pattern d-M-yyyy handles single digit day/month like 10-1-2021 and 20-9-2021.
df = df.na.drop(subset=["name", "dt", "amount"])
df = df.withColumn("don_date", F.to_date("dt", "d-M-yyyy"))
print("========== cleaned + parsed ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : total donated by each person
# ----------------------------------------------------------------------------
print("========== total per donor ==========")
df.groupBy("name").agg(F.sum("amount").alias("total_donated")) \
  .orderBy(F.col("total_donated").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : RUNNING TOTAL of donations per donor over time
# ----------------------------------------------------------------------------
# Window per donor, ordered by date, from start up to current row.
w_run = Window.partitionBy("name").orderBy("don_date") \
              .rowsBetween(Window.unboundedPreceding, Window.currentRow)

df = df.withColumn("running_total", F.sum("amount").over(w_run))
print("========== running total ==========")
df.select("name", "don_date", "amount", "running_total") \
  .orderBy("name", "don_date").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : previous donation amount (LAG) and difference
# ----------------------------------------------------------------------------
w_order = Window.partitionBy("name").orderBy("don_date")
df = df.withColumn("prev_amount", F.lag("amount", 1).over(w_order))
df = df.withColumn("change", F.col("amount") - F.col("prev_amount"))
print("========== lag + change ==========")
df.select("name", "don_date", "amount", "prev_amount", "change") \
  .orderBy("name", "don_date").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : donation NUMBER and days since previous donation
# ----------------------------------------------------------------------------
df = df.withColumn("donation_no", F.row_number().over(w_order))
df = df.withColumn("prev_date", F.lag("don_date", 1).over(w_order))
df = df.withColumn("days_gap", F.datediff(F.col("don_date"), F.col("prev_date")))
print("========== donation number + gap in days ==========")
df.select("name", "don_date", "donation_no", "days_gap") \
  .orderBy("name", "don_date").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : first & last donation, biggest single donation per donor
# ----------------------------------------------------------------------------
w_full = Window.partitionBy("name").orderBy("don_date") \
               .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
df = (df
      .withColumn("first_amount", F.first("amount").over(w_full))
      .withColumn("last_amount",  F.last("amount").over(w_full))
      .withColumn("max_amount",   F.max("amount").over(w_full)))
print("========== first / last / max per donor ==========")
df.select("name", "first_amount", "last_amount", "max_amount").dropDuplicates().show()

spark.stop()
