# ============================================================================
# 13 - WINDOW ANALYTICS on TIME SERIES : lag, lead, moving average
# Dataset : D:/bigdata/drivers/coforge_6months.csv
#           (Date, Open, High, Low, Close, Adj_Close, Volume)
# Topic   : daily return, 7-day moving average, running max, drawdown
#
# TIME SERIES = rows ordered by date. Window functions shine here.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("stock_window").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/coforge_6months.csv", header=True, inferSchema=True)
df = df.withColumn("Date", F.to_date("Date", "yyyy-MM-dd"))
# round the messy long decimals so output is readable
df = df.withColumn("Close", F.round("Close", 2))
print("========== DATA ==========")
df.select("Date", "Close", "Volume").show(5, truncate=False)


# base window : whole table ordered by date
w_order = Window.orderBy("Date")


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : yesterday's close (LAG) and tomorrow's close (LEAD)
# ----------------------------------------------------------------------------
df = df.withColumn("prev_close", F.round(F.lag("Close", 1).over(w_order), 2))
df = df.withColumn("next_close", F.round(F.lead("Close", 1).over(w_order), 2))
print("========== lag / lead ==========")
df.select("Date", "Close", "prev_close", "next_close").show(6, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : daily return % = (today - yesterday)/yesterday * 100
# ----------------------------------------------------------------------------
df = df.withColumn(
    "daily_return_pct",
    F.round((F.col("Close") - F.col("prev_close")) / F.col("prev_close") * 100, 2)
)
print("========== daily return % ==========")
df.select("Date", "Close", "prev_close", "daily_return_pct").show(6, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : 7-day MOVING AVERAGE of close price
# ----------------------------------------------------------------------------
# rowsBetween(-6, 0) = current row plus 6 previous rows = 7 day window.
w_7 = Window.orderBy("Date").rowsBetween(-6, 0)
df = df.withColumn("ma_7", F.round(F.avg("Close").over(w_7), 2))
print("========== 7-day moving average ==========")
df.select("Date", "Close", "ma_7").show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : 7-day average VOLUME + volume spike flag
# ----------------------------------------------------------------------------
df = df.withColumn("vol_ma7", F.round(F.avg("Volume").over(w_7), 0))
df = df.withColumn(
    "volume_spike",
    F.when(F.col("Volume") > 2 * F.col("vol_ma7"), "SPIKE").otherwise("normal")
)
print("========== volume spikes ==========")
df.filter(F.col("volume_spike") == "SPIKE") \
  .select("Date", "Volume", "vol_ma7").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : running MAX close so far + drawdown from the peak
# ----------------------------------------------------------------------------
# running max = highest close from start until this day.
# drawdown % = how far below the peak we are right now.
w_run = Window.orderBy("Date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
df = df.withColumn("peak_so_far", F.round(F.max("Close").over(w_run), 2))
df = df.withColumn(
    "drawdown_pct",
    F.round((F.col("Close") - F.col("peak_so_far")) / F.col("peak_so_far") * 100, 2)
)
print("========== drawdown from peak ==========")
df.select("Date", "Close", "peak_so_far", "drawdown_pct") \
  .orderBy("drawdown_pct").show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : best and worst single-day return
# ----------------------------------------------------------------------------
print("========== best up day ==========")
df.orderBy(F.col("daily_return_pct").desc()).select("Date", "daily_return_pct").show(3)
print("========== worst down day ==========")
df.orderBy(F.col("daily_return_pct").asc()).select("Date", "daily_return_pct").show(3)

spark.stop()
