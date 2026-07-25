# ============================================================================
# 36 - DATE FUNCTIONS MASTERCLASS  (mirrors your spark-date-functions doc)
# Dataset : D:/bigdata/drivers/empmysql.csv (hiredate in mixed formats)
# Topic   : to_date(multi-format via coalesce), date_add / date_sub,
#           date_format, current_date / current_timestamp + timeZone,
#           datediff / months_between / (date - date), year/quarter/month...,
#           dayofweek/dayofmonth/dayofyear, last_day / next_day, date_trunc,
#           "last Friday of month", fillna on dates
#
# RULE : Spark understands dates only in yyyy-MM-dd. Any other format is just
#        a STRING until you convert it with to_date(col, "its-own-format").
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, coalesce, to_date, date_add, date_sub, date_format,
    current_date, current_timestamp, datediff, months_between,
    year, quarter, month, hour, minute, second,
    dayofweek, dayofmonth, dayofyear, last_day, next_day, date_trunc, expr
)

spark = SparkSession.builder.appName("date_masterclass").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# set session timezone (as in your doc) so current_date/timestamp follow it
spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

df = spark.read.csv("D:/bigdata/drivers/empmysql.csv", header=True, inferSchema=True)
print("========== RAW ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : to_date - handle MANY formats in one column (coalesce trick)
# ----------------------------------------------------------------------------
# hiredate examples: 17-Jul-2026, 2-Apr-2024 ... all are "d-MMM-yyyy" style.
# coalesce keeps the FIRST format that parses successfully (returns non-null).
possible_formats = ["dd-MMM-yyyy", "d-MMM-yyyy", "dd-MM-yyyy", "d-M-yyyy", "yyyy-MM-dd"]

def dateto(c, formats=possible_formats):
    # try every format, keep the first that works
    return coalesce(*[to_date(c, f) for f in formats])

df = df.withColumn("hiredate", dateto(col("hiredate")))
print("========== hiredate parsed to real date ==========")
df.select("empno", "ename", "hiredate").show(5)


# ----------------------------------------------------------------------------
# STEP 2 : date_add / date_sub  (probation 100 days after joining)
# ----------------------------------------------------------------------------
df2 = (df
    .withColumn("probation_upto",  date_add(col("hiredate"), 100))
    .withColumn("100_days_before", date_add(col("hiredate"), -100))   # negative works
    .withColumn("before100",       date_sub(col("hiredate"), 100)))   # same result
print("========== date_add / date_sub ==========")
df2.select("ename", "hiredate", "probation_upto", "before100").show(5)


# ----------------------------------------------------------------------------
# STEP 3 : date_format - print date in YOUR own layout
# ----------------------------------------------------------------------------
# EEEE=Monday, EEE=Mon, MMMM=January, MMM=Jan
df3 = (df
    .withColumn("fmt_slash",  date_format(col("hiredate"), "dd/MMM/yyyy"))
    .withColumn("fmt_month",  date_format(col("hiredate"), "MMM/dd/yyyy"))
    .withColumn("weekday",    date_format(col("hiredate"), "EEEE"))
    .withColumn("full",       date_format(col("hiredate"), "yyyy-MMM-dd-EEEE")))
print("========== date_format layouts ==========")
df3.select("ename", "hiredate", "fmt_slash", "weekday", "full").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : current_date / current_timestamp + differences
# ----------------------------------------------------------------------------
df4 = (df
    .withColumn("today", current_date())
    .withColumn("ts",    current_timestamp())
    .withColumn("dtdiff_days",  datediff(col("today"), col("hiredate")))
    .withColumn("months_bet",   months_between(col("today"), col("hiredate")))
    .withColumn("interval",     col("today") - col("hiredate")))   # years months days
print("========== differences ==========")
df4.select("ename", "hiredate", "today", "dtdiff_days", "months_bet", "interval") \
   .show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : extract parts - year/quarter/month + hour/minute/second (on ts)
# ----------------------------------------------------------------------------
df5 = (df
    .withColumn("ts",  current_timestamp())
    .withColumn("yr",  year(col("hiredate")))
    .withColumn("qtr", quarter(col("hiredate")))
    .withColumn("mon", month(col("hiredate")))
    .withColumn("hr",  hour(col("ts")))
    .withColumn("min", minute(col("ts")))
    .withColumn("sec", second(col("ts"))))
print("========== date/time parts ==========")
df5.select("ename", "hiredate", "yr", "qtr", "mon", "hr", "min", "sec").show(5)


# ----------------------------------------------------------------------------
# STEP 6 : dayofweek / dayofmonth / dayofyear
# ----------------------------------------------------------------------------
# dayofweek: 1=Sunday ... 7=Saturday
df6 = (df
    .withColumn("dow", dayofweek(col("hiredate")))
    .withColumn("dom", dayofmonth(col("hiredate")))
    .withColumn("doy", dayofyear(col("hiredate"))))
print("========== day of week / month / year ==========")
df6.select("ename", "hiredate", "dow", "dom", "doy").show(5)


# ----------------------------------------------------------------------------
# STEP 7 : last_day / next_day + fillna for null dates
# ----------------------------------------------------------------------------
# salary paid on month's last day; next_day gives the coming weekday.
df7 = (df
    .fillna({"hiredate": "2000-01-01"})           # replace null dates first
    .withColumn("month_last_day", last_day(col("hiredate")))
    .withColumn("next_sunday",    next_day(col("hiredate"), "sun")))
print("========== last_day / next_day ==========")
df7.select("ename", "hiredate", "month_last_day", "next_sunday").show(5)


# ----------------------------------------------------------------------------
# STEP 8 : date_trunc - chop a timestamp down to hour/day/week/month/year
# ----------------------------------------------------------------------------
df8 = (df
    .withColumn("tr_hour",  date_trunc("hour",  current_timestamp()))
    .withColumn("tr_day",   date_trunc("day",   current_timestamp()))
    .withColumn("tr_week",  date_trunc("week",  current_timestamp()))
    .withColumn("tr_month", date_trunc("month", current_timestamp()))
    .withColumn("tr_year",  date_trunc("year",  current_timestamp())))
print("========== date_trunc ==========")
df8.select("tr_hour", "tr_day", "tr_month", "tr_year").distinct().show(1, truncate=False)


# ----------------------------------------------------------------------------
# STEP 9 (ADVANCED) : LAST FRIDAY of the month (combine functions)
# ----------------------------------------------------------------------------
# last_day -> go back 7 days -> next Friday from there = last Friday of month.
df9 = df.withColumn(
    "last_friday",
    next_day(date_add(last_day(col("hiredate")), -7), "Friday")
)
print("========== last Friday of hire month ==========")
df9.select("ename", "hiredate", "last_friday").show(5)


# ----------------------------------------------------------------------------
# STEP 10 (ADVANCED) : last WORKING day of month (skip Sat/Sun) via SQL expr
# ----------------------------------------------------------------------------
df10 = df.withColumn("last_working_day", expr("""
    CASE WHEN dayofweek(last_day(hiredate)) = 1 THEN date_add(last_day(hiredate), -2)
         WHEN dayofweek(last_day(hiredate)) = 7 THEN date_add(last_day(hiredate), -1)
         ELSE last_day(hiredate) END
"""))
print("========== last working day of month ==========")
df10.select("ename", "hiredate", "last_working_day").show(5)

spark.stop()
