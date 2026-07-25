# ============================================================================
# 07 - EPOCH / UNIX TIMESTAMP and AGE calculation
# Dataset : D:/bigdata/drivers/unixTimestampData_namedobcity.csv
#           (name, dob=unix seconds, country, birth_date_str)
# Topic   : from_unixtime, to_date, datediff, months_between, age, add_months
#
# UNIX TIME = number of seconds since 1970-01-01. Machines store dates this way.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("epoch_dates").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/unixTimestampData_namedobcity.csv",
                    header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : convert unix seconds to a readable timestamp
# ----------------------------------------------------------------------------
# from_unixtime gives a string; wrap in to_date/to_timestamp for a real type.
df = df.withColumn("dob_ts",   F.from_unixtime("dob"))            # string 'yyyy-MM-dd HH:mm:ss'
df = df.withColumn("dob_date", F.to_date(F.from_unixtime("dob"))) # proper date
print("========== epoch -> date ==========")
df.select("name", "dob", "dob_ts", "dob_date").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : the file also has birth_date_str - parse it too
# ----------------------------------------------------------------------------
df = df.withColumn("dob_from_str", F.to_date("birth_date_str", "yyyy-MM-dd"))
# check both methods agree
print("========== compare both date sources ==========")
df.select("name", "dob_date", "dob_from_str").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : calculate current AGE in years
# ----------------------------------------------------------------------------
# months_between / 12 gives a fractional age; floor it to whole years.
df = df.withColumn(
    "age_years",
    F.floor(F.months_between(F.current_date(), F.col("dob_date")) / 12)
)
print("========== age in years ==========")
df.select("name", "dob_date", "age_years").orderBy("age_years").show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : extract year, month, day, weekday of birth
# ----------------------------------------------------------------------------
df = (df
      .withColumn("birth_year",  F.year("dob_date"))
      .withColumn("birth_month", F.month("dob_date"))
      .withColumn("birth_day",   F.dayofmonth("dob_date"))
      .withColumn("birth_wday",  F.date_format("dob_date", "EEEE")))
print("========== date parts ==========")
df.select("name", "dob_date", "birth_year", "birth_month", "birth_day", "birth_wday") \
  .show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : how many people born per DECADE and per country
# ----------------------------------------------------------------------------
df = df.withColumn("decade", (F.floor(F.col("birth_year") / 10) * 10).cast("int"))
print("========== births per decade ==========")
df.groupBy("decade").count().orderBy("decade").show()
print("========== births per country ==========")
df.groupBy("country").count().orderBy(F.col("count").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : next birthday date + days until next birthday
# ----------------------------------------------------------------------------
# add_months by (age+1)*12 pushes the birth date forward to the next birthday.
df = df.withColumn(
    "next_birthday",
    F.add_months(F.col("dob_date"), (F.col("age_years") + 1) * 12)
)
df = df.withColumn("days_to_bday", F.datediff(F.col("next_birthday"), F.current_date()))
print("========== next birthday ==========")
df.select("name", "dob_date", "next_birthday", "days_to_bday") \
  .orderBy("days_to_bday").show(10, truncate=False)

spark.stop()
