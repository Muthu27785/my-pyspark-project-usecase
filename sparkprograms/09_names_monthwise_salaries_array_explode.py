# ============================================================================
# 09 - ARRAY / COLLECTION functions + EXPLODE
# Dataset : D:/bigdata/drivers/names_monthwise_salaries.csv
#           name, monthwisesal = a STRING that looks like "[1000, 2000, ...]"
# Topic   : string -> array, explode, posexplode, array aggregate functions
#
# GOAL : the salary column is 12 monthly salaries packed into one text cell.
#        Turn it into a real array, then into 12 separate rows.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType

spark = SparkSession.builder.appName("salary_arrays").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/names_monthwise_salaries.csv",
                    header=True, inferSchema=True)
print("========== RAW (salary is a text array) ==========")
df.show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : turn the "[..]" text into a real ARRAY<INT>
# ----------------------------------------------------------------------------
# Step a : remove the [ and ] brackets using regexp_replace
# Step b : split on comma -> gives array of strings
# Step c : cast each element to int using the cast on ArrayType
clean = F.regexp_replace(F.col("monthwisesal"), r"[\[\]]", "")   # drop brackets
arr_str = F.split(clean, ",\\s*")                                # array<string>
df = df.withColumn("sal_array", arr_str.cast(ArrayType(IntegerType())))
print("========== real array column ==========")
df.select("name", "sal_array").show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : array helper functions - size, first, last, slice
# ----------------------------------------------------------------------------
df_info = (df
    .withColumn("months",       F.size("sal_array"))                 # how many
    .withColumn("jan_salary",   F.col("sal_array")[0])               # index access
    .withColumn("dec_salary",   F.element_at("sal_array", -1))       # last element
    .withColumn("q1_salaries",  F.slice("sal_array", 1, 3)))         # first 3 months
print("========== array info ==========")
df_info.select("name", "months", "jan_salary", "dec_salary", "q1_salaries") \
       .show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : aggregate the array WITHOUT exploding
# ----------------------------------------------------------------------------
# aggregate(array, start, merge) sums every element. array_max / array_min too.
df_agg = (df
    .withColumn("yearly_total", F.aggregate("sal_array", F.lit(0),
                                            lambda acc, x: acc + x))
    .withColumn("max_month",  F.array_max("sal_array"))
    .withColumn("min_month",  F.array_min("sal_array"))
    .withColumn("avg_month",  F.round(
        F.aggregate("sal_array", F.lit(0), lambda a, x: a + x) / F.size("sal_array"), 0)))
print("========== yearly totals from array ==========")
df_agg.select("name", "yearly_total", "max_month", "min_month", "avg_month") \
      .orderBy(F.col("yearly_total").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : EXPLODE -> one row per month
# ----------------------------------------------------------------------------
# posexplode also gives the position (0..11) which we map to a month number.
long_df = df.select("name",
                    F.posexplode("sal_array").alias("month_index", "salary"))
long_df = long_df.withColumn("month_no", F.col("month_index") + 1)
print("========== exploded (long) ==========")
long_df.show(15)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : from the long table, find best paying month per person
# ----------------------------------------------------------------------------
from pyspark.sql.window import Window
w = Window.partitionBy("name").orderBy(F.col("salary").desc())
best = long_df.withColumn("rn", F.row_number().over(w)) \
              .filter(F.col("rn") == 1) \
              .select("name", "month_no", "salary")
print("========== best paying month per person ==========")
best.orderBy("name").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : average salary per MONTH across all people
# ----------------------------------------------------------------------------
print("========== company avg salary by month ==========")
long_df.groupBy("month_no").agg(F.round(F.avg("salary"), 0).alias("avg_salary")) \
       .orderBy("month_no").show()

spark.stop()
