# ============================================================================
# 06 - DATE PARSING when the SAME column has MANY formats
# Dataset : D:/bigdata/drivers/datemultiformat.csv (emp table, hiredate messy)
#           hiredate examples: 17-12-1980, 20-Feb-1981, 22/Feb/1981,
#                              22/02/1981, 1981-May-1, 1981-06-21
# Topic   : to_date, coalesce of many patterns, date_format, cleaning junk row
#
# LESSON : to_date returns NULL when the pattern does not match.
#          So we TRY several patterns and keep the first that works (coalesce).
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("multi_date_parse").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/datemultiformat.csv", header=True, inferSchema=False)
print("========== RAW ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : drop the fully blank junk row at the end
# ----------------------------------------------------------------------------
df = df.na.drop(how="all")
# also skip rows where empno is null (defensive)
df = df.filter(F.col("empno").isNotNull())


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : try one format at a time
# ----------------------------------------------------------------------------
# Each to_date below understands ONE pattern only.
# Wrong pattern -> NULL, so we can chain them with coalesce.
d1 = F.to_date("hiredate", "dd-MM-yyyy")     # 17-12-1980
d2 = F.to_date("hiredate", "dd-MMM-yyyy")    # 20-Feb-1981
d3 = F.to_date("hiredate", "dd/MMM/yyyy")    # 22/Feb/1981
d4 = F.to_date("hiredate", "dd/MM/yyyy")     # 22/02/1981
d5 = F.to_date("hiredate", "yyyy-MMM-d")     # 1981-May-1
d6 = F.to_date("hiredate", "yyyy-MM-dd")     # 1981-06-21

# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : coalesce -> first non-null wins
# ----------------------------------------------------------------------------
df = df.withColumn("hire_dt", F.coalesce(d1, d2, d3, d4, d5, d6))
print("========== parsed dates ==========")
df.select("empno", "ename", "hiredate", "hire_dt").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : show which rows FAILED to parse (still null)
# ----------------------------------------------------------------------------
print("========== unparsed / missing dates ==========")
df.filter(F.col("hire_dt").isNull()).select("empno", "ename", "hiredate").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : reformat all dates to a single standard yyyy-MM-dd
#                       and pull out year / month name / day
# ----------------------------------------------------------------------------
df_final = (df
    .withColumn("standard_date", F.date_format("hire_dt", "yyyy-MM-dd"))
    .withColumn("hire_year",     F.year("hire_dt"))
    .withColumn("hire_month",    F.date_format("hire_dt", "MMMM"))   # full month name
    .withColumn("day_of_week",   F.date_format("hire_dt", "EEEE"))   # Monday..Sunday
)
print("========== standardised ==========")
df_final.select("empno", "ename", "standard_date", "hire_year", "hire_month", "day_of_week") \
        .show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : years of service (from hiredate until today)
# ----------------------------------------------------------------------------
df_service = df_final.withColumn(
    "years_service",
    F.round(F.datediff(F.current_date(), F.col("hire_dt")) / 365.25, 1)
)
print("========== years of service ==========")
df_service.select("empno", "ename", "standard_date", "years_service") \
          .orderBy(F.col("years_service").desc()).show(truncate=False)

spark.stop()
