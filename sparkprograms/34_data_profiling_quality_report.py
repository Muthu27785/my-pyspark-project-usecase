# ============================================================================
# 34 - REUSABLE DATA PROFILING / QUALITY REPORT (professional patterns)
# Datasets: any csv - here we use asl.csv, nullsdata.txt, indian_employees.csv
# Topic   : LIST COMPREHENSIONS over df.columns for null / blank / distinct
#           counts, dtype-aware stats, duplicate detection, single-pass metrics
#
# This is the "profile ANY table in a few lines" toolkit your students will
# reuse on every project. Everything is driven by df.columns - zero hardcoding.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("data_profiling").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# EXAMPLE 1 : nullsdata.txt (tiny, easy to see the results)
# ============================================================================
df = spark.read.csv("D:/bigdata/drivers/nullsdata.txt", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : NULL count for EVERY column in one shot
# ----------------------------------------------------------------------------
# The * unpacks the list of expressions into select().
print("========== null count per column ==========")
df.select(*[
    F.count(F.when(F.col(c).isNull(), c)).alias(f"{c}_nulls") for c in df.columns
]).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : NULL + BLANK/whitespace count per column
# ----------------------------------------------------------------------------
# Blank text ("" or spaces) is missing data too, but is NOT null.
print("========== null + blank count ==========")
df.select(*[
    F.count(F.when(
        F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), c
    )).alias(f"{c}_missing") for c in df.columns
]).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : distinct value count + fill rate percentage
# ----------------------------------------------------------------------------
total = df.count()
print("total rows =", total)
print("========== distinct values per column ==========")
df.select(*[F.countDistinct(F.col(c)).alias(f"{c}_distinct") for c in df.columns]).show()

print("========== fill rate % per column ==========")
df.select(*[
    F.round(F.count(F.col(c)) / F.lit(total) * 100, 1).alias(f"{c}_fill_pct")
    for c in df.columns
]).show()


# ============================================================================
# EXAMPLE 2 : numeric summary on indian_employees.csv
# ============================================================================
emp = spark.read.csv("D:/bigdata/drivers/indian_employees.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : min / max / avg for ONLY the numeric columns
# ----------------------------------------------------------------------------
# Pick numeric columns from the schema automatically.
numeric_cols = [f.name for f in emp.schema.fields
                if f.dataType.typeName() in ("integer", "long", "double", "float")]
print("numeric columns:", numeric_cols)

exprs = []
for c in numeric_cols:
    exprs += [
        F.min(c).alias(f"{c}_min"),
        F.max(c).alias(f"{c}_max"),
        F.round(F.avg(c), 1).alias(f"{c}_avg"),
    ]
print("========== numeric summary ==========")
emp.select(*exprs).show(truncate=False)

# built-in shortcut: describe() gives count/mean/stddev/min/max
print("========== describe() shortcut ==========")
emp.select("age", "salary", "rating").describe().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : duplicate detection (full-row + key based)
# ----------------------------------------------------------------------------
print("========== full duplicate rows ==========")
dup_total = emp.count() - emp.dropDuplicates().count()
print("full duplicate rows =", dup_total)

print("========== duplicate emp_id (should be a primary key) ==========")
emp.groupBy("emp_id").count().filter(F.col("count") > 1).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : one tidy long profile table (column, nulls, distinct)
# ----------------------------------------------------------------------------
# Build a small python list of (col, null_count, distinct_count) then make a df.
profile_rows = []
for c in emp.columns:
    nulls = emp.filter(F.col(c).isNull()).count()
    distinct = emp.select(c).distinct().count()
    profile_rows.append((c, nulls, distinct))

profile_df = spark.createDataFrame(profile_rows, ["column_name", "null_count", "distinct_count"])
print("========== tidy profile table ==========")
profile_df.orderBy(F.col("null_count").desc()).show(truncate=False)

spark.stop()
