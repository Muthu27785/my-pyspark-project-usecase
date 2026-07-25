# ============================================================================
# 01 - DATA CLEANING with na.drop() and na.fill()
# Dataset : D:/bigdata/drivers/asl.csv   (columns: name, age, city)
# Topic   : Handling NULL / missing / duplicate rows
#
# WHY THIS FILE : Real files always have blanks, junk rows and duplicates.
#                 Before any analysis you must clean the data first.
#
# HOW TO RUN    : spark-submit 01_asl_data_cleaning_nafill_nadrop.py
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---- Step 1 : start a Spark session (entry point for everything) -----------
spark = SparkSession.builder.appName("asl_data_cleaning").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")   # hide the noisy INFO logs

# ---- Step 2 : read the csv --------------------------------------------------
# header=True  -> first line is column names
# inferSchema  -> let spark guess the data types (age becomes int)
df = spark.read.csv("D:/bigdata/drivers/asl.csv", header=True, inferSchema=True)

print("========== RAW DATA (dirty) ==========")
df.show(truncate=False)
print("Total raw rows =", df.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : See how many nulls are in each column
# ----------------------------------------------------------------------------
# For every column build a small expression: count rows where value is null.
print("========== NULL COUNT per column ==========")
null_counts = df.select(
    F.count(F.when(F.col("name").isNull(), 1)).alias("name_nulls"),
    F.count(F.when(F.col("age").isNull(), 1)).alias("age_nulls"),
    F.count(F.when(F.col("city").isNull(), 1)).alias("city_nulls"),
)
null_counts.show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : Drop rows where ALL columns are null (fully empty rows)
# ----------------------------------------------------------------------------
# how="all"  -> drop only if every column is null
df_no_empty = df.na.drop(how="all")
print("========== after dropping fully empty rows ==========")
df_no_empty.show(truncate=False)
print("rows now =", df_no_empty.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : Drop rows where ANY important column is null
# ----------------------------------------------------------------------------
# how="any" (default) with subset -> if name OR city is null, drop that row
df_named = df.na.drop(how="any", subset=["name", "city"])
print("========== rows having both name and city ==========")
df_named.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : Fill missing values instead of dropping
# ----------------------------------------------------------------------------
# Different default for each column type.
# Numbers and strings are filled separately (spark matches by type).
df_filled = df.na.fill({"name": "UNKNOWN", "city": "NA", "age": 0})
print("========== after na.fill (defaults) ==========")
df_filled.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : Fill age with the AVERAGE age (imputation)
# ----------------------------------------------------------------------------
# Step a : compute average age (ignores nulls automatically)
avg_row = df.select(F.avg("age").alias("avg_age")).first()
avg_age = int(avg_row["avg_age"])
print("average age used for filling =", avg_age)

# Step b : fill only the age column with that number
df_avg_filled = df.na.fill({"age": avg_age})
print("========== age filled with average ==========")
df_avg_filled.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : Remove duplicate people (same name + city)
# ----------------------------------------------------------------------------
# First clean, then drop duplicates on chosen columns.
df_clean = df.na.drop(subset=["name", "city"])
df_dedup = df_clean.dropDuplicates(["name", "city"])
print("========== unique name+city rows ==========")
df_dedup.orderBy("name").show(truncate=False)
print("unique rows =", df_dedup.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : Full cleaning pipeline + trim spaces + save output
# ----------------------------------------------------------------------------
final = (
    df.na.drop(how="all")                       # remove empty rows
      .withColumn("name", F.trim(F.col("name")))  # remove stray spaces
      .withColumn("city", F.trim(F.col("city")))
      .na.fill({"name": "UNKNOWN", "city": "NA"}) # fill remaining text nulls
      .na.fill({"age": avg_age})                  # fill age with average
      .dropDuplicates(["name", "city"])           # remove duplicates
)
print("========== FINAL CLEAN DATA ==========")
final.show(truncate=False)

# write result to a folder (coalesce(1) = single output file)
final.coalesce(1).write.mode("overwrite").option("header", True).csv(
    "D:/bigdata/pysparkcode/output/asl_clean"
)
print("saved clean data to output/asl_clean")

spark.stop()
