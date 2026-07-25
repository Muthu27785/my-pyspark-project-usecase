# ============================================================================
# 38 - regexp_replace MASTERCLASS  (mirrors your dataframe-functions doc)
# Datasets: D:/bigdata/drivers/us-500.csv       (phones, emails)
#           D:/bigdata/drivers/indian_dataset.csv (aadhaar, email masking)
# Topic   : remove single char, remove many chars, NEGATED char classes,
#           Aadhaar mask (3 ways), email mask (split + repeat)
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, regexp_replace, concat, concat_ws, lit, substring, split, expr, length
)

spark = SparkSession.builder.appName("regexp_replace").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/us-500.csv", header=True, inferSchema=True)
df = df.drop("company_name", "address", "county", "web")
print("========== RAW ==========")
df.show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : remove ONE character - strip "-" from phone numbers
# ----------------------------------------------------------------------------
ndf = (df
    .withColumn("phone1", regexp_replace(col("phone1"), "-", ""))
    .withColumn("phone2", regexp_replace(col("phone2"), "-", "")))
print("========== dashes removed ==========")
ndf.select("first_name", "phone1", "phone2").show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 2 : remove MANY characters at once - [.@_] from email
# ----------------------------------------------------------------------------
# a character class [.@_] means "any of . or @ or _".
ndf2 = df.withColumn("email_clean", regexp_replace(col("email"), "[.@_]", ""))
print("========== special chars removed from email ==========")
ndf2.select("email", "email_clean").show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : NEGATED classes - keep some, replace the rest
# ----------------------------------------------------------------------------
# [^0-5] = anything NOT 0-5  -> replace with *
# [5-9]  = digits 5-9        -> replace with _
# [^a-zA-Z0-9] = non-alnum   -> remove
ndf3 = (df
    .withColumn("phone1_mask", regexp_replace(col("phone1"), "[^0-5]", "*"))
    .withColumn("phone2_mask", regexp_replace(col("phone2"), "[5-9]", "_"))
    .withColumn("email_alnum", regexp_replace(col("email"), "[^a-zA-Z0-9]", "")))
print("========== negated-class masking ==========")
ndf3.select("phone1", "phone1_mask", "phone2", "phone2_mask", "email_alnum") \
    .show(5, truncate=False)


# ============================================================================
# PART B : Aadhaar + email masking on indian_dataset.csv
# ============================================================================
ind = spark.read.csv("D:/bigdata/drivers/indian_dataset.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# STEP 4 : Aadhaar mask - show only last 4 digits (three ways)
# ----------------------------------------------------------------------------
ind = (ind
    # way 1: replace the first 10 chars (digits/spaces/dashes) with a mask
    .withColumn("aadhar_way1", regexp_replace(col("aadhar"), "^[0-9-]{9}", "XXXX-XXXX-"))
    # way 2: strip separators, then keep last 4 behind 12 stars
    .withColumn("aadhar_stripped", regexp_replace(col("aadhar"), "[- ]", ""))
    .withColumn("aadhar_way2",
                concat(lit("*" * 8), substring(col("aadhar_stripped").cast("string"), -4, 4))))
print("========== Aadhaar masked ==========")
ind.select("aadhar", "aadhar_way1", "aadhar_way2").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : email mask - keep first 2 chars of the user, star the rest
# ----------------------------------------------------------------------------
ind = (ind
    .withColumn("user",   split(col("email"), "@").getItem(0))
    .withColumn("domain", concat(lit("@"), split(col("email"), "@").getItem(1)))
    .withColumn("stars",  expr("repeat('*', greatest(length(user) - 2, 0))"))
    .withColumn("email_masked",
                concat_ws("", substring(col("user"), 1, 2), col("stars"), col("domain"))))
print("========== email masked ==========")
ind.select("email", "email_masked").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 6 : final safe view (drop helper columns)
# ----------------------------------------------------------------------------
safe = ind.select("name", "aadhar_way2", "email_masked")
print("========== safe-to-share ==========")
safe.show(5, truncate=False)

spark.stop()
