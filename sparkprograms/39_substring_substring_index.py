# ============================================================================
# 39 - substring vs substring_index  (mirrors your dataframe-functions doc)
# Datasets: D:/bigdata/drivers/us-500.csv  (email column)
# Topic   : substring(col, start, len), substring_index(col, delim, count),
#           positive vs negative count, column-name cleaning with `import re`
#
# substring     -> works by CHARACTER POSITION (does not know the content).
# substring_index -> works by a DELIMITER (@, . etc) and a count.
# ============================================================================

import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring, substring_index

spark = SparkSession.builder.appName("substring_demo").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/us-500.csv", header=True, inferSchema=True)


# ----------------------------------------------------------------------------
# STEP 1 : clean column names with a python list comprehension + re
# ----------------------------------------------------------------------------
# keep only letters, lowercase - a very common first step.
cols = [re.sub(r"[^a-zA-Z]", "", c.lower()) for c in df.columns]
df = df.toDF(*cols).select("firstname", "lastname", "state", "email")
print("========== cleaned columns ==========")
df.show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 2 : substring - first 10 characters of email (by position)
# ----------------------------------------------------------------------------
ndf = df.withColumn("email10", substring(col("email"), 1, 10))
print("========== substring first 10 chars ==========")
ndf.select("email", "email10").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : substring_index with "@" - split username vs domain
# ----------------------------------------------------------------------------
# count = 1  -> everything BEFORE the 1st "@"  (username)
# count = -1 -> everything AFTER the last "@" (domain)
ndf = (ndf
    .withColumn("username",  substring_index(col("email"), "@", 1))
    .withColumn("domain",    substring_index(col("email"), "@", -1)))
print("========== username / domain ==========")
ndf.select("email", "username", "domain").show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : substring_index with "." - understand positive vs negative count
# ----------------------------------------------------------------------------
# +1 -> text before the 1st dot
# +2 -> text before the 2nd dot
# -1 -> text after  the last dot (the TLD: com/org/net)
# -2 -> text after  the 2nd-last dot
ndf = (ndf
    .withColumn("dot_plus1",  substring_index(col("email"), ".", 1))
    .withColumn("dot_plus2",  substring_index(col("email"), ".", 2))
    .withColumn("dot_minus1", substring_index(col("email"), ".", -1))
    .withColumn("dot_minus2", substring_index(col("email"), ".", -2)))
print("========== dot count directions ==========")
ndf.select("email", "dot_plus1", "dot_plus2", "dot_minus1", "dot_minus2") \
   .show(8, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : practical - pull the email provider name (gmail, yahoo, ...)
# ----------------------------------------------------------------------------
# domain = gmail.com -> provider = text before the dot of the domain.
ndf = ndf.withColumn("provider", substring_index(col("domain"), ".", 1))
print("========== users per provider ==========")
ndf.groupBy("provider").count().orderBy(col("count").desc()).show(10, truncate=False)

spark.stop()
