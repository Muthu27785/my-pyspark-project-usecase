# ============================================================================
# 18 - READING a NON-comma file (pipe |) + filtering + date age
# Dataset : D:/bigdata/drivers/customer_kyc_activity.csv  (delimiter = '|')
#           cust_id|name|dob|last_login|account_type|city|kyc_status|
#           credit_score|annual_income
# Topic   : option("sep","|"), filter, date age, credit bucket, inactive users
#
# LESSON : not every "csv" uses commas. Tell spark the real separator.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("kyc_pipe").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---- read with a PIPE separator --------------------------------------------
df = spark.read.option("header", True).option("sep", "|").option("inferSchema", True) \
              .csv("D:/bigdata/drivers/customer_kyc_activity.csv")
print("========== DATA ==========")
df.show(5, truncate=False)
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : parse dob and last_login into real dates
# ----------------------------------------------------------------------------
df = df.withColumn("dob", F.to_date("dob", "yyyy-MM-dd")) \
       .withColumn("last_login", F.to_date("last_login", "yyyy-MM-dd"))


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : how many customers per kyc_status
# ----------------------------------------------------------------------------
print("========== KYC status count ==========")
df.groupBy("kyc_status").count().orderBy(F.col("count").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : customers whose KYC is Expired or Pending (need action)
# ----------------------------------------------------------------------------
print("========== KYC action needed ==========")
df.filter(F.col("kyc_status").isin("Expired", "Pending")) \
  .select("cust_id", "name", "kyc_status", "city").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : age of customer + credit score band
# ----------------------------------------------------------------------------
df = df.withColumn("age", F.floor(F.months_between(F.current_date(), F.col("dob")) / 12))
df = df.withColumn(
    "credit_band",
    F.when(F.col("credit_score") >= 750, "EXCELLENT")
     .when(F.col("credit_score") >= 700, "GOOD")
     .when(F.col("credit_score") >= 650, "FAIR")
     .otherwise("POOR")
)
print("========== age + credit band ==========")
df.select("name", "age", "credit_score", "credit_band").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : days since last login + inactive flag (>365 days)
# ----------------------------------------------------------------------------
df = df.withColumn("days_since_login", F.datediff(F.current_date(), F.col("last_login")))
df = df.withColumn(
    "activity",
    F.when(F.col("days_since_login") > 365, "INACTIVE").otherwise("ACTIVE")
)
print("========== login activity ==========")
df.select("name", "last_login", "days_since_login", "activity") \
  .orderBy(F.col("days_since_login").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : income + credit summary per account_type and city
# ----------------------------------------------------------------------------
print("========== account type summary ==========")
df.groupBy("account_type").agg(
    F.count("*").alias("customers"),
    F.round(F.avg("credit_score"), 0).alias("avg_credit"),
    F.round(F.avg("annual_income"), 0).alias("avg_income"),
    F.max("annual_income").alias("max_income"),
).orderBy(F.col("avg_income").desc()).show()

print("========== verified premium customers per city ==========")
df.filter((F.col("account_type") == "Premium") & (F.col("kyc_status") == "Verified")) \
  .groupBy("city").count().orderBy(F.col("count").desc()).show()

spark.stop()
