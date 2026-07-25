# ============================================================================
# 11 - STRING and REGEX functions + data MASKING (PII)
# Dataset : D:/bigdata/drivers/indian_dataset.csv
#           (name, age, city, email, phone, aadhar, dob)
# Topic   : upper/lower/initcap, substring, split, regexp_extract, masking
#
# Aadhaar / phone / email are SENSITIVE. A common task is to MASK them.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("string_funcs").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/indian_dataset.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : case functions and string length
# ----------------------------------------------------------------------------
df1 = (df
    .withColumn("name_upper",  F.upper("name"))
    .withColumn("name_lower",  F.lower("name"))
    .withColumn("name_proper", F.initcap("name"))     # First Letter Caps
    .withColumn("name_len",    F.length("name")))
print("========== case + length ==========")
df1.select("name", "name_upper", "name_lower", "name_len").show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : split full name into first name + last name
# ----------------------------------------------------------------------------
df2 = (df
    .withColumn("first_name", F.split("name", " ").getItem(0))
    .withColumn("last_name",  F.element_at(F.split("name", " "), -1)))
print("========== first / last name ==========")
df2.select("name", "first_name", "last_name").show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : extract the email DOMAIN using split and regex
# ----------------------------------------------------------------------------
# Method A : split on '@' and take part 2.
# Method B : regexp_extract with a capture group.
df3 = (df
    .withColumn("domain_split", F.split("email", "@").getItem(1))
    .withColumn("domain_regex", F.regexp_extract("email", "@(.+)$", 1)))
print("========== email domain ==========")
df3.select("email", "domain_split", "domain_regex").show(5, truncate=False)
print("========== users per email provider ==========")
df3.groupBy("domain_split").count().orderBy(F.col("count").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : clean phone -> keep only last 10 digits
# ----------------------------------------------------------------------------
# regexp_replace removes everything that is NOT a digit, then take last 10.
df4 = df.withColumn("digits", F.regexp_replace("phone", "[^0-9]", ""))
df4 = df4.withColumn("phone_10", F.substring("digits", -10, 10))
print("========== cleaned phone ==========")
df4.select("phone", "phone_10").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : MASK aadhaar and email (privacy)
# ----------------------------------------------------------------------------
# Aadhaar 9015-4536-7071 -> XXXX-XXXX-7071 (show only last 4).
# Email keep first 2 chars of the user part, mask the rest before @.
df5 = (df
    .withColumn("aadhar_masked",
                F.concat(F.lit("XXXX-XXXX-"), F.substring("aadhar", -4, 4)))
    .withColumn("email_masked",
                F.concat(F.substring("email", 1, 2),
                         F.lit("****@"),
                         F.split("email", "@").getItem(1))))
print("========== masked PII ==========")
df5.select("name", "aadhar_masked", "email_masked").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : parse dob (dd-MM-yyyy) + bucket people by age group
# ----------------------------------------------------------------------------
df6 = df.withColumn("dob_date", F.to_date("dob", "dd-MM-yyyy"))
df6 = df6.withColumn(
    "age_group",
    F.when(F.col("age") < 18, "Minor")
     .when(F.col("age") < 40, "Adult")
     .when(F.col("age") < 60, "Middle-aged")
     .otherwise("Senior")
)
print("========== age groups ==========")
df6.groupBy("age_group").count().orderBy("age_group").show()

spark.stop()
