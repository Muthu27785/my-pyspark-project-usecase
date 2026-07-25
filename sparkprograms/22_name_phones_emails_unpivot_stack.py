# ============================================================================
# 22 - UNPIVOT (wide -> long) with stack() + array + explode
# Dataset : D:/bigdata/drivers/name-phones-emails.csv
#           name + MANY phone columns + MANY email columns
#           (phone1, phone2, cellphone, homephones, landline,
#            email, personalemail, officialemail, mails)
# Topic   : stack(), array()+explode(), regexp digit clean, count per person
#
# GOAL : one person has several phones/emails spread across columns.
#        Turn them into ONE tidy long table: (name, type, value).
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("contacts_unpivot").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/name-phones-emails.csv", header=True, inferSchema=True)
print("========== WIDE DATA ==========")
df.show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : UNPIVOT phones using stack()
# ----------------------------------------------------------------------------
# stack(N, 'label1', col1, 'label2', col2, ...) makes N rows out of one row.
phones = df.selectExpr(
    "name",
    """stack(5,
        'phone1',     phone1,
        'phone2',     phone2,
        'cellphone',  cellphone,
        'homephones', homephones,
        'landline',   landline
    ) as (phone_type, phone_value)"""
)
print("========== phones long ==========")
phones.show(12, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : UNPIVOT emails using array() + explode (other way)
# ----------------------------------------------------------------------------
# Put the email columns into an array, then explode to rows.
emails = df.select(
    "name",
    F.explode(F.array(
        F.col("email"), F.col("personalemail"),
        F.col("officialemail"), F.col("mails")
    )).alias("email_value")
)
print("========== emails long ==========")
emails.show(12, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (EASY) : count how many phones / emails each person has
# ----------------------------------------------------------------------------
print("========== phone count per person ==========")
phones.groupBy("name").agg(F.count("*").alias("num_phones")).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : clean phone to digits only, keep last 10
# ----------------------------------------------------------------------------
phones_clean = phones.withColumn(
    "digits", F.regexp_replace("phone_value", "[^0-9]", "")
).withColumn("phone_10", F.substring("digits", -10, 10))
print("========== cleaned phones ==========")
phones_clean.select("name", "phone_type", "phone_value", "phone_10").show(12, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : email domain popularity
# ----------------------------------------------------------------------------
emails_dom = emails.withColumn("domain", F.split("email_value", "@").getItem(1))
print("========== email domains ==========")
emails_dom.groupBy("domain").count().orderBy(F.col("count").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : ONE tidy contact table combining phones + emails
# ----------------------------------------------------------------------------
# Give both the same shape (name, contact_type, contact_value) then union.
p_std = phones.select("name",
                      F.lit("PHONE").alias("contact_type"),
                      F.col("phone_value").alias("contact_value"))
e_std = emails.select("name",
                      F.lit("EMAIL").alias("contact_type"),
                      F.col("email_value").alias("contact_value"))
contacts = p_std.unionByName(e_std).filter(F.col("contact_value").isNotNull())
print("========== unified contacts ==========")
contacts.orderBy("name", "contact_type").show(20, truncate=False)

spark.stop()
