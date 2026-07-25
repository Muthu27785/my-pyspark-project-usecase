# ============================================================================
# 31 - Reading a ".dat" file with a "::" delimiter + CODE -> LABEL mapping
# Dataset : D:/bigdata/drivers/users.dat  (MovieLens users)
#           format: UserID::Gender::Age::Occupation::Zip   (NO header)
# Topic   : split on "::", schema by position, create_map lookup, UDF mapping,
#           groupBy demographics
#
# "::" is not a normal CSV separator, so we read raw text and split ourselves.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from itertools import chain

spark = SparkSession.builder.appName("users_dat").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---- read raw lines, then split on the literal "::" -------------------------
raw = spark.read.text("D:/bigdata/drivers/users.dat")
parts = F.split(raw["value"], "::")
df = raw.select(
    parts.getItem(0).cast("int").alias("user_id"),
    parts.getItem(1).alias("gender"),
    parts.getItem(2).cast("int").alias("age_code"),
    parts.getItem(3).cast("int").alias("occ_code"),
    parts.getItem(4).alias("zip"),
)
print("========== PARSED ==========")
df.show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : count users by gender
# ----------------------------------------------------------------------------
print("========== gender split ==========")
df.groupBy("gender").count().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : map the AGE CODE to a readable range (create_map)
# ----------------------------------------------------------------------------
# MovieLens age codes -> labels. create_map turns a python dict into a
# column lookup that runs natively (faster than a UDF).
age_labels = {1: "Under 18", 18: "18-24", 25: "25-34", 35: "35-44",
              45: "45-49", 50: "50-55", 56: "56+"}
age_map = F.create_map([F.lit(x) for x in chain(*age_labels.items())])
df = df.withColumn("age_group", age_map[F.col("age_code")])
print("========== age groups ==========")
df.groupBy("age_group").count().orderBy(F.col("count").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : map OCCUPATION CODE using a python UDF
# ----------------------------------------------------------------------------
occupations = {
    0: "other", 1: "academic", 2: "artist", 3: "clerical", 4: "student",
    5: "customer service", 6: "doctor", 7: "executive", 8: "farmer",
    9: "homemaker", 10: "K-12 student", 11: "lawyer", 12: "programmer",
    13: "retired", 14: "sales", 15: "scientist", 16: "self-employed",
    17: "engineer", 18: "tradesman", 19: "unemployed", 20: "writer",
}

@F.udf(returnType=StringType())
def occ_label(code):
    return occupations.get(code, "unknown")

df = df.withColumn("occupation", occ_label(F.col("occ_code")))
print("========== top occupations ==========")
df.groupBy("occupation").count().orderBy(F.col("count").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : derive the state-ish zip prefix (first 3 digits)
# ----------------------------------------------------------------------------
df = df.withColumn("zip3", F.substring("zip", 1, 3))
print("========== users per zip prefix ==========")
df.groupBy("zip3").count().orderBy(F.col("count").desc()).show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : cross-tab gender vs age_group
# ----------------------------------------------------------------------------
print("========== gender x age group ==========")
df.groupBy("age_group").pivot("gender").count().na.fill(0).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : occupation demographics via spark.sql
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("users")
print("========== occupation demographics (SQL) ==========")
spark.sql("""
    SELECT occupation,
           COUNT(*)                                            AS users,
           SUM(CASE WHEN gender='M' THEN 1 ELSE 0 END)         AS males,
           SUM(CASE WHEN gender='F' THEN 1 ELSE 0 END)         AS females
    FROM users
    GROUP BY occupation
    ORDER BY users DESC
    LIMIT 10
""").show(truncate=False)

spark.stop()
