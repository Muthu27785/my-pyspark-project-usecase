# ============================================================================
# 29 - MULTILINE JSON array + handling a BAD/INCOMPLETE record
# Dataset : D:/bigdata/drivers/json_multiline.json
#           a pretty-printed JSON array [ {id,name,age,department}, ... ]
#           NOTE: one record is broken -> { "id":2 } (no name/age/dept)
# Topic   : multiLine read, null handling, dedup, window dense_rank
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("multiline_json").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# multiLine=True is REQUIRED when the JSON is spread over many lines / is an array
df = spark.read.option("multiLine", True).json("D:/bigdata/drivers/json_multiline.json")
print("========== DATA ==========")
df.show(5, truncate=False)
print("total rows =", df.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : professional null count across every column
# ----------------------------------------------------------------------------
print("========== nulls per column ==========")
df.select(*[
    F.count(F.when(F.col(c).isNull(), c)).alias(f"{c}_nulls") for c in df.columns
]).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : find and drop the broken record (missing name)
# ----------------------------------------------------------------------------
print("========== broken records ==========")
df.filter(F.col("name").isNull() | F.col("department").isNull()).show()
clean = df.na.drop(subset=["name", "department"])
print("rows after cleaning =", clean.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : the same person repeats - dedup keeping oldest age
# ----------------------------------------------------------------------------
w_name = Window.partitionBy("name").orderBy(F.col("age").desc())
one_per_name = clean.withColumn("rn", F.row_number().over(w_name)) \
                    .filter(F.col("rn") == 1).drop("rn")
print("========== one row per person (max age) ==========")
one_per_name.orderBy("name").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : headcount + average age per department
# ----------------------------------------------------------------------------
print("========== department summary ==========")
clean.groupBy("department").agg(
    F.count("*").alias("headcount"),
    F.round(F.avg("age"), 1).alias("avg_age"),
    F.min("age").alias("youngest"),
    F.max("age").alias("oldest"),
).orderBy(F.col("headcount").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : rank employees by age WITHIN each department
# ----------------------------------------------------------------------------
w_dept = Window.partitionBy("department").orderBy(F.col("age").desc())
ranked = clean.withColumn("age_rank_in_dept", F.dense_rank().over(w_dept))
print("========== oldest per department ==========")
ranked.filter(F.col("age_rank_in_dept") == 1) \
      .select("department", "name", "age").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : age band bucket + pivot band vs department
# ----------------------------------------------------------------------------
banded = clean.withColumn(
    "age_band",
    F.when(F.col("age") < 30, "20s")
     .when(F.col("age") < 40, "30s")
     .otherwise("40+")
)
print("========== department x age band ==========")
banded.groupBy("department").pivot("age_band").count().na.fill(0).show()

spark.stop()
