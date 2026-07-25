# ============================================================================
# 25 - NESTED JSON : structs, arrays of structs, explode, getField
# Dataset : D:/bigdata/drivers/world_bank.json  (JSON-lines, 1 object per row)
# Topic   : read json, dot access, struct field with $ sign, explode arrays,
#           inline, professional null-profiling with list comprehension
#
# WHY ADVANCED : real API / mongo dumps are deeply nested. You must flatten
#                structs and explode arrays before you can analyse them.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("worldbank_json").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# JSON-lines file -> plain spark.read.json (no multiLine needed)
df = spark.read.json("D:/bigdata/drivers/world_bank.json")
print("========== SCHEMA (look at the nesting) ==========")
df.printSchema()
print("total projects =", df.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : pull a field out of a nested STRUCT
# ----------------------------------------------------------------------------
# _id is a struct { "$oid": "..." }. The key has a $ so use getField.
# project_abstract is a struct with a 'cdata' text field.
flat = df.select(
    F.col("_id").getField("$oid").alias("oid"),
    F.col("countryname"),
    F.col("countryshortname"),
    F.col("regionname"),
    F.col("project_name"),
    F.col("totalamt"),
    F.col("boardapprovaldate"),
)
print("========== flattened top-level fields ==========")
flat.show(5, truncate=60)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : professional NULL report across ALL columns at once
# ----------------------------------------------------------------------------
# One list comprehension builds a count expression per column - no repetition.
cols = ["countryname", "regionname", "project_name", "totalamt", "lendinginstr"]
null_report = df.select(*[
    F.count(F.when(F.col(c).isNull() | (F.col(c) == ""), c)).alias(f"{c}_missing")
    for c in cols
])
print("========== missing values per column ==========")
null_report.show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : EXPLODE an array of structs (sector breakdown)
# ----------------------------------------------------------------------------
# majorsector_percent = [ {Name, Percent}, ... ] -> one row per sector.
sectors = df.select(
    F.col("_id").getField("$oid").alias("oid"),
    F.col("countryname"),
    F.explode("majorsector_percent").alias("sec")   # sec is a struct
)
# now reach inside the exploded struct with dot access
sectors = sectors.select("oid", "countryname",
                         F.col("sec.Name").alias("sector"),
                         F.col("sec.Percent").alias("percent"))
print("========== exploded major sectors ==========")
sectors.show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (HARD) : which sectors get the most projects worldwide
# ----------------------------------------------------------------------------
print("========== project count per sector ==========")
sectors.groupBy("sector").agg(
    F.count("*").alias("num_projects"),
    F.round(F.avg("percent"), 1).alias("avg_percent"),
).orderBy(F.col("num_projects").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : explode a simple string array (mjtheme) + count themes
# ----------------------------------------------------------------------------
# mjtheme is an array of plain strings.
themes = df.select(F.explode("mjtheme").alias("theme")) \
           .filter(F.col("theme") != "")
print("========== top project themes ==========")
themes.groupBy("theme").count().orderBy(F.col("count").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : total funding per region + rank via spark.sql
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("wb")
print("========== funding per region (SQL) ==========")
spark.sql("""
    SELECT regionname,
           COUNT(*)      AS projects,
           SUM(totalamt) AS total_funding
    FROM wb
    WHERE regionname IS NOT NULL AND regionname <> ''
    GROUP BY regionname
    ORDER BY total_funding DESC
""").show(truncate=False)

spark.stop()
