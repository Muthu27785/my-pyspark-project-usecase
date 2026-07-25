# ============================================================================
# 42 - MULTI-STRUCTURE data cleaning : CSV rows + JSON rows in ONE file
# Dataset : D:/bigdata/drivers/multi_csv_json_mixed_data.txt
#           some lines are CSV (John, 28, Male, USA, ...)
#           some lines are JSON ({"Name":"Alex", ...})
# Topic   : read as text, split json vs csv, from_json, StructType schema,
#           split + toDF, union -> one clean table
#
# REAL WORLD : ingestion pipelines often receive mixed formats. You separate,
#              parse each shape with its own logic, then UNION them together.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, split
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType

spark = SparkSession.builder.appName("multi_struct_clean").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# read every line as raw text -> single 'value' column
raw = spark.read.text("D:/bigdata/drivers/multi_csv_json_mixed_data.txt")
print("========== RAW LINES ==========")
raw.show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : one shared schema for both branches
# ----------------------------------------------------------------------------
schema = StructType([
    StructField("Name",          StringType()),
    StructField("Age",           IntegerType()),
    StructField("Gender",        StringType()),
    StructField("Country",       StringType()),
    StructField("Date of Birth", StringType()),
    StructField("Active",        BooleanType()),
])


# ----------------------------------------------------------------------------
# STEP 2 : split the file into JSON lines and CSV lines
# ----------------------------------------------------------------------------
json_lines = raw.filter(col("value").startswith("{"))
csv_lines  = raw.filter(~col("value").startswith("{"))
print("json lines =", json_lines.count(), " csv lines =", csv_lines.count())


# ----------------------------------------------------------------------------
# STEP 3 : parse the JSON branch with from_json
# ----------------------------------------------------------------------------
json_df = json_lines.select(from_json(col("value"), schema).alias("j")) \
                    .select("j.*").na.drop()
print("========== parsed JSON rows ==========")
json_df.show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : parse the CSV branch by splitting on ", "
# ----------------------------------------------------------------------------
# drop the header line (it contains the word 'Name'), split, map to columns.
split_df = (csv_lines
    .filter(~col("value").contains("Name"))
    .withColumn("parts", split(col("value"), ",\\s*")))
csv_df = (split_df
    .select(*[col("parts")[i].alias(schema.fieldNames()[i]) for i in range(6)])
    .withColumn("Age",    col("Age").cast(IntegerType()))
    .withColumn("Active", col("Active").cast(BooleanType()))
    .na.drop())
print("========== parsed CSV rows ==========")
csv_df.show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : UNION both branches into one clean table
# ----------------------------------------------------------------------------
# unionByName aligns by column name (safest).
final = csv_df.unionByName(json_df)
print("========== MERGED CLEAN DATA ==========")
final.show(truncate=False)
print("total clean rows =", final.count())


# ----------------------------------------------------------------------------
# STEP 6 : quick check - active users per country
# ----------------------------------------------------------------------------
print("========== active users per country ==========")
final.filter(col("Active") == True).groupBy("Country").count().show()

spark.stop()
