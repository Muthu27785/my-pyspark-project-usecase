# ============================================================================
# 17 - CONDITIONAL logic (when/otherwise) + derived columns + string split
# Dataset : D:/bigdata/drivers/electricity-bill.csv
#           (household, kwh_usage, total_bill)  household like '101-500038'
# Topic   : slab classification, cost per unit, pincode extract, duplicates
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("electricity_bill").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/electricity-bill.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : drop duplicate rows (household 199-500076 is repeated)
# ----------------------------------------------------------------------------
print("raw rows =", df.count())
df = df.dropDuplicates()
print("after dedup =", df.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : split household into serial number and pincode
# ----------------------------------------------------------------------------
df = df.withColumn("serial_no", F.split("household", "-").getItem(0)) \
       .withColumn("pincode",   F.split("household", "-").getItem(1))
print("========== household split ==========")
df.select("household", "serial_no", "pincode").show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : usage slab using when / otherwise
# ----------------------------------------------------------------------------
df = df.withColumn(
    "usage_slab",
    F.when(F.col("kwh_usage") <= 150, "LOW")
     .when(F.col("kwh_usage") <= 400, "MEDIUM")
     .when(F.col("kwh_usage") <= 600, "HIGH")
     .otherwise("VERY HIGH")
)
print("========== usage slabs ==========")
df.select("household", "kwh_usage", "usage_slab").show(10)
df.groupBy("usage_slab").count().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : cost per unit (rupees per kwh) + expensive flag
# ----------------------------------------------------------------------------
df = df.withColumn("cost_per_unit", F.round(F.col("total_bill") / F.col("kwh_usage"), 2))
df = df.withColumn(
    "tariff_flag",
    F.when(F.col("cost_per_unit") > 2.0, "EXPENSIVE").otherwise("NORMAL")
)
print("========== cost per unit ==========")
df.select("household", "kwh_usage", "total_bill", "cost_per_unit", "tariff_flag") \
  .orderBy(F.col("cost_per_unit").desc()).show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : average bill and usage per pincode area
# ----------------------------------------------------------------------------
print("========== per pincode summary ==========")
df.groupBy("pincode").agg(
    F.count("*").alias("households"),
    F.round(F.avg("kwh_usage"), 0).alias("avg_usage"),
    F.round(F.avg("total_bill"), 0).alias("avg_bill"),
    F.max("total_bill").alias("max_bill"),
).orderBy(F.col("avg_bill").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : estimated tax 5% + rounded final payable amount
# ----------------------------------------------------------------------------
df = df.withColumn("tax", F.round(F.col("total_bill") * 0.05, 2))
df = df.withColumn("payable", F.round(F.col("total_bill") + F.col("tax"), 0))
print("========== final payable ==========")
df.select("household", "total_bill", "tax", "payable").show(10)

spark.stop()
