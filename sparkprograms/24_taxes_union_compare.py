# ============================================================================
# 24 - UNION of two schemas + literal columns + category comparison
# Datasets: india_national_taxes.csv   (national level)
#           telangana_state_taxes.csv  (state level)
# Topic   : add a 'level' tag, align columns, unionByName(allowMissingColumns),
#           groupBy category, filter active, pivot level vs category
#
# The two files have DIFFERENT columns. National has hsn_sac_code,
# state has a 'state' column. We align them before union.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("taxes_compare").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

nat = spark.read.csv("D:/bigdata/drivers/india_national_taxes.csv",  header=True, inferSchema=True)
tg  = spark.read.csv("D:/bigdata/drivers/telangana_state_taxes.csv", header=True, inferSchema=True)
print("national cols:", nat.columns)
print("state    cols:", tg.columns)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : tag each source with a 'level' literal column
# ----------------------------------------------------------------------------
nat = nat.withColumn("level", F.lit("NATIONAL"))
tg  = tg.withColumn("level",  F.lit("STATE"))


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : keep only the common columns we care about
# ----------------------------------------------------------------------------
cols = ["tax_id", "tax_name", "tax_category", "tax_type",
        "tax_rate_percent", "effective_date", "is_active", "level"]
nat_small = nat.select(cols)
tg_small  = tg.select(cols)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (EASY) : union the two aligned dataframes
# ----------------------------------------------------------------------------
taxes = nat_small.unionByName(tg_small)
print("========== combined taxes ==========")
print("total taxes =", taxes.count())
taxes.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : only ACTIVE taxes, count Direct vs Indirect
# ----------------------------------------------------------------------------
active = taxes.filter(F.col("is_active") == "Y")
print("========== active tax types ==========")
active.groupBy("level", "tax_type").count().orderBy("level", "tax_type").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : average tax rate per category (as a rough view)
# ----------------------------------------------------------------------------
print("========== avg rate per category ==========")
active.groupBy("tax_category").agg(
    F.count("*").alias("num_taxes"),
    F.round(F.avg("tax_rate_percent"), 2).alias("avg_rate"),
    F.max("tax_rate_percent").alias("max_rate"),
).orderBy(F.col("avg_rate").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : categories taxed at BOTH national and state level
# ----------------------------------------------------------------------------
# A category is "double taxed" if it appears with both levels.
print("========== categories taxed at both levels ==========")
active.groupBy("tax_category").agg(
    F.countDistinct("level").alias("levels")
).filter(F.col("levels") == 2).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : pivot - count of taxes per category by level
# ----------------------------------------------------------------------------
print("========== category x level pivot ==========")
active.groupBy("tax_category").pivot("level").count() \
      .na.fill(0).orderBy("tax_category").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 8 (HARD) : same double-tax check via spark.sql
# ----------------------------------------------------------------------------
taxes.createOrReplaceTempView("taxes")
print("========== fuel taxes across levels (SQL) ==========")
spark.sql("""
    SELECT level, tax_category, tax_name, tax_rate_percent
    FROM taxes
    WHERE tax_category IN ('Petrol','Diesel') AND is_active = 'Y'
    ORDER BY tax_category, level
""").show(truncate=False)

spark.stop()
