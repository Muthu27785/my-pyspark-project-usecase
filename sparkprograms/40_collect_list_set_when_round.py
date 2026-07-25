# ============================================================================
# 40 - collect_list / collect_set + when + round / ceil / floor
# Datasets: D:/bigdata/drivers/us-500.csv, D:/bigdata/drivers/empmysql.csv
# Topic   : collect_list (keep dups), collect_set (unique), when/otherwise,
#           round / ceil / floor differences
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, collect_list, collect_set, when, round as sround, ceil, floor
)

spark = SparkSession.builder.appName("collect_when_round").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# PART A : collect_list vs collect_set on us-500 (imagine vaccination data)
# ============================================================================
us = spark.read.csv("D:/bigdata/drivers/us-500.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# STEP 1 : how many people per (state, city) AND their names as a list
# ----------------------------------------------------------------------------
res = (us.groupBy("state", "city")
         .agg(count("first_name").alias("cnt"),
              collect_list("first_name").alias("names"))
         .orderBy(col("cnt").desc()))
print("========== people per city (collect_list) ==========")
res.show(8, truncate=False)


# ============================================================================
# PART B : collect_set removes duplicates (empmysql jobs)
# ============================================================================
emp = spark.read.csv("D:/bigdata/drivers/empmysql.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# STEP 2 : per job - list vs set of employee names
# ----------------------------------------------------------------------------
# collect_list keeps repeats (WARD, WARD); collect_set keeps unique only.
job_names = (emp.groupBy("job")
                .agg(count("ename").alias("cnt"),
                     collect_list("ename").alias("name_list"),
                     collect_set("ename").alias("name_set")))
print("========== collect_list vs collect_set ==========")
job_names.show(truncate=False)


# ============================================================================
# PART C : when / otherwise (like SQL CASE WHEN)
# ============================================================================
# ----------------------------------------------------------------------------
# STEP 3 : classify salary into rich / avg / low
# ----------------------------------------------------------------------------
emp_cls = emp.withColumn(
    "rich",
    when(col("sal") >= 3000, "rich")
    .when((col("sal") > 2000) & (col("sal") < 3000), "avg")
    .otherwise("low sal")
)
print("========== salary class ==========")
emp_cls.select("ename", "sal", "rich").show(truncate=False)


# ============================================================================
# PART D : round / ceil / floor
# ============================================================================
# ----------------------------------------------------------------------------
# STEP 4 : make a test column sal/7 then apply the three functions
# ----------------------------------------------------------------------------
# ceil  -> always UP to next integer (2.0001 -> 3)
# floor -> always DOWN (2.9999 -> 2)
# round -> nearest (2.499 -> 2, 2.501 -> 3)
emp_num = (emp
    .withColumn("test",  col("sal") / 7.0)
    .withColumn("ceil",  ceil(col("test")))
    .withColumn("floor", floor(col("test")))
    .withColumn("round", sround(col("test"), 0)))
print("========== round / ceil / floor ==========")
emp_num.select("ename", "sal", "test", "ceil", "floor", "round").show(truncate=False)

spark.stop()
