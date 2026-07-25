# ============================================================================
# 44 - WINDOW FUNCTIONS FULL  (mirrors your doc - all 5 ranking fns + analytics)
# Datasets: D:/bigdata/drivers/us-500.csv (zip renamed to sal for the demo),
#           D:/bigdata/drivers/empmysql.csv, D:/bigdata/drivers/donations_new_tx.csv
# Topic   : rank, dense_rank, row_number, ntile, percent_rank,
#           lead, lag, first, second-highest per group, dedup, latest record,
#           the same in spark.sql
#
#   rank        : ties share number, then a GAP   (1,1,3)
#   dense_rank  : ties share number, NO gap        (1,1,2)
#   row_number  : always unique                    (1,2,3)
#   ntile(n)    : split rows into n buckets (grading)
#   percent_rank: relative position 0.0 .. 1.0
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, rank, dense_rank, row_number, ntile, percent_rank,
    lead, lag, first, to_date, round as sround
)
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("window_full").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# use us-500, treat zip as a "salary" number for ranking demo
us = spark.read.csv("D:/bigdata/drivers/us-500.csv", header=True, inferSchema=True) \
              .withColumnRenamed("zip", "sal") \
              .select("first_name", "state", "sal")
print("========== DATA ==========")
us.show(5)


# ----------------------------------------------------------------------------
# STEP 1 : all 5 ranking functions per state
# ----------------------------------------------------------------------------
w = Window.partitionBy("state").orderBy(col("sal").desc())
ranked = (us
    .withColumn("rnk",   rank().over(w))
    .withColumn("drank", dense_rank().over(w))
    .withColumn("rno",   row_number().over(w))
    .withColumn("ntile", ntile(4).over(w))
    .withColumn("pct",   sround(percent_rank().over(w), 2)))
print("========== 5 ranking functions ==========")
ranked.orderBy("state", "rno").show(15, truncate=False)


# ----------------------------------------------------------------------------
# STEP 2 : second highest "sal" in each state (dense_rank == 2)
# ----------------------------------------------------------------------------
print("========== 2nd highest per state ==========")
ranked.filter(col("drank") == 2).select("state", "first_name", "sal").show(10, truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : lead / lag / first + difference to the next row
# ----------------------------------------------------------------------------
analytics = (us
    .withColumn("lead", lead("sal").over(w))
    .withColumn("lag",  lag("sal").over(w))
    .na.fill(0)
    .withColumn("diff", col("sal") - col("lead"))
    .withColumn("state_top", first("sal").over(w)))
print("========== lead / lag / first ==========")
analytics.orderBy("state").select("first_name", "state", "sal", "lead", "lag", "diff", "state_top") \
         .show(15, truncate=False)


# ============================================================================
# PART B : row_number for DEDUP + latest record
# ============================================================================
emp = spark.read.csv("D:/bigdata/drivers/empmysql.csv", header=True, inferSchema=True)

# ----------------------------------------------------------------------------
# STEP 4 : keep only the FIRST record per employee name (remove duplicates)
# ----------------------------------------------------------------------------
w_name = Window.partitionBy("ename").orderBy(col("sal").desc())
unique = emp.withColumn("rno", row_number().over(w_name)).filter(col("rno") == 1)
print("========== unique record per name ==========")
unique.select("empno", "ename", "sal").show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : latest donation per donor (row_number on date desc)
# ----------------------------------------------------------------------------
don = spark.read.csv("D:/bigdata/drivers/donations_new_tx.csv", header=True, inferSchema=True)
don = don.na.drop(subset=["name"]).withColumn("dt", to_date("dt", "d-M-yyyy"))
w_latest = Window.partitionBy("name").orderBy(col("dt").desc())
latest = don.withColumn("rno", row_number().over(w_latest)).filter(col("rno") == 1)
print("========== latest donation per donor ==========")
latest.select("name", "dt", "amount").orderBy("name").show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 6 : the same ranking done in spark.sql
# ----------------------------------------------------------------------------
us.createOrReplaceTempView("tab")
print("========== ranking via SQL ==========")
spark.sql("""
    SELECT first_name, state, sal,
           dense_rank()  OVER (PARTITION BY state ORDER BY sal DESC) AS drank,
           rank()        OVER (PARTITION BY state ORDER BY sal DESC) AS rnk,
           row_number()  OVER (PARTITION BY state ORDER BY sal DESC) AS rno,
           ntile(4)      OVER (PARTITION BY state ORDER BY sal DESC) AS ntile
    FROM tab
    ORDER BY state, rno
""").show(15, truncate=False)

spark.stop()
