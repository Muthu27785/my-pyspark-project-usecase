# ============================================================================
# 43 - PIVOT (transpose) + ROLLUP + CUBE  (mirrors your doc)
# Dataset : D:/bigdata/drivers/ecommerce_orders_data.csv
#           (order_id, city, state, order_date, product_category, order_value...)
# Topic   : pivot values-into-columns, rollup (hierarchical subtotals),
#           cube (all subtotal combinations), na.fill
#
# PIVOT  = turn distinct values of a column INTO columns.
# ROLLUP = subtotals following the column order (left->right) + grand total.
# CUBE   = subtotals for EVERY combination of the grouping columns.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as ssum, round as sround

spark = SparkSession.builder.appName("pivot_rollup_cube").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/ecommerce_orders_data.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : PIVOT - count of orders per state, category as columns
# ----------------------------------------------------------------------------
print("========== pivot: state x category (counts) ==========")
df.groupBy("state").pivot("product_category").count().na.fill(0).show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 2 : PIVOT with a value - total order_value per state x payment_mode
# ----------------------------------------------------------------------------
print("========== pivot: state x payment (revenue) ==========")
df.groupBy("state").pivot("payment_mode").agg(ssum("order_value")).na.fill(0).show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : TRANSPOSE style - who bought what (city x category count)
# ----------------------------------------------------------------------------
print("========== city x category matrix ==========")
df.groupBy("city").pivot("product_category").agg(count("*")).na.fill(0).show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : ROLLUP - revenue by state then category, with subtotals
# ----------------------------------------------------------------------------
# You get: each (state, category), a subtotal per state (category=null),
#          and one grand total (both null).
print("========== rollup(state, category) ==========")
df.rollup("state", "product_category") \
  .agg(sround(ssum("order_value"), 0).alias("total_sales")) \
  .orderBy("state", "product_category") \
  .show(50, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : CUBE - every subtotal combination
# ----------------------------------------------------------------------------
# cube gives state totals, category totals, each pair, AND the grand total.
print("========== cube(state, category) ==========")
df.cube("state", "product_category") \
  .agg(sround(ssum("order_value"), 0).alias("total_sales"),
       count("*").alias("orders")) \
  .orderBy("state", "product_category") \
  .show(50, truncate=False)


# ----------------------------------------------------------------------------
# STEP 6 : same rollup via spark.sql (GROUP BY ... WITH ROLLUP)
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("orders")
print("========== rollup via SQL ==========")
spark.sql("""
    SELECT state, product_category, ROUND(SUM(order_value),0) AS total_sales
    FROM orders
    GROUP BY state, product_category WITH ROLLUP
    ORDER BY state NULLS LAST, product_category NULLS LAST
""").show(50, truncate=False)

spark.stop()
