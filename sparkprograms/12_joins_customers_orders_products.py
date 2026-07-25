# ============================================================================
# 12 - JOINS : inner, left, right, full, left_semi, left_anti, cross
# Datasets: join_customers.csv, join_orders.csv, join_products.csv,
#           join_sales_reps.csv   (all under D:/bigdata/drivers/)
# Topic   : every join type + a real multi-table report
#
# JOIN KEY reminders:
#   customers.customer_id  <->  orders.customer_id
#   products.product_id    <->  orders.product_id
#   sales_reps.sales_rep_id<->  orders.sales_rep_id
#   NOTE: some orders point to C999 / P099 which do NOT exist (orphans).
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("joins_demo").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

cust = spark.read.csv("D:/bigdata/drivers/join_customers.csv",  header=True, inferSchema=True)
ordr = spark.read.csv("D:/bigdata/drivers/join_orders.csv",     header=True, inferSchema=True)
prod = spark.read.csv("D:/bigdata/drivers/join_products.csv",   header=True, inferSchema=True)
reps = spark.read.csv("D:/bigdata/drivers/join_sales_reps.csv", header=True, inferSchema=True)

print("customers:", cust.count(), " orders:", ordr.count(), " products:", prod.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : INNER JOIN - orders that have a matching customer
# ----------------------------------------------------------------------------
# Only rows present in BOTH tables survive.
inner = ordr.join(cust, on="customer_id", how="inner")
print("========== inner join orders + customers ==========")
inner.select("order_id", "customer_id", "customer_name", "product_id", "status").show(10)
print("inner rows =", inner.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : LEFT JOIN - keep ALL orders, even orphan customers
# ----------------------------------------------------------------------------
# Order O022 has customer C999 (not in customers) -> customer_name is null.
left = ordr.join(cust, on="customer_id", how="left")
print("========== left join (orphans show null name) ==========")
left.select("order_id", "customer_id", "customer_name").filter(F.col("customer_name").isNull()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : LEFT ANTI - customers who NEVER ordered
# ----------------------------------------------------------------------------
# left_anti keeps left rows that have NO match on the right. Great for "missing".
print("========== customers with no orders ==========")
cust.join(ordr, on="customer_id", how="left_anti").select("customer_id", "customer_name").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : LEFT SEMI - customers who DID order (no order cols)
# ----------------------------------------------------------------------------
# left_semi = filter left table by existence in right, returns ONLY left columns.
print("========== customers who ordered (semi) ==========")
cust.join(ordr, on="customer_id", how="left_semi").select("customer_id", "customer_name").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : FULL OUTER - see orphans on BOTH sides
# ----------------------------------------------------------------------------
full = ordr.join(prod, on="product_id", how="full")
print("========== full outer orders + products ==========")
full.select("order_id", "product_id", "product_name") \
    .filter(F.col("order_id").isNull() | F.col("product_name").isNull()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : 3-table join -> revenue per order
# ----------------------------------------------------------------------------
# orders + products (for price) + customers (for name).
# revenue = quantity * unit_price * (1 - discount%/100)
report = (ordr
    .join(prod, on="product_id", how="inner")
    .join(cust, on="customer_id", how="inner")
    .withColumn("gross", F.col("quantity") * F.col("unit_price"))
    .withColumn("revenue", F.round(F.col("gross") * (1 - F.col("discount_pct") / 100), 2)))
print("========== order revenue report ==========")
report.select("order_id", "customer_name", "product_name",
              "quantity", "unit_price", "discount_pct", "revenue") \
      .orderBy(F.col("revenue").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : revenue per sales rep (join + groupBy) via spark.sql
# ----------------------------------------------------------------------------
ordr.createOrReplaceTempView("orders")
prod.createOrReplaceTempView("products")
reps.createOrReplaceTempView("reps")
print("========== revenue per sales rep (SQL) ==========")
spark.sql("""
    SELECT r.rep_name, r.region,
           COUNT(o.order_id)                              AS num_orders,
           ROUND(SUM(o.quantity * p.unit_price *
                    (1 - o.discount_pct/100)), 2)         AS total_revenue
    FROM orders o
    JOIN products p ON o.product_id = p.product_id
    JOIN reps     r ON o.sales_rep_id = r.sales_rep_id
    WHERE o.status <> 'Cancelled'
    GROUP BY r.rep_name, r.region
    ORDER BY total_revenue DESC
""").show(truncate=False)

spark.stop()
