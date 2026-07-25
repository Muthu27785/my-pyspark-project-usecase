# ============================================================================
# 14 - spark.sql focus : SELECT, WHERE, GROUP BY, CASE, ORDER BY, dates
# Dataset : D:/bigdata/drivers/ecommerce_orders_data.csv
#           (order_id, customer_name, city, state, order_date, ship_type,
#            sla_days, product_category, order_value, payment_mode)
# Topic   : doing the SAME analysis with pure SQL (for SQL-minded students)
#
# STEP : register the dataframe as a TEMP VIEW, then write normal SQL strings.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ecom_sql").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/ecommerce_orders_data.csv", header=True, inferSchema=True)
df = df.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))

# make the dataframe visible to SQL under the name "orders"
df.createOrReplaceTempView("orders")
print("========== DATA ==========")
spark.sql("SELECT * FROM orders LIMIT 5").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : total and average order value per state
# ----------------------------------------------------------------------------
print("========== revenue per state ==========")
spark.sql("""
    SELECT state,
           COUNT(*)               AS orders,
           SUM(order_value)       AS total_value,
           ROUND(AVG(order_value),0) AS avg_value
    FROM orders
    GROUP BY state
    ORDER BY total_value DESC
""").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : count of orders per payment mode
# ----------------------------------------------------------------------------
print("========== orders per payment mode ==========")
spark.sql("""
    SELECT payment_mode, COUNT(*) AS cnt
    FROM orders
    GROUP BY payment_mode
    ORDER BY cnt DESC
""").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : high value orders (> 20000) with CASE band
# ----------------------------------------------------------------------------
print("========== order value bands ==========")
spark.sql("""
    SELECT order_id, customer_name, order_value,
           CASE WHEN order_value >= 40000 THEN 'PREMIUM'
                WHEN order_value >= 10000 THEN 'HIGH'
                WHEN order_value >= 3000  THEN 'MEDIUM'
                ELSE 'LOW' END AS value_band
    FROM orders
    ORDER BY order_value DESC
""").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : revenue by product category, only categories > 20000
# ----------------------------------------------------------------------------
print("========== category revenue (HAVING) ==========")
spark.sql("""
    SELECT product_category,
           SUM(order_value) AS revenue,
           COUNT(*)         AS orders
    FROM orders
    GROUP BY product_category
    HAVING SUM(order_value) > 20000
    ORDER BY revenue DESC
""").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : month-wise revenue trend
# ----------------------------------------------------------------------------
print("========== monthly revenue ==========")
spark.sql("""
    SELECT date_format(order_date, 'yyyy-MM') AS month,
           SUM(order_value) AS revenue,
           COUNT(*)         AS orders
    FROM orders
    GROUP BY date_format(order_date, 'yyyy-MM')
    ORDER BY month
""").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : top order per state using a window inside SQL
# ----------------------------------------------------------------------------
print("========== biggest order per state ==========")
spark.sql("""
    SELECT state, order_id, customer_name, order_value
    FROM (
        SELECT state, order_id, customer_name, order_value,
               ROW_NUMBER() OVER (PARTITION BY state ORDER BY order_value DESC) AS rn
        FROM orders
    )
    WHERE rn = 1
    ORDER BY order_value DESC
""").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : express vs standard - avg SLA and count per ship type
# ----------------------------------------------------------------------------
print("========== ship type analysis ==========")
spark.sql("""
    SELECT ship_type,
           COUNT(*)          AS orders,
           ROUND(AVG(sla_days),1) AS avg_sla,
           ROUND(AVG(order_value),0) AS avg_value
    FROM orders
    GROUP BY ship_type
    ORDER BY avg_sla
""").show()

spark.stop()
