# ============================================================================
# 03 - WINDOW FUNCTIONS : rank, dense_rank, row_number, percent_rank, ntile
# Dataset : D:/bigdata/drivers/marks_rank.csv  (name, marks, state)
# Topic   : Ranking students, top-N per group, deduplication with row_number
#
# KEY IDEA of a WINDOW :
#   Window = a group of rows ( partitionBy ) with an order ( orderBy ).
#   Ranking functions look at rows WITHIN that window.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("marks_window").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/marks_rank.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : rank ALL students by marks (highest first)
# ----------------------------------------------------------------------------
# No partitionBy -> the window is the WHOLE table (one big group).
w_all = Window.orderBy(F.col("marks").desc())

df_ranked = df.withColumn("rank",       F.rank().over(w_all)) \
              .withColumn("dense_rank", F.dense_rank().over(w_all)) \
              .withColumn("row_number", F.row_number().over(w_all))
print("========== rank vs dense_rank vs row_number ==========")
# rank       -> ties share a number, then a GAP (1,1,3)
# dense_rank -> ties share a number, NO gap     (1,1,2)
# row_number -> always unique, no ties          (1,2,3)
df_ranked.select("name", "marks", "rank", "dense_rank", "row_number").show(15)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : rank students WITHIN each state
# ----------------------------------------------------------------------------
# partitionBy("state") -> ranking restarts for every state.
w_state = Window.partitionBy("state").orderBy(F.col("marks").desc())

df_state_rank = df.withColumn("state_rank", F.dense_rank().over(w_state))
print("========== rank inside each state ==========")
df_state_rank.orderBy("state", "state_rank").show(20, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : TOP 3 students per state
# ----------------------------------------------------------------------------
top3 = df_state_rank.filter(F.col("state_rank") <= 3)
print("========== top 3 per state ==========")
top3.orderBy("state", "state_rank").show(30, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : percent_rank and ntile (quartiles)
# ----------------------------------------------------------------------------
# percent_rank -> relative standing 0.0 (top) .. 1.0 (bottom)
# ntile(4)     -> split students into 4 buckets (1=top 25%)
df_pct = df.withColumn("percent_rank", F.round(F.percent_rank().over(w_all), 2)) \
           .withColumn("quartile",     F.ntile(4).over(w_all))
print("========== percent_rank + quartile ==========")
df_pct.select("name", "marks", "percent_rank", "quartile").show(15)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : remove duplicate names, keep the highest marks
# ----------------------------------------------------------------------------
# Same person appears many times (e.g. "Amit Sharma"). Keep best score only.
w_name = Window.partitionBy("name").orderBy(F.col("marks").desc())
df_best = df.withColumn("rn", F.row_number().over(w_name)) \
            .filter(F.col("rn") == 1) \
            .drop("rn")
print("========== best score per unique name ==========")
df_best.orderBy("name").show(20, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : same top-N per state using spark.sql
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("marks")
sql_top = spark.sql("""
    SELECT name, marks, state, state_rank FROM (
        SELECT name, marks, state,
               DENSE_RANK() OVER (PARTITION BY state ORDER BY marks DESC) AS state_rank
        FROM marks
    ) t
    WHERE state_rank <= 2
    ORDER BY state, state_rank
""")
print("========== top 2 per state (SQL) ==========")
sql_top.show(30, truncate=False)

spark.stop()
