# ============================================================================
# 26 - JSON with ARRAY column + WINDOW ranking per group
# Dataset : D:/bigdata/drivers/zips.json  (JSON-lines)
#           { city, loc:[lon,lat], pop, state, _id="zipcode" }
# Topic   : array index access, groupBy state, window rank, percent of total
#
# loc is an array [longitude, latitude]. We split it into two columns.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("zips_json").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.json("D:/bigdata/drivers/zips.json")
df = df.withColumnRenamed("_id", "zipcode")
print("========== DATA ==========")
df.show(5, truncate=False)
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : split the loc array into longitude + latitude
# ----------------------------------------------------------------------------
# Array index [0], [1] pulls each element out.
df = df.withColumn("longitude", F.col("loc")[0]) \
       .withColumn("latitude",  F.col("loc")[1])
print("========== loc split ==========")
df.select("zipcode", "city", "state", "longitude", "latitude").show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : total population and zip count per state
# ----------------------------------------------------------------------------
state_pop = df.groupBy("state").agg(
    F.sum("pop").alias("state_pop"),
    F.count("*").alias("zip_count"),
)
print("========== population per state ==========")
state_pop.orderBy(F.col("state_pop").desc()).show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : most populated CITY per state (window row_number)
# ----------------------------------------------------------------------------
# First sum population per (state, city) because a city has many zip codes.
city_pop = df.groupBy("state", "city").agg(F.sum("pop").alias("city_pop"))
w = Window.partitionBy("state").orderBy(F.col("city_pop").desc())
top_city = city_pop.withColumn("rn", F.row_number().over(w)) \
                   .filter(F.col("rn") == 1) \
                   .drop("rn")
print("========== biggest city per state ==========")
top_city.orderBy(F.col("city_pop").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : each zip's share of its state population
# ----------------------------------------------------------------------------
# Window without orderBy = aggregate over the whole partition (state total).
w_state = Window.partitionBy("state")
df_share = df.withColumn("state_total", F.sum("pop").over(w_state)) \
             .withColumn("pop_share_pct",
                         F.round(F.col("pop") / F.col("state_total") * 100, 2))
print("========== zip share of state population ==========")
df_share.select("zipcode", "city", "state", "pop", "state_total", "pop_share_pct") \
        .orderBy(F.col("pop_share_pct").desc()).show(10, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : rank states by population + running cumulative total
# ----------------------------------------------------------------------------
w_rank = Window.orderBy(F.col("state_pop").desc())
w_cum = Window.orderBy(F.col("state_pop").desc()) \
              .rowsBetween(Window.unboundedPreceding, Window.currentRow)
ranked = state_pop \
    .withColumn("state_rank", F.rank().over(w_rank)) \
    .withColumn("cumulative_pop", F.sum("state_pop").over(w_cum))
print("========== state ranking + cumulative ==========")
ranked.orderBy("state_rank").show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : find sparse zips (population below 1000) per state
# ----------------------------------------------------------------------------
print("========== low population zips per state ==========")
df.filter(F.col("pop") < 1000).groupBy("state").count() \
  .orderBy(F.col("count").desc()).show(10)

spark.stop()
