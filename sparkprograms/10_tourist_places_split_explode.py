# ============================================================================
# 10 - SPLIT a delimited string + EXPLODE + array_contains
# Dataset : D:/bigdata/drivers/Tourist_Places_Data.csv (name, states="NY,NJ,FL")
# Topic   : split, explode, array_contains, collect_list, concat_ws
#
# GOAL : the "states" column is a comma separated list inside one cell.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("tourist_split").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv(r"C:/bigdata/drivers/Tourist_Places_Data.csv", header=True, inferSchema=True)
print("========== RAW ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : split the states string into an array
# ----------------------------------------------------------------------------
df = df.withColumn("state_array", F.split(F.col("states"), ","))
df = df.withColumn("num_states", F.size("state_array"))
print("========== split into array ==========")
df.select("name", "state_array", "num_states").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : EXPLODE -> one row per (person, state)
# ----------------------------------------------------------------------------
long_df = df.select("name", F.explode("state_array").alias("state"))
long_df = long_df.withColumn("state", F.trim("state"))   # remove any spaces
print("========== exploded ==========")
long_df.show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : which states are the most popular (visited by many)
# ----------------------------------------------------------------------------
print("========== most visited states ==========")
long_df.groupBy("state").count().orderBy(F.col("count").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : find people who visited a specific state (TX)
# ----------------------------------------------------------------------------
# array_contains checks the array column directly - no explode needed.
print("========== people who visited TX ==========")
df.filter(F.array_contains(F.col("state_array"), "TX")).select("name", "states").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : rebuild the array back into a clean string (concat_ws)
# ----------------------------------------------------------------------------
# concat_ws joins array elements with a separator - opposite of split.
df_rebuilt = df.withColumn("states_pipe", F.concat_ws(" | ", F.col("state_array")))
print("========== array joined back with | ==========")
df_rebuilt.select("name", "states_pipe").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : per state, list all visitors (collect_list) + count
# ----------------------------------------------------------------------------
print("========== visitors grouped per state ==========")
long_df.groupBy("state").agg(
    F.count("*").alias("visitor_count"),
    F.collect_list("name").alias("visitors")
).orderBy(F.col("visitor_count").desc()).show(truncate=False)

spark.stop()
