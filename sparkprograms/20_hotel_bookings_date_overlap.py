# ============================================================================
# 20 - DATE OVERLAP detection (double booking) + duration
# Dataset : D:/bigdata/drivers/hotel_bookings.csv
#           (id, room, hotel_name, guest_name, booking1_start, booking1_end,
#            booking2_start, booking2_end, booking1_guest, booking2_guest)
# Topic   : to_date, overlap rule, datediff nights, when/otherwise
#
# OVERLAP RULE : two ranges [a1,a2] and [b1,b2] overlap when
#                a1 <= b2  AND  b1 <= a2.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("hotel_overlap").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/hotel_bookings.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : parse the 4 date columns
# ----------------------------------------------------------------------------
for c in ["booking1_start", "booking1_end", "booking2_start", "booking2_end"]:
    df = df.withColumn(c, F.to_date(c, "yyyy-MM-dd"))
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : nights for each booking
# ----------------------------------------------------------------------------
df = df.withColumn("booking1_nights", F.datediff("booking1_end", "booking1_start")) \
       .withColumn("booking2_nights", F.datediff("booking2_end", "booking2_start"))
print("========== nights per booking ==========")
df.select("room", "booking1_nights", "booking2_nights").show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : detect OVERLAP (double booking) on the same room
# ----------------------------------------------------------------------------
overlap_cond = (F.col("booking1_start") <= F.col("booking2_end")) & \
               (F.col("booking2_start") <= F.col("booking1_end"))
df = df.withColumn("is_double_booked", F.when(overlap_cond, "YES").otherwise("NO"))
print("========== double booked rooms ==========")
df.filter(F.col("is_double_booked") == "YES") \
  .select("room", "hotel_name", "booking1_guest", "booking2_guest",
          "booking1_start", "booking1_end", "booking2_start", "booking2_end") \
  .show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (HARD) : number of OVERLAPPING nights (the conflict length)
# ----------------------------------------------------------------------------
# overlap start = later of the two starts (greatest)
# overlap end   = earlier of the two ends  (least)
# nights        = datediff, but never below 0
df = df.withColumn("overlap_start", F.greatest("booking1_start", "booking2_start")) \
       .withColumn("overlap_end",   F.least("booking1_end", "booking2_end"))
df = df.withColumn(
    "overlap_nights",
    F.when(F.col("overlap_end") >= F.col("overlap_start"),
           F.datediff("overlap_end", "overlap_start"))
     .otherwise(0)
)
print("========== overlap nights ==========")
df.select("room", "hotel_name", "overlap_start", "overlap_end", "overlap_nights") \
  .filter(F.col("overlap_nights") > 0).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : per hotel - how many rooms are double booked
# ----------------------------------------------------------------------------
print("========== double bookings per hotel ==========")
df.groupBy("hotel_name").agg(
    F.count("*").alias("total_rooms"),
    F.sum(F.when(F.col("is_double_booked") == "YES", 1).otherwise(0)).alias("double_booked"),
).orderBy(F.col("double_booked").desc()).show(truncate=False)

spark.stop()
