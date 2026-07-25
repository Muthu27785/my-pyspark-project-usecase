# ============================================================================
# 32 - Oscars TSV : date parsing, regex on messy text, WINDOW repeat winners
# Dataset : D:/bigdata/drivers/Oscars.txt  (TAB separated, has quotes)
#           _unit_id, birthplace, date_of_birth, race_ethnicity,
#           year_of_award, award, movie, person
# Topic   : sep='\t', to_date dd-MMM-yyyy, regexp_extract country/state,
#           lag over person, gap between wins, repeat winners
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("oscars").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# tab separated + quote char handles "Chisinau, Moldova"
df = spark.read.option("header", True).option("sep", "\t") \
              .option("quote", '"').option("inferSchema", True) \
              .csv("D:/bigdata/drivers/Oscars.txt")
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : parse date_of_birth like 30-Sep-1895
# ----------------------------------------------------------------------------
df = df.withColumn("dob", F.to_date("date_of_birth", "d-MMM-yyyy"))
# age of the winner at award time (approx: award year - birth year)
df = df.withColumn("age_at_award", F.col("year_of_award") - F.year("dob"))
print("========== dob + age at award ==========")
df.select("person", "date_of_birth", "dob", "year_of_award", "age_at_award").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : regex-split birthplace into city and country/state
# ----------------------------------------------------------------------------
# birthplace = "City, Country"  -> capture group before/after the comma.
df = df.withColumn("birth_city",    F.regexp_extract("birthplace", r"^([^,]+),?", 1)) \
       .withColumn("birth_country", F.trim(F.regexp_extract("birthplace", r",\s*(.+)$", 1)))
print("========== birthplace split ==========")
df.select("person", "birthplace", "birth_city", "birth_country").show(8, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (EASY) : awards given per year, and per award category
# ----------------------------------------------------------------------------
print("========== awards per category ==========")
df.groupBy("award").count().orderBy(F.col("count").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (HARD) : repeat winners (won more than once)
# ----------------------------------------------------------------------------
print("========== people who won multiple times ==========")
df.groupBy("person").agg(F.count("*").alias("wins")) \
  .filter(F.col("wins") > 1).orderBy(F.col("wins").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : WINDOW - gap in years between a person's wins (lag)
# ----------------------------------------------------------------------------
w = Window.partitionBy("person").orderBy("year_of_award")
df = df.withColumn("win_number", F.row_number().over(w)) \
       .withColumn("prev_win_year", F.lag("year_of_award").over(w)) \
       .withColumn("years_since_last_win",
                   F.col("year_of_award") - F.col("prev_win_year"))
print("========== gaps between wins ==========")
df.filter(F.col("prev_win_year").isNotNull()) \
  .select("person", "year_of_award", "prev_win_year", "years_since_last_win", "movie") \
  .orderBy("person", "year_of_award").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : youngest & oldest winner + winners per country
# ----------------------------------------------------------------------------
print("========== youngest winners ==========")
df.filter(F.col("age_at_award").isNotNull()) \
  .orderBy("age_at_award").select("person", "age_at_award", "award", "year_of_award").show(3, truncate=False)
print("========== winners per birth country ==========")
df.groupBy("birth_country").count().orderBy(F.col("count").desc()).show(10, truncate=False)

spark.stop()
