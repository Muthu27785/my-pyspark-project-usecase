# ============================================================================
# 05 - PIVOT / UNPIVOT and GROUP BY
# Dataset : D:/bigdata/drivers/students_marks.csv (studentid, subject, marks)
# Topic   : pivot (long -> wide), aggregation, pass/fail, total & percentage
#
# LONG format  : one row per (student, subject).
# WIDE format  : one row per student, one COLUMN per subject  (that is PIVOT).
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("students_pivot").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/students_marks.csv", header=True, inferSchema=True)
print("========== LONG DATA ==========")
df.show(6)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : total and average marks per student
# ----------------------------------------------------------------------------
print("========== total & avg per student ==========")
totals = df.groupBy("studentid").agg(
    F.sum("marks").alias("total"),
    F.round(F.avg("marks"), 1).alias("average"),
)
totals.orderBy("studentid").show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : average marks per SUBJECT (which subject is hardest)
# ----------------------------------------------------------------------------
print("========== avg per subject ==========")
df.groupBy("subject").agg(F.round(F.avg("marks"), 1).alias("subject_avg")) \
  .orderBy("subject_avg").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : PIVOT -> one column per subject
# ----------------------------------------------------------------------------
# groupBy student, pivot on subject, aggregate the marks.
print("========== PIVOT : subjects as columns ==========")
wide = df.groupBy("studentid").pivot("subject").agg(F.first("marks"))
wide.orderBy("studentid").show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : pass / fail flag (pass mark = 50 in every subject)
# ----------------------------------------------------------------------------
# A student PASSES only if the minimum subject mark is >= 50.
print("========== pass / fail per student ==========")
pf = df.groupBy("studentid").agg(F.min("marks").alias("lowest_mark"))
pf = pf.withColumn("result", F.when(F.col("lowest_mark") >= 50, "PASS").otherwise("FAIL"))
pf.orderBy("studentid").show(10)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : percentage + grade + class rank
# ----------------------------------------------------------------------------
# 6 subjects, each out of 100 -> total out of 600.
scored = totals.withColumn("percentage", F.round(F.col("total") / 6.0, 2))
scored = scored.withColumn(
    "grade",
    F.when(F.col("percentage") >= 90, "A+")
     .when(F.col("percentage") >= 80, "A")
     .when(F.col("percentage") >= 70, "B")
     .when(F.col("percentage") >= 60, "C")
     .otherwise("D")
)
# rank the whole class by percentage
w = Window.orderBy(F.col("percentage").desc())
scored = scored.withColumn("class_rank", F.rank().over(w))
print("========== report card ==========")
scored.orderBy("class_rank").show(15)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : same pivot using spark.sql
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("marks")
print("========== pivot via SQL ==========")
spark.sql("""
    SELECT * FROM (
        SELECT studentid, subject, marks FROM marks
    )
    PIVOT (
        MAX(marks) FOR subject IN ('Maths','Science','English','Hindi','Social','Computers')
    )
    ORDER BY studentid
""").show(10)

spark.stop()
