# ============================================================================
# 23 - CAPSTONE : everything together on ONE rich dataset
# Dataset : D:/bigdata/drivers/indian_employees.csv (18 columns, messy values)
# Topics  : cleaning + dates + when + groupBy + window + pivot + spark.sql
#
# This file is the FINAL exam. It re-uses every idea from files 01-22.
# The data even has impossible values (age 10 with join_date long ago) so
# students learn to spot bad data too.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("emp_capstone").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/indian_employees.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(3, truncate=False)
print("total rows =", df.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : basic profiling - distinct depts, statuses, cities
# ----------------------------------------------------------------------------
print("departments :", [r.department for r in df.select("department").distinct().collect()])
print("========== status counts ==========")
df.groupBy("emp_status").count().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : parse dob and join_date, compute age from dob
# ----------------------------------------------------------------------------
df = df.withColumn("dob", F.to_date("dob", "dd-MM-yyyy")) \
       .withColumn("join_date", F.to_date("join_date", "dd-MM-yyyy"))
df = df.withColumn("age_calc", F.floor(F.months_between(F.current_date(), F.col("dob")) / 12))
df = df.withColumn("tenure_years",
                   F.round(F.datediff(F.current_date(), F.col("join_date")) / 365.25, 1))
print("========== age + tenure ==========")
df.select("name", "age", "age_calc", "join_date", "tenure_years").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : flag suspicious rows (age < 18 but has a job/salary)
# ----------------------------------------------------------------------------
# Real cleaning task - these are clearly bad records.
df = df.withColumn(
    "data_quality",
    F.when(F.col("age") < 18, "SUSPECT_AGE").otherwise("OK")
)
print("========== suspicious age records ==========")
df.filter(F.col("data_quality") == "SUSPECT_AGE") \
  .select("emp_id", "name", "age", "job_title", "salary").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : salary band + department average salary
# ----------------------------------------------------------------------------
df = df.withColumn(
    "salary_band",
    F.when(F.col("salary") >= 200000, "A_VeryHigh")
     .when(F.col("salary") >= 100000, "B_High")
     .when(F.col("salary") >= 50000,  "C_Mid")
     .otherwise("D_Low")
)
print("========== dept salary summary ==========")
df.groupBy("department").agg(
    F.count("*").alias("headcount"),
    F.round(F.avg("salary"), 0).alias("avg_salary"),
    F.round(F.avg("rating"), 2).alias("avg_rating"),
).orderBy(F.col("avg_salary").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : WINDOW - salary rank within each department
# ----------------------------------------------------------------------------
w_dept = Window.partitionBy("department").orderBy(F.col("salary").desc())
df = df.withColumn("dept_salary_rank", F.dense_rank().over(w_dept))
df = df.withColumn("dept_avg_salary",
                   F.round(F.avg("salary").over(Window.partitionBy("department")), 0))
df = df.withColumn("vs_dept_avg", F.col("salary") - F.col("dept_avg_salary"))
print("========== top earner per department ==========")
df.filter(F.col("dept_salary_rank") == 1) \
  .select("department", "name", "salary", "dept_avg_salary", "vs_dept_avg") \
  .show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : pivot - headcount by state and emp_status
# ----------------------------------------------------------------------------
print("========== state x status pivot ==========")
df.groupBy("state").pivot("emp_status").count().orderBy("state").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : spark.sql - top 3 paid ACTIVE employees per department
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("emp")
print("========== top 3 active per dept (SQL) ==========")
spark.sql("""
    SELECT department, name, salary, rating, rnk FROM (
        SELECT department, name, salary, rating,
               ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rnk
        FROM emp
        WHERE emp_status = 'Active'
    )
    WHERE rnk <= 3
    ORDER BY department, rnk
""").show(40, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 8 (HARD) : write the clean, enriched data out as parquet + csv
# ----------------------------------------------------------------------------
final = df.select("emp_id", "name", "age_calc", "department", "job_title",
                  "salary", "salary_band", "tenure_years", "rating",
                  "emp_status", "state", "data_quality")
final.coalesce(1).write.mode("overwrite").option("header", True) \
     .csv("D:/bigdata/pysparkcode/output/employees_clean_csv")
final.write.mode("overwrite").parquet("D:/bigdata/pysparkcode/output/employees_clean_parquet")
print("saved enriched employee data (csv + parquet)")

spark.stop()
