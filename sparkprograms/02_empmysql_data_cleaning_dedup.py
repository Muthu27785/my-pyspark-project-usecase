# ============================================================================
# 02 - DATA CLEANING : trim, type fix, duplicates, bad values
# Dataset : D:/bigdata/drivers/empmysql.csv
#           (empno, ename, job, mgr, hiredate, sal, comm, deptno)
# Topic   : Fixing messy columns - spaces in numbers, null names, dup rows
#
# NOTE : This file mixes DataFrame API and spark.sql so students see both.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("empmysql_cleaning").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# read everything as string first, then fix types ourselves (safer with dirty data)
df = spark.read.csv("D:/bigdata/drivers/empmysql.csv", header=True, inferSchema=False)

print("========== RAW ==========")
df.show(truncate=False)
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : trim spaces from every string column
# ----------------------------------------------------------------------------
# The comm column has values like "0 " with a trailing space.
for c in df.columns:
    df = df.withColumn(c, F.trim(F.col(c)))
print("========== after trim ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : cast number columns to proper types
# ----------------------------------------------------------------------------
df = (df
      .withColumn("empno",  F.col("empno").cast("int"))
      .withColumn("mgr",    F.col("mgr").cast("int"))
      .withColumn("sal",    F.col("sal").cast("int"))
      .withColumn("comm",   F.col("comm").cast("int"))
      .withColumn("deptno", F.col("deptno").cast("int")))
df.printSchema()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : replace missing ename with 'NO NAME'
# ----------------------------------------------------------------------------
# empno 7788 has empty ename.
df = df.na.fill({"ename": "NO NAME"})
# comm is null for some (PRESIDENT) -> commission of 0
df = df.na.fill({"comm": 0})
print("========== nulls filled ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : find duplicate empno (same id twice)
# ----------------------------------------------------------------------------
print("========== duplicate empno ==========")
df.groupBy("empno").count().filter(F.col("count") > 1).show()

# keep only the first record for each empno
df_dedup = df.dropDuplicates(["empno"])
print("rows after dedup on empno =", df_dedup.count())


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : total salary + commission, flag high earners
# ----------------------------------------------------------------------------
df_pay = df_dedup.withColumn("total_pay", F.col("sal") + F.col("comm"))
df_pay = df_pay.withColumn(
    "earner_type",
    F.when(F.col("total_pay") >= 3000, "HIGH")
     .when(F.col("total_pay") >= 1500, "MEDIUM")
     .otherwise("LOW")
)
print("========== pay with category ==========")
df_pay.select("empno", "ename", "sal", "comm", "total_pay", "earner_type").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : same result using spark.sql
# ----------------------------------------------------------------------------
# register the cleaned dataframe as a temp table so we can run SQL on it
df_dedup.createOrReplaceTempView("emp")

result = spark.sql("""
    SELECT deptno,
           COUNT(*)          AS emp_count,
           ROUND(AVG(sal),2) AS avg_salary,
           MAX(sal)          AS max_salary,
           SUM(sal + comm)   AS total_payout
    FROM emp
    GROUP BY deptno
    ORDER BY deptno
""")
print("========== dept summary (SQL) ==========")
result.show()

spark.stop()
