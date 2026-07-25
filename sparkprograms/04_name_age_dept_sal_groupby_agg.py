# ============================================================================
# 04 - GROUP BY and AGGREGATIONS
# Dataset : D:/bigdata/drivers/name_age_dept_sal.csv (id, name, age, dept, sal)
# Topic   : groupBy, agg, count, sum, avg, min, max, filter (HAVING)
#
# GROUP BY IDEA : squeeze many rows into ONE row per group and summarise them.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("dept_groupby").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/name_age_dept_sal.csv", header=True, inferSchema=True)
print("========== DATA ==========")
df.show(5)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : how many employees in each department
# ----------------------------------------------------------------------------
print("========== count per dept ==========")
df.groupBy("dept").count().show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : average salary per department
# ----------------------------------------------------------------------------
print("========== avg salary per dept ==========")
df.groupBy("dept").agg(F.round(F.avg("sal"), 2).alias("avg_sal")).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : many aggregations in ONE go
# ----------------------------------------------------------------------------
# Give each result a clear alias so the column names are readable.
print("========== full dept summary ==========")
summary = df.groupBy("dept").agg(
    F.count("*").alias("emp_count"),
    F.round(F.avg("sal"), 0).alias("avg_sal"),
    F.min("sal").alias("min_sal"),
    F.max("sal").alias("max_sal"),
    F.sum("sal").alias("total_sal"),
    F.round(F.avg("age"), 1).alias("avg_age"),
)
summary.orderBy(F.col("total_sal").desc()).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : HAVING style filter (filter AFTER grouping)
# ----------------------------------------------------------------------------
# Departments whose average salary is above 80000.
print("========== depts with avg salary > 80000 ==========")
summary.filter(F.col("avg_sal") > 80000).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : group by TWO columns (dept + age bucket)
# ----------------------------------------------------------------------------
# First make an age-band column, then group by dept and band.
df_band = df.withColumn(
    "age_band",
    F.when(F.col("age") < 30, "20s")
     .when(F.col("age") < 40, "30s")
     .when(F.col("age") < 50, "40s")
     .otherwise("50+")
)
print("========== count by dept + age band ==========")
df_band.groupBy("dept", "age_band").count().orderBy("dept", "age_band").show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : count DISTINCT names per department
# ----------------------------------------------------------------------------
print("========== distinct names per dept ==========")
df.groupBy("dept").agg(F.countDistinct("name").alias("distinct_names")).show()


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : same summary via spark.sql + GROUPING with ROLLUP
# ----------------------------------------------------------------------------
df.createOrReplaceTempView("emp")
print("========== dept summary (SQL) ==========")
spark.sql("""
    SELECT dept,
           COUNT(*)          AS emp_count,
           ROUND(AVG(sal),0) AS avg_sal,
           SUM(sal)          AS total_sal
    FROM emp
    GROUP BY dept
    HAVING AVG(sal) > 70000
    ORDER BY total_sal DESC
""").show()

# ROLLUP adds a grand-total row (dept = null) at the bottom.
print("========== rollup total ==========")
spark.sql("""
    SELECT dept, SUM(sal) AS total_sal
    FROM emp
    GROUP BY ROLLUP(dept)
    ORDER BY dept NULLS LAST
""").show()

spark.stop()
