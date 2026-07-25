# ============================================================================
# 30 - TSV (tab separated) file + LAG / LEAD + date maths + UTC timestamp
# Dataset : D:/bigdata/drivers/employee_tenure_loans.tsv  (delimiter = TAB)
#           emp_id, name, join_date, dob, loan_start_date, emi_amount,
#           tenure_months, dept, city
# Topic   : sep='\t', to_date, add_months, lag/lead over dept, EMI schedule
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("tsv_loans").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# TAB separated -> option sep = "\t"
df = spark.read.option("header", True).option("sep", "\t").option("inferSchema", True) \
              .csv("D:/bigdata/drivers/employee_tenure_loans.tsv")
print("========== DATA ==========")
df.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : parse all three date columns
# ----------------------------------------------------------------------------
for c in ["join_date", "dob", "loan_start_date"]:
    df = df.withColumn(c, F.to_date(c, "yyyy-MM-dd"))


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : loan END date + total loan value (emi * months)
# ----------------------------------------------------------------------------
df = df.withColumn("loan_end_date", F.add_months("loan_start_date", F.col("tenure_months"))) \
       .withColumn("total_loan_value", F.col("emi_amount") * F.col("tenure_months"))
print("========== loan schedule ==========")
df.select("name", "loan_start_date", "tenure_months", "loan_end_date",
          "emi_amount", "total_loan_value").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : tenure with company (years) + age
# ----------------------------------------------------------------------------
df = df.withColumn("service_years",
                   F.round(F.datediff(F.current_date(), F.col("join_date")) / 365.25, 1)) \
       .withColumn("age",
                   F.floor(F.months_between(F.current_date(), F.col("dob")) / 12))
print("========== service + age ==========")
df.select("name", "join_date", "service_years", "age").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : LAG / LEAD - compare EMI to next person in the dept
# ----------------------------------------------------------------------------
# Within each dept, order by emi; lag = previous person's emi, lead = next.
w = Window.partitionBy("dept").orderBy(F.col("emi_amount").desc())
df = df.withColumn("prev_emi", F.lag("emi_amount").over(w)) \
       .withColumn("next_emi", F.lead("emi_amount").over(w)) \
       .withColumn("diff_from_prev", F.col("emi_amount") - F.col("prev_emi"))
print("========== lag / lead of EMI within dept ==========")
df.select("dept", "name", "emi_amount", "prev_emi", "next_emi", "diff_from_prev") \
  .orderBy("dept", F.col("emi_amount").desc()).show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : highest EMI payer per department (rank)
# ----------------------------------------------------------------------------
df = df.withColumn("emi_rank", F.dense_rank().over(w))
print("========== top EMI payer per dept ==========")
df.filter(F.col("emi_rank") == 1).select("dept", "name", "emi_amount").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : stamp each row with a UTC processing timestamp
# ----------------------------------------------------------------------------
# current_timestamp() is the machine's local time. to_utc_timestamp converts
# an IST (Asia/Kolkata) reading into UTC for consistent logging across regions.
df = df.withColumn("processed_local", F.current_timestamp()) \
       .withColumn("processed_utc",
                   F.to_utc_timestamp(F.current_timestamp(), "Asia/Kolkata"))
print("========== processing timestamps (local vs UTC) ==========")
df.select("emp_id", "processed_local", "processed_utc").show(3, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : department loan book summary
# ----------------------------------------------------------------------------
print("========== dept loan book ==========")
df.groupBy("dept").agg(
    F.count("*").alias("borrowers"),
    F.sum("total_loan_value").alias("total_book"),
    F.round(F.avg("emi_amount"), 0).alias("avg_emi"),
).orderBy(F.col("total_book").desc()).show()

spark.stop()
