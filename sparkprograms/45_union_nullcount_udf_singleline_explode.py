# ============================================================================
# 45 - union vs unionByName + null-count + UDF + single-line record explode
#       (mirrors several small usecases from your dataframe-functions doc)
# Data  : built in-code with createDataFrame + a one-line packed string
# Topic : createDataFrame, union (by position) vs unionByName(allowMissingColumns),
#         null count for ALL columns (list comprehension), python UDF (import re),
#         explode a single packed line into rows
# ============================================================================

import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, udf, regexp_replace, split, explode
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("union_null_udf").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# PART A : union() vs unionByName()
# ============================================================================
df1 = spark.createDataFrame([(1, "venu", "Male", "hyd"), (2, "jyothi", "Female", "del")],
                            ["id", "name", "gender", "city"])
df2 = spark.createDataFrame([(1, "venu", "Male", 1111), (3, "anu", "Female", 3333)],
                            ["id", "name", "gender", "mobile"])
print("========== df1 =========="); df1.show()
print("========== df2 (last col is mobile, not city) =========="); df2.show()

# union() matches by POSITION -> city and mobile get mixed up (wrong!)
print("========== union() - by position (WRONG mix) ==========")
df1.union(df2).show()

# unionByName(allowMissingColumns=True) matches by NAME, fills missing with null
print("========== unionByName(allowMissingColumns=True) - correct ==========")
df1.unionByName(df2, allowMissingColumns=True).show()


# ============================================================================
# PART B : count nulls in EVERY column (one line, list comprehension)
# ============================================================================
data = [(1, "A", 23), (2, "B", None), (3, "C", 56), (4, None, None), (5, None, None)]
dfn = spark.createDataFrame(data, ["ID", "Name", "Age"])
print("========== data with nulls =========="); dfn.show()

print("========== null count per column ==========")
dfn.select(*[count(when(col(c).isNull(), c)).alias(c) for c in dfn.columns]).show()


# ============================================================================
# PART C : python UDF (import re) to remove special characters
# ============================================================================
dsc = spark.createDataFrame([("John!", 25), ("Al#ce", 30), ("Bob@123", 35)], ["Name", "Age"])

def remove_special(text):
    if text:
        return re.sub(r"[^a-zA-Z0-9 ]", "", text)   # keep letters/digits/space
    return None

clean_udf = udf(remove_special, StringType())
print("========== UDF clean names ==========")
dsc.withColumn("clean_name", clean_udf(col("Name"))).show()


# ============================================================================
# PART D : explode ONE packed line into many rows
# ============================================================================
# raw = "1-venu-12-2-Balu-23-3-Chiru-34-4-David-15"
# every 3 dashes is one record (id-name-age). We insert a separator, split, explode.
raw = spark.createDataFrame([("1-venu-12-2-Balu-23-3-Chiru-34-4-David-15",)], ["value"])

# after every 3rd "-" put a ",," marker, then split on it -> one chunk per record
step1 = raw.withColumn("marked", regexp_replace("value", r"((?:[^-]+-){2}[^-]+)-", "$1,,"))
step2 = step1.withColumn("rec", explode(split(col("marked"), ",,")))
step3 = (step2
    .withColumn("ID",   split(col("rec"), "-").getItem(0))
    .withColumn("Name", split(col("rec"), "-").getItem(1))
    .withColumn("Age",  split(col("rec"), "-").getItem(2))
    .select("ID", "Name", "Age"))
print("========== single line exploded into rows ==========")
step3.show(truncate=False)

spark.stop()
