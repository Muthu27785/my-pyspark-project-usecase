# ============================================================================
# 41 - from_json / to_json / to_csv / struct  (mirrors your doc)
# Datasets: D:/bigdata/drivers/multi_csv_jsoncolumn_data.txt (a JSON column)
#           D:/bigdata/drivers/donations_new_tx.csv (pack all cols to json/csv)
# Topic   : from_json (json string -> struct -> flat columns),
#           to_json / to_csv (columns -> one packed column),
#           get_json_object, schema as DDL string
#
# Some apps store a whole record as a JSON STRING inside one CSV column.
# You must parse it into a real struct before you can query the inner keys.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, to_csv, struct, get_json_object

spark = SparkSession.builder.appName("from_to_json").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# PART A : from_json - a CSV where one column ("all") holds JSON text
# ============================================================================
df = spark.read.csv("D:/bigdata/drivers/multi_csv_jsoncolumn_data.txt",
                    header=True, inferSchema=True)
print("========== RAW (the 'all' column is json text) ==========")
df.show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 1 : describe the JSON shape as a DDL string schema
# ----------------------------------------------------------------------------
json_schema = "Name STRING, Age INT, Gender STRING, Country STRING, `Date of Birth` STRING, Active BOOLEAN"

# ----------------------------------------------------------------------------
# STEP 2 : from_json -> struct, then .* to explode struct into flat columns
# ----------------------------------------------------------------------------
parsed = (df
    .withColumn("js", from_json(col("all"), json_schema))
    .select("Name", "Age", "js.*"))     # js.* flattens the struct
print("========== parsed json column ==========")
parsed.show(truncate=False)


# ----------------------------------------------------------------------------
# STEP 3 : quick single-key read without full parse (get_json_object)
# ----------------------------------------------------------------------------
one_key = df.withColumn("inner_country", get_json_object(col("all"), "$.Country"))
print("========== get_json_object single key ==========")
one_key.select("Name", "inner_country").show(truncate=False)


# ============================================================================
# PART B : to_json / to_csv - pack many columns into ONE column
# ============================================================================
don = spark.read.csv("D:/bigdata/drivers/donations_new_tx.csv", header=True, inferSchema=True)
don = don.na.drop(subset=["name"])
print("========== donations raw ==========")
don.show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 4 : bundle ALL columns into a json string column
# ----------------------------------------------------------------------------
sch = struct(*[col(c) for c in don.columns])
don_json = don.withColumn("all_cols_json", to_json(sch))
print("========== all columns as json ==========")
don_json.show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 5 : same idea but as CSV text (to_csv)
# ----------------------------------------------------------------------------
don_csv = don.withColumn("all_cols_csv", to_csv(sch))
print("========== all columns as csv text ==========")
don_csv.show(4, truncate=False)


# ----------------------------------------------------------------------------
# STEP 6 : build a nested struct of chosen columns then emit json
# ----------------------------------------------------------------------------
nested = don.select(
    "name",
    to_json(struct("dt", "amount")).alias("txn_json")
)
print("========== nested struct -> json ==========")
nested.show(6, truncate=False)

spark.stop()
