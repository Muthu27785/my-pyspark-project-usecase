from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
# ------------------------------------------------------------------------------
# PART A: Reading the '@$' delimited file (and why sep='@$' is tricky)
# ------------------------------------------------------------------------------

# Path to the multi-character delimited file
data = "D:\\bigdata\\drivers\\csv_delimiter_atdoller.txt"

# --- QUICK TRY (matches your original call) ------------------------------------
# header="true"      -> tells Spark the first row is column names
# inferSchema="true" -> Spark scans data to guess types (handy for quick start)
# sep="@$"           -> ⚠️ Spark CSV uses a **single character** delimiter; it will only use '@'
# mode="DROPMALFORMED" -> drop lines that don't match the expected number of fields
df = (spark.read.format("csv").option("header", "true").option("inferSchema", "true").option("sep", "@$").option("mode", "DROPMALFORMED").load(data))

# WHY use header/inferSchema
# /sep/mode here?
# - header: first line contains column names (empid, empName, dept)
# - inferSchema: auto-detects numeric vs string types so you don't manually cast
# - sep: intended field boundary; BUT only the first character is honored ('@'), not '@$'
# - mode:
#   * PERMISSIVE (default): keep corrupted rows in _corrupt_record
#   * DROPMALFORMED: drop malformed rows entirely (used here)
#   * FAILFAST: stop immediately if a malformed row is found (strictest)

df.printSchema()     # Inspect inferred schema (useful to confirm types)
df.show()
# ------------------------------------------------------------------------------
# PART A: Reading the '@$' delimited file (and why sep='@$' is tricky)
# ------------------------------------------------------------------------------

# Path to the multi-character delimited file
data = "D:\\bigdata\\drivers\\csv_delimiter_atdoller.txt"

# --- QUICK TRY (matches your original call) ------------------------------------
# header="true"      -> tells Spark the first row is column names
# inferSchema="true" -> Spark scans data to guess types (handy for quick start)
# sep="@$"           -> ⚠️ Spark CSV uses a **single character** delimiter; it will only use '@'
# mode="DROPMALFORMED" -> drop lines that don't match the expected number of fields
df = (spark.read.format("csv").option("header", "true").option("inferSchema", "true").option("sep", "@$").option("mode", "DROPMALFORMED").load(data))

# WHY use header/inferSchema/sep/mode here?
# - header: first line contains column names (empid, empName, dept)
# - inferSchema: auto-detects numeric vs string types so you don't manually cast
# - sep: intended field boundary; BUT only the first character is honored ('@'), not '@$'
# - mode:
#   * PERMISSIVE (default): keep corrupted rows in _corrupt_record
#   * DROPMALFORMED: drop malformed rows entirely (used here)
#   * FAILFAST: stop immediately if a malformed row is found (strictest)

df.printSchema()     # Inspect inferred schema (useful to confirm types)
df.show()
