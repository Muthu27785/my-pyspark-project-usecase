from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
data = "D:\\bigdata\\drivers\\csv_delimiter_atdoller.txt"

# ------------------------------------------------------------------------------
# RECOMMENDED FIX for true multi-character delimiter '@$'
# Spark CSV can't parse multi-char separators natively, so we read raw text and split.
# ------------------------------------------------------------------------------
raw = spark.read.text(data)                                 # Read lines into a single 'value' column
raw_clean = raw.where(col("value").contains("@$"))          # Keep only lines that look like our rows

header_line = raw_clean.first()[0]                          # Grab header (first valid line)
cols = header_line.split("@$")                              # Split header to get column names

rows = raw_clean.where(col("value") != header_line)         # Exclude header from data
parts = split(col("value"), "@\\$")                         # Split by regex '@$' (escape $)

# Optional: define and enforce schema for stability
schema = StructType([
    StructField("empid", IntegerType(), True),
    StructField("empName", StringType(), True),
    StructField("dept", StringType(), True)
])
df=spark.read.csv(data,header=True,inferSchema=True,sep="@$")
df.show()
# Build the DataFrame with proper types and drop malformed rows (size==3)
'''df_fixed = rows.select(
    parts.getItem(0).cast(IntegerType()).alias("empid"),
    parts.getItem(1).alias("empName"),
    parts.getItem(2).alias("dept")
).where(size(parts) == 3)                                   # keep only well-formed lines

# Show the corrected parse (now '@$' truly acts as the separator)
df_fixed.printSchema()
df_fixed.show()'''