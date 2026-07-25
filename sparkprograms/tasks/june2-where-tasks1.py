from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()

csv_path = "D:\\bigdata\\drivers\\asl.csv"

# Load the CSV with header and schema inference
df = spark.read.csv(csv_path, header=True, inferSchema=True)

# ----------------------------------------------------------------------
# Row-level filters — WHEN & WHY to use each one
# ----------------------------------------------------------------------

# 1) Equality match on a column (single value)
res = df.where(col("city") == "hyd")
# WHEN: You want rows where a column equals an exact value.
# WHY: Fast, simple exact filter using an explicit column expression.
res.show()

# 2) Equality using dot-column syntax (identical result)
res = df.where(df.city == "hyd")
# WHEN: Same as #1; alternative style some find more readable.
# WHY: Avoids importing col(); handy in quick, exploratory code.
res.show()

# 3) Multiple conditions with AND
res = df.where((df.city == "hyd") & (df.age >= 30))
# WHEN: Need rows that satisfy BOTH conditions.
# WHY: Narrow the selection (city is hyd AND age ≥ 30).
res.show()

# 4) Multiple conditions with OR
res = df.where((df.city == "hyd") | (df.age >= 50))
# WHEN: Keep rows that satisfy EITHER condition.
# WHY: Broaden the selection (hyd OR age ≥ 50).
res.show()

# 5) Negation (NOT)
res = df.where(~(df.age > 20))
# WHEN: Exclude rows matching a condition.
# WHY: Cleaner than rewriting the opposite explicitly (age ≤ 20).
res.show()

# 6) Range check with BETWEEN (inclusive)
res = df.where(col("age").between(20, 30))
# WHEN: Filter values within an inclusive range (20 ≤ age ≤ 30).
# WHY: Clear, concise syntax for numeric ranges.
res.show()

# 7) IN-list membership on the same column
res = df.where(df.city.isin(["hyd", "mas", "blr"]))
# WHEN: Match MULTIPLE allowed values in one column (e.g., city).
# WHY: Cleaner than chaining many ORs; easier to maintain.
res.show()

# 8) SQL LIKE pattern (percent = any-length wildcard)
res = df.where(df.city.like("%d"))
# WHEN: Simple wildcard matching (ends with 'd' here).
# WHY: Quick pattern checks without full regex; mirrors SQL semantics.
res.show()

# 9) Startswith (prefix match)
res = df.where(df.city.startswith("b"))
# WHEN: Need strings that begin with a prefix.
# WHY: More readable than like('b%') and uses optimized functions.
res.show()

# 10) Endswith (suffix match)
res = df.where(df.city.endswith("s"))
# WHEN: Need strings that end with a suffix.
# WHY: Readable alternative to like('%s').
res.show()

# 11) Contains (substring match)
res = df.where(df.city.contains("s"))
# WHEN: Need rows where a substring occurs anywhere in the text.
# WHY: Convenient substring search without regex.
res.show()

# ----------------------------------------------------------------------
# Aggregations — city-level totals and averages (for completeness)
# ----------------------------------------------------------------------
res = df.groupBy("city").agg(
    sum("age").alias("total_age"),
    avg("age").alias("avg_age")
)
# WHEN: Compute metrics per group (per city here).
# WHY: Summaries for reporting, validation, or downstream joins.
res.show()
