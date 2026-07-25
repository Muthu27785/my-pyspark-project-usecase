"""
PySpark Joins - All Use Cases (DataFrame API + Spark SQL)
Datasets:
  asl.csv -> name, age, city        (profile/master data)
  nep.csv -> name, email, phone     (contact data, has 2 malformed rows dropped on read)

Join key: "name"  (original script used "id" which does not exist in either file - fixed here)

Spark join `how` parameter accepts these values (aliases grouped - same behavior):
  1. inner                                          -> matched rows only
  2. cross                                           -> cartesian product (no key match needed)
  3. outer | full | fullouter | full_outer           -> all rows from both sides
  4. left | leftouter | left_outer                   -> all rows from left + matched right
  5. right | rightouter | right_outer                -> all rows from right + matched left
  6. semi | leftsemi | left_semi                     -> left rows that HAVE a match (left columns only)
  7. anti | leftanti | left_anti                     -> left rows that have NO match (left columns only)

Plus, beyond the `how` parameter:
  8. Self join                -> join a dataframe to itself (asl vs asl)
  9. Multi-column / composite -> join condition on 2+ columns instead of 1
  10. Non-equi (range) join   -> join condition uses <, >, BETWEEN instead of "="
  11. Join-list syntax        -> df.join(other, ["col1","col2"], how) - auto-dedupes key columns
  12. Broadcast join hint     -> force small side to broadcast, skips shuffle

NOTE: asl and nep only share ONE column ("name"), so a genuine two-table
multi-column join (e.g. name + city) is not possible with the current
nep.csv (it has no city). If you want to see that live, add a "city"
column to nep.csv with values matching asl. Until then, section 9 below
demonstrates multi-column joins using a self-join on asl (name + city).
"""

from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()

# ---------- Load asl (profile) data ----------
adata = r"D:\bigdata\drivers\asl.csv"
adf = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(adata)

# ---------- Load nep (contact) data ----------
ndata = r"D:\bigdata\drivers\nep.csv"
ndf = spark.read.format("csv").option("mode", "DROPMALFORMED").option("header", "true").option("inferSchema", "true").load(ndata)

adf.show(5)
ndf.show(5)

# Register temp views so we can also write the same joins in Spark SQL
adf.createOrReplaceTempView("asl_view")
ndf.createOrReplaceTempView("nep_view")


# ============================================================
# 1. INNER JOIN  (aliases: "inner")
# Use case: keep only names that exist in BOTH asl and nep -
# e.g. build a combined profile+contact record, but only for
# people we have complete data for. Rows with no match on
# either side are dropped. Note: asl has duplicate names
# (anu, jyo, akash, abhi) so those will fan-out to multiple
# output rows here.
# ============================================================
print("inner join between asl and nep data")
inner_df = adf.join(ndf, adf["name"] == ndf["name"], "inner")
inner_df.show()

print("inner join between asl and nep data - spark sql")
inner_sql = spark.sql("""
    SELECT a.*, n.email, n.phone
    FROM asl_view a
    INNER JOIN nep_view n
    ON a.name = n.name
""")
inner_sql.show()


# ============================================================
# 2. CROSS JOIN  (alias: "cross")
# Use case: cartesian product - every asl row paired with every
# nep row, no key condition required. Rarely used on real data
# (row count = len(asl) * len(nep), explodes fast). Useful for
# generating all possible combinations, e.g. test-pairing matrices,
# seat/slot assignment candidates. Use with caution on big tables.
# ============================================================
print("cross join between asl and nep data")
cross_df = adf.crossJoin(ndf)
cross_df.show()

print("cross join between asl and nep data - spark sql")
cross_sql = spark.sql("""
    SELECT a.*, n.*
    FROM asl_view a
    CROSS JOIN nep_view n
""")
cross_sql.show()


# ============================================================
# 3. FULL OUTER JOIN  (aliases: "outer", "full", "fullouter", "full_outer")
# Use case: data reconciliation between two systems - keep every
# row from asl AND every row from nep, matched where name lines
# up, NULLs filled in on whichever side has no match. Lets you
# spot both "profile without contact" and "contact without profile"
# in a single result set.
# ============================================================
print("full outer join between asl and nep data")
full_outer_df = adf.join(ndf, adf["name"] == ndf["name"], "full_outer")
full_outer_df.show()

print("full outer join between asl and nep data - spark sql")
full_outer_sql = spark.sql("""
    SELECT a.*, n.email, n.phone
    FROM asl_view a
    FULL OUTER JOIN nep_view n
    ON a.name = n.name
""")
full_outer_sql.show()


# ============================================================
# 4. LEFT OUTER JOIN  (aliases: "left", "leftouter", "left_outer")
# Use case: enrich asl (primary/master dataset) with contact info
# from nep WITHOUT losing any asl record. Names with no nep match
# get NULL email/phone - good when asl is the source of truth and
# nep is a "nice to have" lookup.
# ============================================================
print("left outer join between asl and nep data")
left_df = adf.join(ndf, adf["name"] == ndf["name"], "left_outer")
left_df.show()

print("left outer join between asl and nep data - spark sql")
left_sql = spark.sql("""
    SELECT a.*, n.email, n.phone
    FROM asl_view a
    LEFT OUTER JOIN nep_view n
    ON a.name = n.name
""")
left_sql.show()


# ============================================================
# 5. RIGHT OUTER JOIN  (aliases: "right", "rightouter", "right_outer")
# Use case: mirror of left join - keep every nep (contact) record
# and attach asl profile data where it exists. Good when nep is
# the source of truth (e.g. contact list you must not drop) and
# asl profile info is optional enrichment.
# ============================================================
print("right outer join between asl and nep data")
right_df = adf.join(ndf, adf["name"] == ndf["name"], "right_outer")
right_df.show()

print("right outer join between asl and nep data - spark sql")
right_sql = spark.sql("""
    SELECT n.*, a.age, a.city
    FROM asl_view a
    RIGHT OUTER JOIN nep_view n
    ON a.name = n.name
""")
right_sql.show()


# ============================================================
# 6. LEFT SEMI JOIN  (aliases: "semi", "leftsemi", "left_semi")
# Use case: membership filter - return asl rows where a matching
# name EXISTS in nep, but only asl's own columns (no nep columns
# added, no row duplication even if nep has multiple matches).
# Equivalent to a WHERE EXISTS subquery / SQL IN filter. Good for
# "only keep profiles that also have contact info on file" without
# actually needing the contact columns.
# ============================================================
print("left semi join between asl and nep data")
semi_df = adf.join(ndf, adf["name"] == ndf["name"], "left_semi")
semi_df.show()

print("left semi join between asl and nep data - spark sql")
semi_sql = spark.sql("""
    SELECT a.*
    FROM asl_view a
    LEFT SEMI JOIN nep_view n
    ON a.name = n.name
""")
semi_sql.show()


# ============================================================
# 7. LEFT ANTI JOIN  (aliases: "anti", "leftanti", "left_anti")
# Use case: gap analysis - return asl rows where NO matching name
# exists in nep. Opposite of semi join. Great for finding data
# quality issues, e.g. "which profiles are missing email/phone
# in the contact system" or NULL/blank names in asl that never
# match anything.
# ============================================================
print("left anti join between asl and nep data")
anti_df = adf.join(ndf, adf["name"] == ndf["name"], "left_anti")
anti_df.show()

print("left anti join between asl and nep data - spark sql")
anti_sql = spark.sql("""
    SELECT a.*
    FROM asl_view a
    LEFT ANTI JOIN nep_view n
    ON a.name = n.name
""")
anti_sql.show()


# ============================================================
# 8. SELF JOIN  (join asl to itself, single column key)
# Use case: duplicate/entity-resolution check - asl has repeat
# names (anu, jyo, akash, abhi) entered more than once. Self
# join on "name" (with a row-id tiebreak so we don't match a
# row to itself and don't get mirrored pairs A-B / B-A twice)
# surfaces those duplicate people so you can review/merge them.
# ============================================================
print("self join on asl data - find duplicate name entries")
a1 = adf.withColumn("rid", monotonically_increasing_id())
dup_df = a1.alias("x").join(
    a1.alias("y"),
    (col("x.name") == col("y.name")) & (col("x.rid") < col("y.rid")),
    "inner"
).select(
    col("x.name").alias("name"),
    col("x.age").alias("age_1"), col("x.city").alias("city_1"),
    col("y.age").alias("age_2"), col("y.city").alias("city_2")
)
dup_df.show()

print("self join on asl data - find duplicate name entries - spark sql")
a1.createOrReplaceTempView("asl_rid_view")
dup_sql = spark.sql("""
    SELECT x.name, x.age AS age_1, x.city AS city_1, y.age AS age_2, y.city AS city_2
    FROM asl_rid_view x
    JOIN asl_rid_view y
    ON x.name = y.name AND x.rid < y.rid
""")
dup_sql.show()


# ============================================================
# 9. MULTI-COLUMN (COMPOSITE KEY) JOIN
# Use case: a single column can produce false-positive matches
# (e.g. "akash" appears twice with DIFFERENT cities - nyc and
# del - those are arguably two different people, not a dup).
# Adding city to the join condition tightens the match to
# "same name AND same city" - true duplicates only. Compare this
# result to section 8: the akash pair disappears here because
# its cities differ, while anu/jyo/abhi (same name + same city)
# still show up.
# asl & nep only share "name", so this composite-key example
# uses asl joined to itself. To see a real multi-column join
# BETWEEN asl and nep, add a "city" column to nep.csv and change
# the condition to (a.name==n.name) & (a.city==n.city).
# ============================================================
print("multi-column self join on asl data - name + city composite key")
composite_df = a1.alias("x").join(
    a1.alias("y"),
    (col("x.name") == col("y.name")) & (col("x.city") == col("y.city")) & (col("x.rid") < col("y.rid")),
    "inner"
).select(
    col("x.name").alias("name"), col("x.city").alias("city"),
    col("x.age").alias("age_1"), col("y.age").alias("age_2")
)
composite_df.show()

print("multi-column self join on asl data - spark sql")
composite_sql = spark.sql("""
    SELECT x.name, x.city, x.age AS age_1, y.age AS age_2
    FROM asl_rid_view x
    JOIN asl_rid_view y
    ON x.name = y.name AND x.city = y.city AND x.rid < y.rid
""")
composite_sql.show()


# ============================================================
# 10. NON-EQUI (RANGE) JOIN
# Use case: match rows using <, >, BETWEEN instead of "=". Here:
# same city, different person, age within 5 years of each other -
# e.g. suggesting local peers of similar age (meetup grouping,
# cohort analysis) rather than an exact-match lookup. Non-equi
# joins can be expensive (no hash join possible, often a
# broadcast nested-loop) so keep tables small or filter first.
# ============================================================
print("non-equi self join on asl data - same city, age within 5 years")
range_df = a1.alias("x").join(
    a1.alias("y"),
    (col("x.city") == col("y.city")) &
    (col("x.name") != col("y.name")) &
    (abs(col("x.age") - col("y.age")) <= 5) &
    (col("x.rid") < col("y.rid")),
    "inner"
).select(
    col("x.name").alias("name_1"), col("x.age").alias("age_1"),
    col("y.name").alias("name_2"), col("y.age").alias("age_2"),
    col("x.city").alias("city")
)
range_df.show()

print("non-equi self join on asl data - spark sql")
range_sql = spark.sql("""
    SELECT x.name AS name_1, x.age AS age_1, y.name AS name_2, y.age AS age_2, x.city
    FROM asl_rid_view x
    JOIN asl_rid_view y
    ON x.city = y.city
    AND x.name != y.name
    AND ABS(x.age - y.age) <= 5
    AND x.rid < y.rid
""")
range_sql.show()


# ============================================================
# 11. JOIN-LIST SYNTAX  (df.join(other, [cols], how))
# Use case: when the join key column has the SAME NAME on both
# sides, passing a list of column names (instead of an explicit
# a["name"]==b["name"] condition) makes Spark auto-dedupe the key
# column in the output - no ambiguous-column errors, no need to
# .drop() a duplicate "name" column afterward. This is also the
# natural way to extend to a multi-column key once nep.csv has a
# second shared column: adf.join(ndf, ["name","city"], "inner").
# ============================================================
print("join-list syntax between asl and nep data (single shared key)")
list_join_df = adf.join(ndf, ["name"], "inner")
list_join_df.show()

print("join-list syntax between asl and nep data - spark sql (USING clause)")
list_join_sql = spark.sql("""
    SELECT *
    FROM asl_view
    INNER JOIN nep_view
    USING (name)
""")
list_join_sql.show()


# ============================================================
# 12. BROADCAST JOIN HINT
# Use case: performance optimization. nep (51 rows) is tiny
# compared to a real-world asl. Broadcasting the small side ships
# a full copy of nep to every executor so Spark can do the join
# locally with NO shuffle of the (potentially huge) asl side.
# Spark auto-broadcasts tables under spark.sql.autoBroadcastJoinThreshold
# (default 10MB) anyway, but an explicit hint documents intent and
# guarantees the plan even if the size estimate is off.
# ============================================================
print("broadcast join between asl and nep data (perf hint)")
broadcast_df = adf.join(broadcast(ndf), adf["name"] == ndf["name"], "inner")
broadcast_df.explain()
broadcast_df.show()

print("broadcast join between asl and nep data - spark sql")
broadcast_sql = spark.sql("""
    SELECT /*+ BROADCAST(n) */ a.*, n.email, n.phone
    FROM asl_view a
    INNER JOIN nep_view n
    ON a.name = n.name
""")
broadcast_sql.explain()
broadcast_sql.show()

spark.stop()
