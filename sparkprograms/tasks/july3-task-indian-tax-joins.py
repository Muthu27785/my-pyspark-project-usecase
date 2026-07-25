"""
PySpark Joins - India National Tax vs Telangana State Tax (classroom assignment)
Datasets:
  india_national_taxes.csv     -> tax_id, tax_name, tax_category, tax_type, levied_by,
                                   tax_rate_percent, hsn_sac_code, applicable_on,
                                   effective_date, is_active   (56 rows, 27 categories)
  telangana_state_taxes.csv    -> tax_id, tax_name, tax_category, tax_type, levied_by,
                                   tax_rate_percent, applicable_on, state,
                                   effective_date, is_active   (58 rows, 26 categories)

Join key: "tax_category"

Category design (by construction):
  15 categories common to BOTH files   -> Petrol, Diesel, Gold, Alcohol,
        Vehicle Registration, Property, Professional Tax, Entertainment,
        Electricity Duty, Stamp Duty, Land Registration, Water Cess,
        Mining Royalty, Tobacco, Luxury Goods
  12 categories ONLY in india file     -> Customs Duty, Anti-Dumping Duty,
        Export Duty, Corporate Tax, Income Tax, Securities Transaction Tax,
        GST (Central), Shipping, Digital Tax, Wealth Tax, Agriculture, Import Duty
  11 categories ONLY in telangana file -> Toddy Tax, Road Development Cess,
        Building Permission Fee, Agriculture Market Cess, Municipal Advertisement Tax,
        Entry Tax, Profession Tax Cess, NALA Tax, Welfare Cess, Fire Service Cess,
        Vacant Land Tax

IMPORTANT DATA QUIRK: tax_rate_percent is NOT always a percentage. Some rows are
flat INR amounts (e.g. "Professional Tax Ceiling" = 2500.0, "Excise Licence Fee -
Bar & Restaurant" = 50000.0, electricity/water duty quoted as INR per unit/KL).
Summing these directly with real percentages is meaningless - Task 5 below shows
how to detect and separate them before aggregating.
"""

from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()

# ---------- Load india_national_taxes data ----------
idata = r"D:\bigdata\drivers\india_national_taxes.csv"
idf = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(idata)

# ---------- Load telangana_state_taxes data ----------
tdata = r"D:\bigdata\drivers\telangana_state_taxes.csv"
tdf = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(tdata)

idf.printSchema()
idf.show(5)
tdf.printSchema()
tdf.show(5)

# Register temp views for the Spark SQL versions of every task
idf.createOrReplaceTempView("india_view")
tdf.createOrReplaceTempView("telangana_view")

# Distinct-category frames/views: existence-checking joins (tasks 2,3,4,6) only
# care WHETHER a category exists on each side, not the multiple component rows
# under it. Joining raw idf/tdf directly on tax_category would fan-out (e.g.
# Petrol has 3 india rows x 4 telangana rows = 12 combos) and inflate/duplicate
# the "does this category exist" answer. Dedupe first, then join.
idf_cat = idf.select("tax_category").distinct()
tdf_cat = tdf.select("tax_category").distinct()
idf_cat.createOrReplaceTempView("india_cat_view")
tdf_cat.createOrReplaceTempView("telangana_cat_view")

print("india categories:", idf_cat.count(), "| telangana categories:", tdf_cat.count())


# ============================================================
# TASK 1: INNER JOIN on tax_category
# Use case: categories taxed BOTH nationally and by Telangana -
# combine the two views to see the full tax stack a citizen/business
# actually pays for that category (e.g. Petrol = central excise +
# central cess + Telangana VAT + Telangana cess).
# ============================================================

# ---- 1a. Detail-level inner join (component-to-component) ----
# NOTE: this fans out - every india row for a category pairs with
# every telangana row for that same category (e.g. Petrol: 3 x 4 = 12
# rows). Good for "list every tax that applies", not for totals.
print("task1a: inner join (detail) between india_tax and telangana_tax data")
inner_detail_df = idf.alias("i").join(
    tdf.alias("t"),
    col("i.tax_category") == col("t.tax_category"),
    "inner"
).select(
    col("i.tax_category").alias("tax_category"),
    col("i.tax_name").alias("india_tax_name"),
    col("i.tax_rate_percent").alias("india_rate"),
    col("i.levied_by").alias("india_levied_by"),
    col("t.tax_name").alias("telangana_tax_name"),
    col("t.tax_rate_percent").alias("telangana_rate"),
    col("t.levied_by").alias("telangana_levied_by"),
)
inner_detail_df.show(15, truncate=False)

print("task1a: inner join (detail) between india_tax and telangana_tax data - spark sql")
inner_detail_sql = spark.sql("""
    SELECT i.tax_category,
           i.tax_name  AS india_tax_name,  i.tax_rate_percent AS india_rate,  i.levied_by AS india_levied_by,
           t.tax_name  AS telangana_tax_name, t.tax_rate_percent AS telangana_rate, t.levied_by AS telangana_levied_by
    FROM india_view i
    INNER JOIN telangana_view t
    ON i.tax_category = t.tax_category
""")
inner_detail_sql.show(15, truncate=False)

# ---- 1b. Aggregated "total effective burden" per common category ----
# Sum every row per side first (category granularity), THEN inner join
# the two summaries - avoids the fan-out from 1a. NAIVE version: sums
# tax_rate_percent as-is, which still mixes real % with flat-INR rows
# (see Task 5 for the corrected, unit-aware version).
print("task1b: inner join (aggregated combined burden) between india_tax and telangana_tax data")
india_totals = idf.groupBy("tax_category").agg(sum("tax_rate_percent").alias("india_total_rate"))
telangana_totals = tdf.groupBy("tax_category").agg(sum("tax_rate_percent").alias("telangana_total_rate"))
combined_burden_df = india_totals.join(telangana_totals, "tax_category", "inner") \
    .withColumn("combined_effective_burden_naive", col("india_total_rate") + col("telangana_total_rate")) \
    .orderBy("tax_category")
combined_burden_df.show(20, truncate=False)

print("task1b: inner join (aggregated combined burden) between india_tax and telangana_tax data - spark sql")
combined_burden_sql = spark.sql("""
    SELECT i.tax_category,
           i.india_total_rate,
           t.telangana_total_rate,
           i.india_total_rate + t.telangana_total_rate AS combined_effective_burden_naive
    FROM (SELECT tax_category, SUM(tax_rate_percent) AS india_total_rate FROM india_view GROUP BY tax_category) i
    INNER JOIN (SELECT tax_category, SUM(tax_rate_percent) AS telangana_total_rate FROM telangana_view GROUP BY tax_category) t
    ON i.tax_category = t.tax_category
    ORDER BY i.tax_category
""")
combined_burden_sql.show(20, truncate=False)


# ============================================================
# TASK 2: LEFT JOIN (india as left) on tax_category
# Use case: find categories taxed only at the NATIONAL level with
# no Telangana equivalent - i.e. Telangana doesn't levy anything
# extra on top for these (e.g. Income Tax, Corporate Tax, Customs Duty).
# ============================================================
print("task2: left outer join (india as left) between india_tax and telangana_tax data - india-only categories")
india_only_df = idf_cat.alias("i").join(
    tdf_cat.alias("t"),
    col("i.tax_category") == col("t.tax_category"),
    "left_outer"
).filter(col("t.tax_category").isNull()) \
 .select(col("i.tax_category").alias("india_only_category")) \
 .orderBy("india_only_category")
india_only_df.show(20, truncate=False)

print("task2: left outer join (india as left) - spark sql")
india_only_sql = spark.sql("""
    SELECT i.tax_category AS india_only_category
    FROM india_cat_view i
    LEFT OUTER JOIN telangana_cat_view t
    ON i.tax_category = t.tax_category
    WHERE t.tax_category IS NULL
    ORDER BY india_only_category
""")
india_only_sql.show(20, truncate=False)


# ============================================================
# TASK 3: RIGHT JOIN (india left / telangana right) AND its
# equivalent LEFT JOIN (telangana as left)
# Use case: find LOCAL levies that exist only in Telangana, with
# no national counterpart (e.g. Toddy Tax, NALA Tax, Vacant Land Tax).
# Spark can express this two ways - a literal RIGHT JOIN, or by
# flipping table order and using LEFT JOIN (usually the more common
# / more readable idiom - "left side = table I'm keeping all rows from").
# ============================================================

# ---- 3a. True RIGHT JOIN ----
print("task3a: right outer join (india left, telangana right) - telangana-only categories")
telangana_only_right_df = idf_cat.alias("i").join(
    tdf_cat.alias("t"),
    col("i.tax_category") == col("t.tax_category"),
    "right_outer"
).filter(col("i.tax_category").isNull()) \
 .select(col("t.tax_category").alias("telangana_only_category")) \
 .orderBy("telangana_only_category")
telangana_only_right_df.show(20, truncate=False)

print("task3a: right outer join - spark sql")
telangana_only_right_sql = spark.sql("""
    SELECT t.tax_category AS telangana_only_category
    FROM india_cat_view i
    RIGHT OUTER JOIN telangana_cat_view t
    ON i.tax_category = t.tax_category
    WHERE i.tax_category IS NULL
    ORDER BY telangana_only_category
""")
telangana_only_right_sql.show(20, truncate=False)

# ---- 3b. Equivalent LEFT JOIN (telangana as left) - same result as 3a ----
print("task3b: left outer join (telangana as left) - equivalent to right join, telangana-only categories")
telangana_only_left_df = tdf_cat.alias("t").join(
    idf_cat.alias("i"),
    col("t.tax_category") == col("i.tax_category"),
    "left_outer"
).filter(col("i.tax_category").isNull()) \
 .select(col("t.tax_category").alias("telangana_only_category")) \
 .orderBy("telangana_only_category")
telangana_only_left_df.show(20, truncate=False)

print("task3b: left outer join (telangana as left) - spark sql")
telangana_only_left_sql = spark.sql("""
    SELECT t.tax_category AS telangana_only_category
    FROM telangana_cat_view t
    LEFT OUTER JOIN india_cat_view i
    ON t.tax_category = i.tax_category
    WHERE i.tax_category IS NULL
    ORDER BY telangana_only_category
""")
telangana_only_left_sql.show(20, truncate=False)


# ============================================================
# TASK 4: FULL OUTER JOIN on tax_category
# Use case: single combined view of every category from either
# dataset, flagged as BOTH / INDIA_ONLY / TELANGANA_ONLY - a
# one-shot coverage report, e.g. for an audit slide.
# ============================================================
print("task4: full outer join between india_tax and telangana_tax data - coverage flag")
coverage_df = idf_cat.alias("i").join(
    tdf_cat.alias("t"),
    col("i.tax_category") == col("t.tax_category"),
    "full_outer"
).select(
    coalesce(col("i.tax_category"), col("t.tax_category")).alias("tax_category"),
    when(col("i.tax_category").isNotNull() & col("t.tax_category").isNotNull(), lit("BOTH"))
    .when(col("i.tax_category").isNotNull(), lit("INDIA_ONLY"))
    .otherwise(lit("TELANGANA_ONLY")).alias("coverage_flag")
).orderBy("coverage_flag", "tax_category")
coverage_df.show(40, truncate=False)
coverage_df.groupBy("coverage_flag").count().show()

print("task4: full outer join - spark sql")
coverage_sql = spark.sql("""
    SELECT
        COALESCE(i.tax_category, t.tax_category) AS tax_category,
        CASE
            WHEN i.tax_category IS NOT NULL AND t.tax_category IS NOT NULL THEN 'BOTH'
            WHEN i.tax_category IS NOT NULL THEN 'INDIA_ONLY'
            ELSE 'TELANGANA_ONLY'
        END AS coverage_flag
    FROM india_cat_view i
    FULL OUTER JOIN telangana_cat_view t
    ON i.tax_category = t.tax_category
    ORDER BY coverage_flag, tax_category
""")
coverage_sql.show(40, truncate=False)


# ============================================================
# TASK 5: Aggregation after "join" - GROUP BY tax_category,
# SUM(tax_rate_percent) combined burden, but FLAG + EXCLUDE rows
# where tax_rate_percent is actually a flat INR amount (not a %),
# e.g. Professional Tax slabs, Electricity/Water duty per unit,
# Excise Licence Fees. Rule used: a row is treated as FLAT_AMOUNT
# if tax_rate_percent > 100 (no real tax rate exceeds 100%) OR its
# applicable_on text mentions "INR" (per-unit/flat fee wording).
# This is a heuristic, not a certified tax rule - good discussion
# point for students on why raw SUM() on mixed-unit columns lies.
# ============================================================
print("task5: grouped aggregation with flat-vs-percent flag - india side")
india_flagged = idf.withColumn(
    "rate_type",
    when((col("tax_rate_percent") > 100) | (lower(col("applicable_on")).contains("inr")), lit("FLAT_AMOUNT"))
    .otherwise(lit("PERCENT"))
)
india_agg = india_flagged.groupBy("tax_category").agg(
    sum(when(col("rate_type") == "PERCENT", col("tax_rate_percent"))).alias("india_percent_total"),
    sum(when(col("rate_type") == "FLAT_AMOUNT", col("tax_rate_percent"))).alias("india_flat_total"),
    count(when(col("rate_type") == "FLAT_AMOUNT", 1)).alias("india_flat_component_count"),
)
india_agg.orderBy("tax_category").show(30, truncate=False)

print("task5: grouped aggregation with flat-vs-percent flag - telangana side")
telangana_flagged = tdf.withColumn(
    "rate_type",
    when((col("tax_rate_percent") > 100) | (lower(col("applicable_on")).contains("inr")), lit("FLAT_AMOUNT"))
    .otherwise(lit("PERCENT"))
)
telangana_agg = telangana_flagged.groupBy("tax_category").agg(
    sum(when(col("rate_type") == "PERCENT", col("tax_rate_percent"))).alias("telangana_percent_total"),
    sum(when(col("rate_type") == "FLAT_AMOUNT", col("tax_rate_percent"))).alias("telangana_flat_total"),
    count(when(col("rate_type") == "FLAT_AMOUNT", 1)).alias("telangana_flat_component_count"),
)
telangana_agg.orderBy("tax_category").show(30, truncate=False)

print("task5: combined corrected burden (full outer join of the two aggregates) + flat-component flag")
combined_corrected_df = india_agg.join(telangana_agg, "tax_category", "full_outer") \
    .withColumn("combined_percent_burden",
                coalesce(col("india_percent_total"), lit(0.0)) + coalesce(col("telangana_percent_total"), lit(0.0))) \
    .withColumn("has_flat_component",
                (coalesce(col("india_flat_component_count"), lit(0)) > 0) |
                (coalesce(col("telangana_flat_component_count"), lit(0)) > 0)) \
    .orderBy("tax_category")
combined_corrected_df.show(40, truncate=False)

print("task5: combined corrected burden - spark sql")
combined_corrected_sql = spark.sql("""
    WITH india_flagged AS (
        SELECT *,
            CASE WHEN tax_rate_percent > 100 OR LOWER(applicable_on) LIKE '%inr%' THEN 'FLAT_AMOUNT' ELSE 'PERCENT' END AS rate_type
        FROM india_view
    ),
    telangana_flagged AS (
        SELECT *,
            CASE WHEN tax_rate_percent > 100 OR LOWER(applicable_on) LIKE '%inr%' THEN 'FLAT_AMOUNT' ELSE 'PERCENT' END AS rate_type
        FROM telangana_view
    ),
    india_agg AS (
        SELECT tax_category,
               SUM(CASE WHEN rate_type = 'PERCENT' THEN tax_rate_percent END) AS india_percent_total,
               SUM(CASE WHEN rate_type = 'FLAT_AMOUNT' THEN tax_rate_percent END) AS india_flat_total,
               SUM(CASE WHEN rate_type = 'FLAT_AMOUNT' THEN 1 ELSE 0 END) AS india_flat_component_count
        FROM india_flagged GROUP BY tax_category
    ),
    telangana_agg AS (
        SELECT tax_category,
               SUM(CASE WHEN rate_type = 'PERCENT' THEN tax_rate_percent END) AS telangana_percent_total,
               SUM(CASE WHEN rate_type = 'FLAT_AMOUNT' THEN tax_rate_percent END) AS telangana_flat_total,
               SUM(CASE WHEN rate_type = 'FLAT_AMOUNT' THEN 1 ELSE 0 END) AS telangana_flat_component_count
        FROM telangana_flagged GROUP BY tax_category
    )
    SELECT
        COALESCE(i.tax_category, t.tax_category) AS tax_category,
        COALESCE(i.india_percent_total, 0) + COALESCE(t.telangana_percent_total, 0) AS combined_percent_burden,
        (COALESCE(i.india_flat_component_count, 0) > 0 OR COALESCE(t.telangana_flat_component_count, 0) > 0) AS has_flat_component
    FROM india_agg i
    FULL OUTER JOIN telangana_agg t
    ON i.tax_category = t.tax_category
    ORDER BY tax_category
""")
combined_corrected_sql.show(40, truncate=False)


# ============================================================
# TASK 6: Anti-join - reproduce tasks 2 & 3 WITHOUT full outer join
# Two ways shown: (a) the portable LEFT JOIN ... WHERE right.col IS
# NULL pattern (works on any SQL engine, not just Spark), and
# (b) PySpark's left_anti / Spark SQL's LEFT ANTI JOIN shortcut,
# which does the exact same thing in one step and never adds the
# right side's columns to begin with.
# ============================================================

# ---- 6a. Portable pattern: LEFT JOIN + WHERE ... IS NULL (india-only) ----
print("task6a: anti-join via LEFT JOIN + WHERE IS NULL - india-only categories (reproduces task2)")
india_only_via_where = idf_cat.alias("i").join(
    tdf_cat.alias("t"), col("i.tax_category") == col("t.tax_category"), "left_outer"
).where(col("t.tax_category").isNull()).select(col("i.tax_category").alias("india_only_category"))
india_only_via_where.orderBy("india_only_category").show(20, truncate=False)

# ---- 6b. PySpark left_anti shortcut (india-only) ----
print("task6b: left_anti join - india-only categories (reproduces task2, no WHERE needed)")
india_only_anti = idf_cat.join(tdf_cat, "tax_category", "left_anti")
india_only_anti.orderBy("tax_category").show(20, truncate=False)

print("task6b: left_anti join - spark sql (LEFT ANTI JOIN)")
india_only_anti_sql = spark.sql("""
    SELECT tax_category
    FROM india_cat_view
    LEFT ANTI JOIN telangana_cat_view
    ON india_cat_view.tax_category = telangana_cat_view.tax_category
    ORDER BY tax_category
""")
india_only_anti_sql.show(20, truncate=False)

# ---- 6c. Same idea, telangana-only (reproduces task3) ----
print("task6c: left_anti join - telangana-only categories (reproduces task3)")
telangana_only_anti = tdf_cat.join(idf_cat, "tax_category", "left_anti")
telangana_only_anti.orderBy("tax_category").show(20, truncate=False)

print("task6c: left_anti join - spark sql (LEFT ANTI JOIN)")
telangana_only_anti_sql = spark.sql("""
    SELECT tax_category
    FROM telangana_cat_view
    LEFT ANTI JOIN india_cat_view
    ON telangana_cat_view.tax_category = india_cat_view.tax_category
    ORDER BY tax_category
""")
telangana_only_anti_sql.show(20, truncate=False)


# ============================================================
# TASK 7: SELF JOIN - regulatory overlap check (india side)
# Use case: a compliance team wants to know which tax categories
# are governed by MORE THAN ONE distinct authority at the central
# level (e.g. "Central Govt" AND "GST Council" both touch Gold) -
# self join india_view to itself on tax_category, requiring
# different levied_by and tax_id1 < tax_id2 so we don't match a
# row to itself and don't get mirrored A-B / B-A duplicate pairs.
# ============================================================
print("task7: self join on india_tax data - categories with multiple central tax authorities")
india_overlap_df = idf.alias("x").join(
    idf.alias("y"),
    (col("x.tax_category") == col("y.tax_category")) &
    (col("x.levied_by") != col("y.levied_by")) &
    (col("x.tax_id") < col("y.tax_id")),
    "inner"
).select(
    col("x.tax_category").alias("tax_category"),
    col("x.tax_name").alias("tax_name_1"), col("x.levied_by").alias("levied_by_1"),
    col("y.tax_name").alias("tax_name_2"), col("y.levied_by").alias("levied_by_2"),
).orderBy("tax_category")
india_overlap_df.show(30, truncate=False)

print("task7: self join on india_tax data - spark sql")
india_overlap_sql = spark.sql("""
    SELECT x.tax_category,
           x.tax_name AS tax_name_1, x.levied_by AS levied_by_1,
           y.tax_name AS tax_name_2, y.levied_by AS levied_by_2
    FROM india_view x
    JOIN india_view y
    ON x.tax_category = y.tax_category
    AND x.levied_by != y.levied_by
    AND x.tax_id < y.tax_id
    ORDER BY x.tax_category
""")
india_overlap_sql.show(30, truncate=False)


# ============================================================
# TASK 8: MULTI-COLUMN (COMPOSITE KEY) JOIN between india and
# telangana - on (tax_category, tax_type)
# Use case: matching on tax_category ALONE mixes Direct taxes
# (income/asset based, e.g. Property capital gains) with Indirect
# taxes (consumption based, e.g. GST on rent) under the same
# category label - not a fair comparison. Adding tax_type to the
# join condition ensures we only compare Direct-with-Direct and
# Indirect-with-Indirect, e.g. Property/Indirect (IND042 GST on
# rent) is correctly excluded when matching against Telangana's
# all-Direct GHMC Property Tax rows.
# ============================================================
print("task8: multi-column join (tax_category + tax_type) between india_tax and telangana_tax data")
composite_join_df = idf.alias("i").join(
    tdf.alias("t"),
    (col("i.tax_category") == col("t.tax_category")) & (col("i.tax_type") == col("t.tax_type")),
    "inner"
).select(
    col("i.tax_category"), col("i.tax_type"),
    col("i.tax_name").alias("india_tax_name"), col("i.tax_rate_percent").alias("india_rate"),
    col("t.tax_name").alias("telangana_tax_name"), col("t.tax_rate_percent").alias("telangana_rate"),
).orderBy("tax_category", "tax_type")
composite_join_df.show(30, truncate=False)
print("task8: row count with composite key vs category-only key:", composite_join_df.count(), "vs", inner_detail_df.count())

print("task8: multi-column join (tax_category + tax_type) - spark sql")
composite_join_sql = spark.sql("""
    SELECT i.tax_category, i.tax_type,
           i.tax_name AS india_tax_name, i.tax_rate_percent AS india_rate,
           t.tax_name AS telangana_tax_name, t.tax_rate_percent AS telangana_rate
    FROM india_view i
    INNER JOIN telangana_view t
    ON i.tax_category = t.tax_category AND i.tax_type = t.tax_type
    ORDER BY i.tax_category, i.tax_type
""")
composite_join_sql.show(30, truncate=False)


# ============================================================
# TASK 9: NON-EQUI (RANGE) JOIN - state "overload" detector
# Use case: finance/policy review - flag component pairs in the
# same category where the Telangana rate is disproportionately
# higher than the matching India rate (more than 1.5x), e.g.
# alcohol/petrol where state VAT dominates the tax stack. The
# join condition uses ">" instead of "=", so this is a theta
# (non-equi) join - can't be planned as a hash join, keep tables
# filtered/small.
# ============================================================
print("task9: non-equi join - telangana rate more than 1.5x matching india rate, same category")
overload_df = idf.alias("i").join(
    tdf.alias("t"),
    (col("i.tax_category") == col("t.tax_category")) & (col("t.tax_rate_percent") > col("i.tax_rate_percent") * 1.5),
    "inner"
).select(
    col("i.tax_category"),
    col("i.tax_name").alias("india_component"), col("i.tax_rate_percent").alias("india_rate"),
    col("t.tax_name").alias("telangana_component"), col("t.tax_rate_percent").alias("telangana_rate"),
).orderBy("tax_category")
overload_df.show(30, truncate=False)

print("task9: non-equi join - spark sql")
overload_sql = spark.sql("""
    SELECT i.tax_category,
           i.tax_name AS india_component, i.tax_rate_percent AS india_rate,
           t.tax_name AS telangana_component, t.tax_rate_percent AS telangana_rate
    FROM india_view i
    JOIN telangana_view t
    ON i.tax_category = t.tax_category
    AND t.tax_rate_percent > i.tax_rate_percent * 1.5
    ORDER BY i.tax_category
""")
overload_sql.show(30, truncate=False)


# ============================================================
# TASK 10: SELF JOIN - double local-taxation check (telangana side)
# Use case: a citizen advisory team wants to flag categories that
# are taxed by TWO different Telangana-level authorities (e.g.
# "State Govt" AND "State/ULB" i.e. a municipal body like GHMC) -
# a common source of "why am I paying this twice" confusion.
# ============================================================
print("task10: self join on telangana_tax data - categories with 2+ local tax authorities")
telangana_dual_authority_df = tdf.alias("x").join(
    tdf.alias("y"),
    (col("x.tax_category") == col("y.tax_category")) &
    (col("x.levied_by") != col("y.levied_by")) &
    (col("x.tax_id") < col("y.tax_id")),
    "inner"
).select(
    col("x.tax_category").alias("tax_category"),
    col("x.tax_name").alias("tax_name_1"), col("x.levied_by").alias("levied_by_1"),
    col("y.tax_name").alias("tax_name_2"), col("y.levied_by").alias("levied_by_2"),
).orderBy("tax_category")
telangana_dual_authority_df.show(30, truncate=False)

print("task10: self join on telangana_tax data - spark sql")
telangana_dual_authority_sql = spark.sql("""
    SELECT x.tax_category,
           x.tax_name AS tax_name_1, x.levied_by AS levied_by_1,
           y.tax_name AS tax_name_2, y.levied_by AS levied_by_2
    FROM telangana_view x
    JOIN telangana_view y
    ON x.tax_category = y.tax_category
    AND x.levied_by != y.levied_by
    AND x.tax_id < y.tax_id
    ORDER BY x.tax_category
""")
telangana_dual_authority_sql.show(30, truncate=False)


# ============================================================
# TASK 11: BROADCAST JOIN HINT
# Use case: idf_cat/tdf_cat are tiny dimension-style lookup tables
# (15-27 rows). In production these would be joined against a huge
# transactional fact table (e.g. millions of invoice/payment rows).
# Broadcasting the small side ships a full copy to every executor
# so the big fact table never gets shuffled across the cluster -
# explain() confirms the plan picked a BroadcastHashJoin.
# ============================================================
print("task11: broadcast join hint - india-only categories via broadcasted telangana lookup")
broadcast_anti_df = idf_cat.join(broadcast(tdf_cat), "tax_category", "left_anti")
broadcast_anti_df.explain()
broadcast_anti_df.orderBy("tax_category").show(20, truncate=False)

print("task11: broadcast join hint - spark sql")
broadcast_anti_sql = spark.sql("""
    SELECT /*+ BROADCAST(t) */ i.tax_category
    FROM india_cat_view i
    LEFT ANTI JOIN telangana_cat_view t
    ON i.tax_category = t.tax_category
    ORDER BY i.tax_category
""")
broadcast_anti_sql.explain()
broadcast_anti_sql.show(20, truncate=False)


# ============================================================
# TASK 12: JOIN-LIST SYNTAX with a composite key
# Use case: same match as Task 8 (tax_category + tax_type) but
# using the column-list form of .join() - Spark auto-dedupes BOTH
# key columns in the output (single tax_category, single tax_type)
# instead of leaving two ambiguous copies that need aliasing/drop.
# Preferred style whenever the key column names are identical on
# both sides and you don't need each side's value separately.
# ============================================================
print("task12: join-list syntax with composite key (tax_category, tax_type)")
list_composite_df = idf.join(tdf, ["tax_category", "tax_type"], "inner")
list_composite_df.orderBy("tax_category", "tax_type").show(30, truncate=False)

print("task12: join-list syntax with composite key - spark sql (USING clause)")
list_composite_sql = spark.sql("""
    SELECT *
    FROM india_view
    INNER JOIN telangana_view
    USING (tax_category, tax_type)
    ORDER BY tax_category, tax_type
""")
list_composite_sql.show(30, truncate=False)


# ============================================================
# TASK 13: WINDOW FUNCTION AFTER JOIN - top-5 heaviest-taxed
# categories overall
# Use case: a citizen advisory dashboard wants a "Top 5 combined
# tax burden" leaderboard. Reuses Task 5's combined_corrected_df
# (india % total + telangana % total per category), ranks it with
# DENSE_RANK, and keeps only the top 5 - a join feeding straight
# into a window-function report, which is how joins are used in
# most real analytics pipelines (join -> aggregate -> rank/window).
# ============================================================
print("task13: window function on top of the joined+aggregated data - top 5 combined tax burden")
burden_window = Window.orderBy(col("combined_percent_burden").desc())
ranked_burden_df = combined_corrected_df.withColumn("burden_rank", dense_rank().over(burden_window))
ranked_burden_df.filter(col("burden_rank") <= 5).show(truncate=False)

print("task13: window function on top of the joined+aggregated data - spark sql")
combined_corrected_sql.createOrReplaceTempView("combined_corrected_view")
ranked_burden_sql = spark.sql("""
    SELECT *
    FROM (
        SELECT tax_category, combined_percent_burden,
               DENSE_RANK() OVER (ORDER BY combined_percent_burden DESC) AS burden_rank
        FROM combined_corrected_view
    )
    WHERE burden_rank <= 5
""")
ranked_burden_sql.show(truncate=False)

spark.stop()
