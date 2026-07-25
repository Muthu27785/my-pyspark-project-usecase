"""
PySpark Functions - Oscar Awards dataset (classroom assignment)
Dataset: Oscars.txt (tab-separated, 441 rows)
  Columns: _unit_id, birthplace, date_of_birth, race_ethnicity, year_of_award,
           award, movie, person

Data quirks used deliberately as teaching material:
  - birthplace has stray literal double-quote characters on some rows
    (e.g. "Chisinau, Moldova") and plain text on others (New York City) -
    needs cleanup before splitting into city/country.
  - date_of_birth is inconsistently formatted: some rows are "d-MMM-yyyy"
    (4-digit year), others are "d-MMM-yy" (2-digit year, e.g. "1-Jul-02"
    for William Wyler, actually born 1902, not 2002) - classic ambiguous
    century problem, needs a data-driven fix (not a hardcoded cutoff).
  - award has only 5 fixed categories, good for pivot/window practice.

This file focuses on PySpark built-in FUNCTIONS (string, date, window,
aggregate, array/collect, null-handling) rather than multi-dataset joins.
"""

from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()

# ---------- Load oscars data ----------
odata = r"D:\bigdata\drivers\Oscars.txt"
odf = spark.read.format("csv").option("header", "true").option("sep", "\t").option("inferSchema", "true").load(odata)

odf.printSchema()
odf.show(5, truncate=False)

odf.createOrReplaceTempView("oscars_view")


# ============================================================
# TASK 1: Clean birthplace - strip stray quote characters, split
# into city and country.
# Use case: raw scraped data has inconsistent quoting; downstream
# reporting (e.g. a "winners by country" dashboard) needs a clean,
# reliably-splittable text column, not a mix of quoted/unquoted text.
# ============================================================
print("task1: string functions - clean birthplace, derive city and country")
birthplace_clean_df = odf.withColumn(
    "birthplace_clean", trim(regexp_replace(col("birthplace"), '"', ""))
).withColumn(
    "birthplace_parts", split(col("birthplace_clean"), ",")
).withColumn(
    "city", trim(element_at(col("birthplace_parts"), 1))
).withColumn(
    "country_or_state",
    when(size(col("birthplace_parts")) > 1, trim(element_at(col("birthplace_parts"), -1))).otherwise(lit(None))
).select("person", "birthplace", "birthplace_clean", "city", "country_or_state")
birthplace_clean_df.show(15, truncate=False)

print("task1: string functions - clean birthplace - spark sql")
birthplace_clean_sql = spark.sql("""
    SELECT person, birthplace,
           TRIM(REGEXP_REPLACE(birthplace, '"', '')) AS birthplace_clean,
           TRIM(SPLIT(TRIM(REGEXP_REPLACE(birthplace, '"', '')), ',')[0]) AS city,
           CASE WHEN SIZE(SPLIT(TRIM(REGEXP_REPLACE(birthplace, '"', '')), ',')) > 1
                THEN TRIM(ELEMENT_AT(SPLIT(TRIM(REGEXP_REPLACE(birthplace, '"', '')), ','), -1))
                ELSE NULL END AS country_or_state
    FROM oscars_view
""")
birthplace_clean_sql.show(15, truncate=False)


# ============================================================
# TASK 2: Fix ambiguous 2-digit-year date_of_birth
# Use case: "d-MMM-yy" rows (e.g. "1-Jul-02") parse as year 2002
# by default, which is impossible for someone who won an Oscar in
# 1943. Fix is DATA-DRIVEN, not a hardcoded cutoff year: if the
# parsed birth year is AFTER the person's own year_of_award, the
# century must be wrong, so roll it back 100 years.
# ============================================================
print("task2: date functions - fix ambiguous 2-digit-year date_of_birth")
dob_fixed_df = odf.withColumn(
    "dob_parsed", coalesce(to_date(col("date_of_birth"), "d-MMM-yyyy"), to_date(col("date_of_birth"), "d-MMM-yy"))
).withColumn(
    "dob_fixed",
    when(year(col("dob_parsed")) > col("year_of_award"),
         make_date(year(col("dob_parsed")) - 100, month(col("dob_parsed")), dayofmonth(col("dob_parsed"))))
    .otherwise(col("dob_parsed"))
).select("person", "date_of_birth", "dob_parsed", "year_of_award", "dob_fixed")
dob_fixed_df.filter(col("date_of_birth").rlike("-[0-9]{2}$")).show(10, truncate=False)

print("task2: date functions - fix ambiguous 2-digit-year date_of_birth - spark sql")
dob_fixed_sql = spark.sql("""
    SELECT person, date_of_birth, year_of_award,
           COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy')) AS dob_parsed,
           CASE WHEN YEAR(COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy'))) > year_of_award
                THEN MAKE_DATE(YEAR(COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy'))) - 100,
                                MONTH(COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy'))),
                                DAY(COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy'))))
                ELSE COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy'))
           END AS dob_fixed
    FROM oscars_view
    WHERE date_of_birth RLIKE '-[0-9]{2}$'
""")
dob_fixed_sql.show(10, truncate=False)

# Reusable corrected-dob dataframe + view for the remaining tasks
oscars_fixed_df = dob_fixed_df.withColumn("birth_year", year(col("dob_fixed")))
oscars_fixed_df.createOrReplaceTempView("oscars_fixed_view")


# ============================================================
# TASK 3: Derive age_at_award = year_of_award - birth_year
# Use case: "how old were Oscar winners historically" is a common
# media-analytics question - needs a derived column computed from
# two other columns, not present in the raw data.
# ============================================================
print("task3: derived column - age_at_award")
age_df = oscars_fixed_df.withColumn("age_at_award", col("year_of_award") - col("birth_year")) \
    .select("person", "award", "year_of_award", "birth_year", "age_at_award")
age_df.show(10, truncate=False)

print("task3: derived column - age_at_award - spark sql")
age_sql = spark.sql("""
    SELECT person, award, year_of_award, birth_year, (year_of_award - birth_year) AS age_at_award
    FROM oscars_fixed_view
""")
age_sql.show(10, truncate=False)
age_sql.createOrReplaceTempView("age_view")


# ============================================================
# TASK 4: Youngest and oldest winner PER award category
# Use case: "who was the youngest Best Actor ever" is a classic
# trivia/report question - needs RANK partitioned by award,
# ordered by age, both ascending and descending.
# ============================================================
print("task4: window function - youngest winner per award category")
youngest_window = Window.partitionBy("award").orderBy(col("age_at_award").asc())
youngest_df = age_df.withColumn("age_at_award", col("year_of_award") - col("birth_year")) \
    .withColumn("age_rank", rank().over(youngest_window)) \
    .filter(col("age_rank") == 1) \
    .select("award", "person", "movie", "year_of_award", "age_at_award")
youngest_df.show(truncate=False)

print("task4: window function - oldest winner per award category")
oldest_window = Window.partitionBy("award").orderBy(col("age_at_award").desc())
oldest_df = age_df.withColumn("age_rank", rank().over(oldest_window)) \
    .filter(col("age_rank") == 1) \
    .select("award", "person", "movie", "year_of_award", "age_at_award")
oldest_df.show(truncate=False)

print("task4: window function - youngest/oldest winner per award - spark sql")
youngest_oldest_sql = spark.sql("""
    SELECT * FROM (
        SELECT award, person, movie, year_of_award, age_at_award,
               RANK() OVER (PARTITION BY award ORDER BY age_at_award ASC) AS youngest_rank,
               RANK() OVER (PARTITION BY award ORDER BY age_at_award DESC) AS oldest_rank
        FROM age_view
    )
    WHERE youngest_rank = 1 OR oldest_rank = 1
""")
youngest_oldest_sql.show(truncate=False)


# ============================================================
# TASK 5: Repeat winners per award category
# Use case: identify actors/directors who won the SAME category
# more than once (e.g. Frank Capra - Best Director x3) - useful
# for a "Oscar legends" highlight reel.
# ============================================================
print("task5: aggregate function - repeat winners per award category")
repeat_winners_df = age_df.groupBy("award", "person").agg(
    count("*").alias("win_count"),
    collect_list("year_of_award").alias("years_won")
).filter(col("win_count") > 1).orderBy(col("win_count").desc())
repeat_winners_df.show(truncate=False)

print("task5: aggregate function - repeat winners per award category - spark sql")
repeat_winners_sql = spark.sql("""
    SELECT award, person, COUNT(*) AS win_count, COLLECT_LIST(year_of_award) AS years_won
    FROM age_view
    GROUP BY award, person
    HAVING COUNT(*) > 1
    ORDER BY win_count DESC
""")
repeat_winners_sql.show(truncate=False)


# ============================================================
# TASK 6: Years since this person's previous win (gap analysis)
# Use case: award-show trivia - "how many years between someone's
# first and second Oscar" - needs LAG() partitioned by person,
# ordered by year_of_award.
# ============================================================
print("task6: window function - years since previous win (LAG)")
gap_window = Window.partitionBy("person").orderBy("year_of_award")
gap_df = age_df.withColumn("previous_win_year", lag("year_of_award").over(gap_window)) \
    .withColumn("years_since_last_win", col("year_of_award") - col("previous_win_year")) \
    .filter(col("previous_win_year").isNotNull()) \
    .select("person", "award", "previous_win_year", "year_of_award", "years_since_last_win")
gap_df.show(truncate=False)

print("task6: window function - years since previous win - spark sql")
gap_sql = spark.sql("""
    SELECT person, award, previous_win_year, year_of_award,
           (year_of_award - previous_win_year) AS years_since_last_win
    FROM (
        SELECT person, award, year_of_award,
               LAG(year_of_award) OVER (PARTITION BY person ORDER BY year_of_award) AS previous_win_year
        FROM age_view
    )
    WHERE previous_win_year IS NOT NULL
""")
gap_sql.show(truncate=False)


# ============================================================
# TASK 7: Decade x award pivot matrix
# Use case: a "how has each award category trended by decade"
# report - classic pivot table, decade rows, award columns, win
# counts as values.
# ============================================================
print("task7: aggregate + pivot - award counts by decade")
decade_pivot_df = age_df.withColumn("decade", (floor(col("year_of_award") / 10) * 10)) \
    .groupBy("decade").pivot("award").count().orderBy("decade")
decade_pivot_df.show(truncate=False)

print("task7: pivot - award counts by decade - spark sql")
decade_pivot_sql = spark.sql("""
    SELECT FLOOR(year_of_award / 10) * 10 AS decade,
           SUM(CASE WHEN award = 'Best Actor' THEN 1 ELSE 0 END) AS `Best Actor`,
           SUM(CASE WHEN award = 'Best Actress' THEN 1 ELSE 0 END) AS `Best Actress`,
           SUM(CASE WHEN award = 'Best Director' THEN 1 ELSE 0 END) AS `Best Director`,
           SUM(CASE WHEN award = 'Best Supporting Actor' THEN 1 ELSE 0 END) AS `Best Supporting Actor`,
           SUM(CASE WHEN award = 'Best Supporting Actress' THEN 1 ELSE 0 END) AS `Best Supporting Actress`
    FROM age_view
    GROUP BY FLOOR(year_of_award / 10) * 10
    ORDER BY decade
""")
decade_pivot_sql.show(truncate=False)


# ============================================================
# TASK 8: Race/ethnicity representation share per decade
# Use case: a media-diversity report - what SHARE (%) of winners
# in each decade belonged to each race_ethnicity group. Needs a
# window SUM (total winners that decade) to turn a raw count into
# a percentage.
# ============================================================
print("task8: window function - race/ethnicity share of winners per decade")
decade_window = Window.partitionBy("decade")
representation_df = odf.withColumn("decade", floor(col("year_of_award") / 10) * 10) \
    .groupBy("decade", "race_ethnicity").agg(count("*").alias("winners")) \
    .withColumn("decade_total", sum("winners").over(decade_window)) \
    .withColumn("share_percent", round(col("winners") * 100.0 / col("decade_total"), 2)) \
    .orderBy("decade", col("winners").desc())
representation_df.show(30, truncate=False)

print("task8: window function - race/ethnicity share per decade - spark sql")
representation_sql = spark.sql("""
    SELECT decade, race_ethnicity, winners,
           SUM(winners) OVER (PARTITION BY decade) AS decade_total,
           ROUND(winners * 100.0 / SUM(winners) OVER (PARTITION BY decade), 2) AS share_percent
    FROM (
        SELECT FLOOR(year_of_award / 10) * 10 AS decade, race_ethnicity, COUNT(*) AS winners
        FROM oscars_view
        GROUP BY FLOOR(year_of_award / 10) * 10, race_ethnicity
    )
    ORDER BY decade, winners DESC
""")
representation_sql.show(30, truncate=False)


# ============================================================
# TASK 9: Top 10 birthplace countries/states producing winners
# Use case: "where do most Oscar winners come from" - reuses the
# Task 1 city/country split, then a simple groupBy + count + top-N.
# ============================================================
print("task9: aggregate function - top 10 birthplaces producing winners")
top_birthplaces_df = birthplace_clean_df.groupBy("country_or_state").agg(count("*").alias("winner_count")) \
    .filter(col("country_or_state").isNotNull()) \
    .orderBy(col("winner_count").desc()) \
    .limit(10)
top_birthplaces_df.show(truncate=False)

print("task9: top 10 birthplaces - spark sql")
top_birthplaces_sql = spark.sql("""
    SELECT country_or_state, COUNT(*) AS winner_count
    FROM (
        SELECT CASE WHEN SIZE(SPLIT(TRIM(REGEXP_REPLACE(birthplace, '"', '')), ',')) > 1
                    THEN TRIM(ELEMENT_AT(SPLIT(TRIM(REGEXP_REPLACE(birthplace, '"', '')), ','), -1))
                    ELSE NULL END AS country_or_state
        FROM oscars_view
    )
    WHERE country_or_state IS NOT NULL
    GROUP BY country_or_state
    ORDER BY winner_count DESC
    LIMIT 10
""")
top_birthplaces_sql.show(truncate=False)


# ============================================================
# TASK 10: Movies that swept multiple award categories same year
# Use case: "which films won more than one Oscar in the same
# year" - a movie highlight ("multi-award winner") report, using
# COLLECT_SET to list distinct award categories per movie+year.
# ============================================================
print("task10: array functions - movies that won 2+ award categories same year")
movie_sweep_df = odf.groupBy("movie", "year_of_award").agg(
    countDistinct("award").alias("award_category_count"),
    collect_set("award").alias("awards_won")
).filter(col("award_category_count") > 1).orderBy(col("award_category_count").desc())
movie_sweep_df.show(truncate=False)

print("task10: array functions - movies that swept multiple categories - spark sql")
movie_sweep_sql = spark.sql("""
    SELECT movie, year_of_award, COUNT(DISTINCT award) AS award_category_count, COLLECT_SET(award) AS awards_won
    FROM oscars_view
    GROUP BY movie, year_of_award
    HAVING COUNT(DISTINCT award) > 1
    ORDER BY award_category_count DESC
""")
movie_sweep_sql.show(truncate=False)


# ============================================================
# TASK 11: Standardize and split person name into first/last name
# Use case: building a clean "people master list" for a separate
# biography lookup table - normalize casing with INITCAP, split on
# whitespace, first token = first name, last token = last name
# (handles middle names/initials by ignoring the middle tokens).
# ============================================================
print("task11: string/array functions - split person into first_name and last_name")
name_split_df = odf.withColumn("person_clean", initcap(trim(col("person")))) \
    .withColumn("name_parts", split(col("person_clean"), " ")) \
    .withColumn("first_name", element_at(col("name_parts"), 1)) \
    .withColumn("last_name", element_at(col("name_parts"), -1)) \
    .select("person", "person_clean", "first_name", "last_name").distinct()
name_split_df.show(15, truncate=False)

print("task11: string/array functions - split person name - spark sql")
name_split_sql = spark.sql("""
    SELECT DISTINCT person,
           INITCAP(TRIM(person)) AS person_clean,
           ELEMENT_AT(SPLIT(INITCAP(TRIM(person)), ' '), 1) AS first_name,
           ELEMENT_AT(SPLIT(INITCAP(TRIM(person)), ' '), -1) AS last_name
    FROM oscars_view
""")
name_split_sql.show(15, truncate=False)


# ============================================================
# TASK 12: Data-quality flag for unparseable/suspicious DOB rows
# Use case: before trusting age_at_award in a published report,
# flag rows where BOTH date patterns failed to parse (dob_parsed
# is NULL) so a data steward can review them - COALESCE + isNull
# null-handling pattern.
# ============================================================
print("task12: null-handling - flag rows with unparseable date_of_birth")
dq_df = dob_fixed_df.withColumn("dob_quality_flag", when(col("dob_parsed").isNull(), lit("UNPARSEABLE")).otherwise(lit("OK")))
dq_df.groupBy("dob_quality_flag").count().show()
dq_df.filter(col("dob_quality_flag") == "UNPARSEABLE").select("person", "date_of_birth").show(truncate=False)

print("task12: null-handling - flag unparseable date_of_birth - spark sql")
dq_sql = spark.sql("""
    SELECT CASE WHEN COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy')) IS NULL
                THEN 'UNPARSEABLE' ELSE 'OK' END AS dob_quality_flag,
           COUNT(*) AS row_count
    FROM oscars_view
    GROUP BY CASE WHEN COALESCE(TO_DATE(date_of_birth,'d-MMM-yyyy'), TO_DATE(date_of_birth,'d-MMM-yy')) IS NULL
                  THEN 'UNPARSEABLE' ELSE 'OK' END
""")
dq_sql.show()

spark.stop()
