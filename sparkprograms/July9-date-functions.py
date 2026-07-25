from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
data=r"D:\bigdata\drivers\empmysql.csv"
df=spark.read.format("csv").option("header","true").option("inferSchema","true").load(data)
#df.show()
#to_date: used to convert string to date format let eg: hiredate u have dd-MM-yyyy format
# but spark consider as yyyy-MM-dd format so to convert it to date format we use to_date function
print("convert string to date format")
#df = df.withColumn("hiredate", to_date(col("hiredate"), "d-MMM-yyyy"))
#here don't mention dd-MMM-yyyy the main reason in original data like 2-Apr-2025 here not 02 its 2 so mention d-MMM-yyyy format
df = df.withColumn("hiredate", to_date(col("hiredate"), "d-MMM-yyyy"))
df.show()

# current_date: gives today's date only, no time part - use for date-only comparisons
# like "how many days since this employee joined"
print("current_date - today's date")
df = df.withColumn("today", current_date())
df.show()

# current_timestamp: gives today's date PLUS current time - use when you need the exact
# moment something happened, e.g. an audit column "row_processed_at"
print("current_timestamp - today's date with time")
df = df.withColumn("processed_at", current_timestamp())
df.show(truncate=False)

# to_timestamp: converts a date/string column into TIMESTAMP type - needed when this
# column has to be compared/joined with another column that is already a timestamp
print("to_timestamp - convert hiredate to timestamp type")
df = df.withColumn("hiredate_ts", to_timestamp(col("hiredate")))
df.show(truncate=False)

# date_format: converts a date back into a DISPLAY string in whatever pattern a report needs
print("date_format - display hiredate as dd-MMM-yyyy")
df = df.withColumn("hiredate_display", date_format(col("hiredate"), "dd-MMM-yyyy"))
df.show(truncate=False)

# datediff: difference in DAYS between two dates - classic tenure check,
# e.g. "has this employee crossed 90 days probation"
print("datediff - days since hire")
df = df.withColumn("days_since_hire", datediff(col("today"), col("hiredate")))
df.show()

# date_add: move a date FORWARD by N days - e.g. first performance review, 100 days after joining
print("date_add - first review date, 100 days after hiredate")
df = df.withColumn("first_review_date", date_add(col("hiredate"), 100))
df.show()

# date_sub: move a date BACKWARD by N days - e.g. backdated eligibility window before joining
print("date_sub - eligibility date, 100 days before hiredate")
df = df.withColumn("eligibility_from", date_sub(col("hiredate"), 100))
df.show()

# add_months: move a date forward/back by MONTHS, handles month-end correctly
# (date_add by days would drift across months of different lengths)
print("add_months - appraisal date, 6 months after hiredate")
df = df.withColumn("appraisal_date", add_months(col("hiredate"), 6))
df.show()

# year/month/day: pull individual date parts out - used to GROUP BY joining year,
# analyze seasonal hiring by month, etc.
print("year, month, day - extract date parts from hiredate")
df = df.withColumn("hire_year", year(col("hiredate")))
df = df.withColumn("hire_month", month(col("hiredate")))
df = df.withColumn("hire_day", dayofmonth(col("hiredate")))
df.show()

# hour/minute/second: only meaningful on a TIMESTAMP (a plain date has no time part) -
# pulled from processed_at, e.g. for log analysis by hour of day
print("hour, minute, second - extract time parts from processed_at timestamp")
df = df.withColumn("processed_hour", hour(col("processed_at")))
df = df.withColumn("processed_minute", minute(col("processed_at")))
df = df.withColumn("processed_second", second(col("processed_at")))
df.show(truncate=False)

# unix_timestamp: date/timestamp -> epoch seconds (a plain number) - useful when you need
# to store/transfer a date as a number, or do raw second-level math
print("unix_timestamp - hiredate as epoch seconds")
df = df.withColumn("hiredate_epoch", unix_timestamp(col("hiredate")))
df.show()

# from_unixtime: epoch seconds -> readable date/time STRING - reverse of unix_timestamp,
# e.g. converting a raw epoch column from a source system back into something human-readable
print("from_unixtime - epoch seconds back to readable string")
df = df.withColumn("epoch_back_to_string", from_unixtime(col("hiredate_epoch")))
df.show(truncate=False)

# timestamp_seconds: epoch seconds -> proper TIMESTAMP type (not just a string) -
# use this when you need to keep doing date functions on the result, not just display it
print("timestamp_seconds - epoch seconds to timestamp type")
df = df.withColumn("ts_from_epoch_seconds", timestamp_seconds(col("hiredate_epoch")))
df.show(truncate=False)

# timestamp_millis: epoch MILLISECONDS -> timestamp - needed when the source system
# (Kafka, JavaScript, mobile apps) sends millis instead of seconds
print("timestamp_millis - epoch milliseconds to timestamp type")
df = df.withColumn("ts_from_epoch_millis", timestamp_millis(col("hiredate_epoch") * 1000))
df.show(truncate=False)

# months_between: fractional number of months between two dates - payroll/accrual style
# calculations need "months worked", not just a day count
print("months_between - fractional months worked till today")
df = df.withColumn("months_worked", months_between(col("today"), col("hiredate")))
df.show()

# last_day: last calendar day of that date's month - e.g. prorate first month's salary
# up to month end
print("last_day - last day of hiredate's month")
df = df.withColumn("hire_month_end", last_day(col("hiredate")))
df.show()

# next_day: first occurrence of a given weekday AFTER this date - e.g. schedule
# week-1 orientation to always start on the following Monday
print("next_day - first Monday after hiredate")
df = df.withColumn("next_monday_after_hire", next_day(col("hiredate"), "Mon"))
df.show()

# date_trunc: snap a date DOWN to the start of a unit (month/year/etc) - use to bucket
# rows into "which month" for grouping/aggregation without losing the original date
print("date_trunc - truncate hiredate to start of month")
df = df.withColumn("hiredate_month_start", date_trunc("month", col("hiredate")))
df.show(truncate=False)

# weekofyear: ISO week number (1-52/53) - useful for weekly payroll/reporting cycles
print("weekofyear - ISO week number of hiredate")
df = df.withColumn("hire_week_of_year", weekofyear(col("hiredate")))
df.show()

# dayofweek: 1=Sunday ... 7=Saturday - e.g. flag/audit employees who joined on a weekend
print("dayofweek - which weekday hiredate falls on")
df = df.withColumn("hire_day_of_week", dayofweek(col("hiredate")))
df.show()

# dayofyear: day number within the year (1-365/366) - used for seasonality/trend analysis
print("dayofyear - day number within the year")
df = df.withColumn("hire_day_of_year", dayofyear(col("hiredate")))
df.show()

# quarter: which quarter (1-4) the date falls in - standard for quarterly HR/budget reports
print("quarter - which quarter hiredate falls in")
df = df.withColumn("hire_quarter", quarter(col("hiredate")))
df.show()

print("final dataframe with all date functions applied")
df.show(truncate=False)
df.printSchema()

df.createOrReplaceTempView("emp_view")


# ============================================================
# ADVANCED REALTIME USECASES (task13 - task22)
# Combine date functions to answer actual HR/payroll questions,
# not just "call the function once".
# ============================================================

# ---- TASK13: weekend hires ----
# use case: HR wants to know who technically "joined" on a Saturday/Sunday -
# usually a sign of a backdated/adjusted hiredate in the HR system, worth auditing.
print("task13: weekend hires - employees who joined on saturday or sunday")
weekend_hires_df = df.withColumn("hire_day_name", date_format(col("hiredate"), "EEEE")) \
    .filter(col("hire_day_name").isin("Saturday", "Sunday")) \
    .select("empno", "ename", "hiredate", "hire_day_name")
weekend_hires_df.show()

print("task13: weekend hires - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate, DATE_FORMAT(hiredate,'EEEE') AS hire_day_name
    FROM emp_view
    WHERE DATE_FORMAT(hiredate,'EEEE') IN ('Saturday','Sunday')
""").show()


# ---- TASK14: salary release date - last Friday of the hire month ----
# use case: payroll is credited on the LAST FRIDAY of the month (banks/branches shut
# on weekends), not the last calendar day. next_day() returns the first weekday match
# STRICTLY AFTER the given date, so: take month-end, step back 7 days, then ask for the
# next Friday - that lands you inside the month's final 7 days, i.e. the real last Friday.
print("task14: salary release date - last friday of the hire month")
salary_release_df = df.withColumn("month_end", last_day(col("hiredate"))) \
    .withColumn("last_friday", next_day(date_sub(col("month_end"), 7), "Fri")) \
    .select("empno", "ename", "hiredate", "month_end", "last_friday")
salary_release_df.show()

print("task14: salary release date - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate,
           LAST_DAY(hiredate) AS month_end,
           NEXT_DAY(DATE_SUB(LAST_DAY(hiredate), 7), 'Fri') AS last_friday
    FROM emp_view
""").show()


# ---- TASK15: adjusted induction date ----
# use case: HR never starts onboarding on a weekend - if hiredate itself falls on
# Sat/Sun, push the actual induction/training start date to the following Monday.
print("task15: adjusted induction date - push weekend hiredate to next monday")
induction_df = df.withColumn("hire_day_name", date_format(col("hiredate"), "EEEE")) \
    .withColumn("induction_date",
                when(col("hire_day_name").isin("Saturday", "Sunday"), next_day(col("hiredate"), "Mon"))
                .otherwise(col("hiredate"))) \
    .select("empno", "ename", "hiredate", "hire_day_name", "induction_date")
induction_df.show()

print("task15: adjusted induction date - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate, DATE_FORMAT(hiredate,'EEEE') AS hire_day_name,
           CASE WHEN DATE_FORMAT(hiredate,'EEEE') IN ('Saturday','Sunday')
                THEN NEXT_DAY(hiredate,'Mon') ELSE hiredate END AS induction_date
    FROM emp_view
""").show()


# ---- TASK16: probation end date, business-day adjusted ----
# use case: probation is 90 calendar days from hiredate, but the confirmation
# meeting can't be scheduled on a weekend - if day 90 lands on Sat/Sun, roll it
# forward to the following Monday.
print("task16: probation end date - 90 days after hiredate, rolled to monday if it lands on a weekend")
probation_df = df.withColumn("probation_end_raw", date_add(col("hiredate"), 90)) \
    .withColumn("probation_end_day", date_format(col("probation_end_raw"), "EEEE")) \
    .withColumn("probation_end_final",
                when(col("probation_end_day").isin("Saturday", "Sunday"), next_day(col("probation_end_raw"), "Mon"))
                .otherwise(col("probation_end_raw"))) \
    .select("empno", "ename", "hiredate", "probation_end_raw", "probation_end_day", "probation_end_final")
probation_df.show()

print("task16: probation end date - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate,
           DATE_ADD(hiredate, 90) AS probation_end_raw,
           DATE_FORMAT(DATE_ADD(hiredate, 90), 'EEEE') AS probation_end_day,
           CASE WHEN DATE_FORMAT(DATE_ADD(hiredate, 90),'EEEE') IN ('Saturday','Sunday')
                THEN NEXT_DAY(DATE_ADD(hiredate, 90), 'Mon')
                ELSE DATE_ADD(hiredate, 90) END AS probation_end_final
    FROM emp_view
""").show()


# ---- TASK17: first salary-eligible month (15th-of-month cutoff rule) ----
# use case: common payroll rule - hired ON/BEFORE the 15th -> salary starts the SAME
# month; hired AFTER the 15th -> salary starts from the 1st of NEXT month.
print("task17: first salary-eligible month - based on 15th-of-month cutoff rule")
salary_start_df = df.withColumn("hire_day_num", dayofmonth(col("hiredate"))) \
    .withColumn("salary_start_month",
                when(col("hire_day_num") <= 15, date_trunc("month", col("hiredate")))
                .otherwise(add_months(date_trunc("month", col("hiredate")), 1))) \
    .select("empno", "ename", "hiredate", "hire_day_num", "salary_start_month")
salary_start_df.show(truncate=False)

print("task17: first salary-eligible month - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate, DAYOFMONTH(hiredate) AS hire_day_num,
           CASE WHEN DAYOFMONTH(hiredate) <= 15 THEN DATE_TRUNC('month', hiredate)
                ELSE ADD_MONTHS(DATE_TRUNC('month', hiredate), 1) END AS salary_start_month
    FROM emp_view
""").show(truncate=False)


# ---- TASK18: retirement date, business-day adjusted backward ----
# use case: retirement is 30 years of service from hiredate; the last working day
# can't fall on a weekend, so if it lands on Sat/Sun, roll it BACK to the preceding Friday.
print("task18: retirement date - 30 years after hiredate, rolled back to friday if it lands on a weekend")
retirement_df = df.withColumn("retirement_raw", add_months(col("hiredate"), 30 * 12)) \
    .withColumn("retirement_day", date_format(col("retirement_raw"), "EEEE")) \
    .withColumn("retirement_final",
                when(col("retirement_day") == "Saturday", date_sub(col("retirement_raw"), 1))
                .when(col("retirement_day") == "Sunday", date_sub(col("retirement_raw"), 2))
                .otherwise(col("retirement_raw"))) \
    .select("empno", "ename", "hiredate", "retirement_raw", "retirement_day", "retirement_final")
retirement_df.show()

print("task18: retirement date - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate,
           ADD_MONTHS(hiredate, 360) AS retirement_raw,
           DATE_FORMAT(ADD_MONTHS(hiredate, 360), 'EEEE') AS retirement_day,
           CASE WHEN DATE_FORMAT(ADD_MONTHS(hiredate, 360),'EEEE') = 'Saturday' THEN DATE_SUB(ADD_MONTHS(hiredate, 360), 1)
                WHEN DATE_FORMAT(ADD_MONTHS(hiredate, 360),'EEEE') = 'Sunday' THEN DATE_SUB(ADD_MONTHS(hiredate, 360), 2)
                ELSE ADD_MONTHS(hiredate, 360) END AS retirement_final
    FROM emp_view
""").show()


# ---- TASK19: next work anniversary from today ----
# use case: an HR dashboard needs "upcoming anniversaries" - build this year's
# anniversary date from hiredate's month/day + current year; if that date has
# ALREADY passed this year, the next one is next year instead.
# GOTCHA: someone hired on Feb 29 (leap day) has no real "Feb 29" in a non-leap
# current year - make_date(2026,2,29) throws DATETIME_FIELD_OUT_OF_BOUNDS. Fix:
# cap the day to the target month's actual last day first (least(day, days_in_month)),
# same idea as "birthday falls back to Feb 28 in non-leap years".
print("task19: next work anniversary date from today")
anniv_df = df.withColumn(
        "days_in_target_month",
        dayofmonth(last_day(make_date(year(current_date()), month(col("hiredate")), lit(1))))
    ).withColumn(
        "safe_day", least(dayofmonth(col("hiredate")), col("days_in_target_month"))
    ).withColumn("this_year_anniversary",
                 make_date(year(current_date()), month(col("hiredate")), col("safe_day"))) \
    .withColumn("next_anniversary",
                when(col("this_year_anniversary") < current_date(), add_months(col("this_year_anniversary"), 12))
                .otherwise(col("this_year_anniversary"))) \
    .select("empno", "ename", "hiredate", "next_anniversary")
anniv_df.show()

print("task19: next work anniversary date - spark sql")
spark.sql("""
    WITH safe_anniversary AS (
        SELECT empno, ename, hiredate,
               LEAST(DAY(hiredate), DAY(LAST_DAY(MAKE_DATE(YEAR(CURRENT_DATE()), MONTH(hiredate), 1)))) AS safe_day
        FROM emp_view
    )
    SELECT empno, ename, hiredate,
           CASE WHEN MAKE_DATE(YEAR(CURRENT_DATE()), MONTH(hiredate), safe_day) < CURRENT_DATE()
                THEN ADD_MONTHS(MAKE_DATE(YEAR(CURRENT_DATE()), MONTH(hiredate), safe_day), 12)
                ELSE MAKE_DATE(YEAR(CURRENT_DATE()), MONTH(hiredate), safe_day) END AS next_anniversary
    FROM safe_anniversary
""").show()


# ---- TASK20: India fiscal-year quarter mapping ----
# use case: quarter() gives the CALENDAR quarter (Jan-Mar=Q1). Indian payroll/finance
# runs on an April-start fiscal year, so Jan-Mar is actually the LAST fiscal quarter,
# not the first - needs its own when/otherwise mapping, not the built-in quarter().
print("task20: india fiscal year quarter - fiscal year starts april, not january")
fiscal_df = df.withColumn("calendar_quarter", quarter(col("hiredate"))) \
    .withColumn("fiscal_quarter",
                when(col("hire_month").between(4, 6), lit("FQ1"))
                .when(col("hire_month").between(7, 9), lit("FQ2"))
                .when(col("hire_month").between(10, 12), lit("FQ3"))
                .otherwise(lit("FQ4"))) \
    .select("empno", "ename", "hiredate", "hire_month", "calendar_quarter", "fiscal_quarter")
fiscal_df.show()

print("task20: india fiscal year quarter - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate, MONTH(hiredate) AS hire_month, QUARTER(hiredate) AS calendar_quarter,
           CASE WHEN MONTH(hiredate) BETWEEN 4 AND 6 THEN 'FQ1'
                WHEN MONTH(hiredate) BETWEEN 7 AND 9 THEN 'FQ2'
                WHEN MONTH(hiredate) BETWEEN 10 AND 12 THEN 'FQ3'
                ELSE 'FQ4' END AS fiscal_quarter
    FROM emp_view
""").show()


# ---- TASK21: long-service milestone alerts ----
# use case: flag employees who cross a 5-year milestone (5, 10, 15, 20...) THIS
# calendar year - HR wants to send milestone awards without checking every employee by hand.
print("task21: long-service milestone - employees hitting a 5-year milestone this year")
milestone_df = df.withColumn("years_of_service", year(current_date()) - col("hire_year")) \
    .withColumn("milestone_flag", when(col("years_of_service") % 5 == 0, lit("MILESTONE_YEAR")).otherwise(lit("REGULAR"))) \
    .select("empno", "ename", "hiredate", "years_of_service", "milestone_flag")
milestone_df.show()

print("task21: long-service milestone - spark sql")
spark.sql("""
    SELECT empno, ename, hiredate, (YEAR(CURRENT_DATE()) - YEAR(hiredate)) AS years_of_service,
           CASE WHEN (YEAR(CURRENT_DATE()) - YEAR(hiredate)) % 5 = 0 THEN 'MILESTONE_YEAR' ELSE 'REGULAR' END AS milestone_flag
    FROM emp_view
""").show()


# ---- TASK22: onboarding batches (same-week joiners) ----
# use case: group employees hired in the same ISO week of the same year into a shared
# training/onboarding batch - avoids running a separate induction session per employee.
print("task22: onboarding batches - group employees by hire week for shared training batch")
batch_df = df.withColumn("hire_week", weekofyear(col("hiredate"))) \
    .groupBy("hire_year", "hire_week").agg(count("*").alias("batch_size"), collect_list("ename").alias("employees")) \
    .orderBy("hire_year", "hire_week")
batch_df.show(truncate=False)

print("task22: onboarding batches - spark sql")
spark.sql("""
    SELECT hire_year, WEEKOFYEAR(hiredate) AS hire_week, COUNT(*) AS batch_size, COLLECT_LIST(ename) AS employees
    FROM emp_view
    GROUP BY hire_year, WEEKOFYEAR(hiredate)
    ORDER BY hire_year, hire_week
""").show(truncate=False)
