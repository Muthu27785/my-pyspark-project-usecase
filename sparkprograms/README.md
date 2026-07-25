# PySpark Practice Programs (for students)

All programs read from `D:/bigdata/drivers/` and are written in a **simple,
step-by-step (imperative) style** with heavy comments. Each file is an
**assignment sheet**: tasks start EASY at the top and get HARDER at the bottom.

Every file uses both the **DataFrame API** and **spark.sql** so you learn both.

## How to run one file
```bash
spark-submit D:/bigdata/pysparkcode/sparkprograms/01_asl_data_cleaning_nafill_nadrop.py
```
Or inside a notebook / `pyspark` shell, paste the code block by block.

## File index (easy topic -> advanced)

| # | File | Dataset | Main skills you learn |
|---|------|---------|-----------------------|
| 01 | asl_data_cleaning_nafill_nadrop | asl.csv | `na.drop`, `na.fill`, trim, dedup, average-imputation |
| 02 | empmysql_data_cleaning_dedup | empmysql.csv | trim, cast types, fill nulls, dropDuplicates, SQL summary |
| 03 | marks_rank_window_functions | marks_rank.csv | `rank`, `dense_rank`, `row_number`, `ntile`, top-N per group |
| 04 | name_age_dept_sal_groupby_agg | name_age_dept_sal.csv | `groupBy`, `agg`, HAVING, ROLLUP, countDistinct |
| 05 | students_marks_pivot_groupby | students_marks.csv | `pivot`, pass/fail, percentage, grade, class rank |
| 06 | datemultiformat_date_parsing | datemultiformat.csv | multi-format `to_date` + `coalesce`, `date_format` |
| 07 | unixtimestamp_date_functions | unixTimestampData_namedobcity.csv | `from_unixtime`, age, `months_between`, next birthday |
| 08 | donations_window_running_total | donations_new_tx.csv | running total, `lag`/`lead`, gap in days |
| 09 | names_monthwise_salaries_array_explode | names_monthwise_salaries.csv | string->array, `explode`, `aggregate`, array funcs |
| 10 | tourist_places_split_explode | Tourist_Places_Data.csv | `split`, `explode`, `array_contains`, `collect_list` |
| 11 | indian_dataset_string_functions | indian_dataset.csv | case/substring/regex, split name, PII masking |
| 12 | joins_customers_orders_products | join_*.csv | inner/left/right/full/semi/anti joins, 3-table report |
| 13 | coforge_stock_window_analytics | coforge_6months.csv | daily return, moving average, drawdown |
| 14 | ecommerce_orders_groupby_sql | ecommerce_orders_data.csv | pure `spark.sql`: WHERE/GROUP BY/CASE/window |
| 15 | tickets_timestamp_sla_diff | tickets_data.csv | timestamp diff, SLA breach, open tickets |
| 16 | iot_events_epoch_aggregation | iot_events_data.csv | epoch->time, alerts, per-plant aggregation |
| 17 | electricity_bill_when_otherwise | electricity-bill.csv | `when/otherwise`, slabs, cost per unit |
| 18 | customer_kyc_pipe_delimiter | customer_kyc_activity.csv | reading `|` delimited files, activity flags |
| 19 | fiscal_date_parts_make_date | fiscal_date_parts.csv | `make_date`, `make_timestamp`, quarter, between |
| 20 | hotel_bookings_date_overlap | hotel_bookings.csv | date overlap / double-booking detection |
| 21 | join_sales_union_incremental | join_sales_2026050*.csv | `unionByName`, dedup, incremental load, wildcard read |
| 22 | name_phones_emails_unpivot_stack | name-phones-emails.csv | UNPIVOT with `stack`, array+explode, tidy contacts |
| 23 | indian_employees_capstone_mixed | indian_employees.csv | CAPSTONE: cleaning+dates+window+pivot+SQL, write out |
| 24 | taxes_union_compare | india_national + telangana taxes | union of different schemas, category compare, pivot |

## Advanced set (25-35) — new formats, UDFs, regex, nested data, timezones

Professional style: list comprehensions over `df.columns`, python UDFs with
`import re`, `regexp_extract` / `regexp_replace`, `from_json`, `MapType`, UTC
timezone conversions, window `lag`/`lead`.

| # | File | Dataset | Main skills you learn |
|---|------|---------|-----------------------|
| 25 | worldbank_nested_json_explode | world_bank.json | nested struct (`$oid`), array-of-struct `explode`, getField |
| 26 | zips_json_array_window | zips.json | array index `loc[0]`, window rank per state, % of total |
| 27 | pii_masking_udf_regex_masterclass | indian_dataset.csv | mask phone/email/Aadhaar/PAN, native regex **vs** python UDF |
| 28 | unstructured_text_regex_extract | name_Phone_email_empid_noheader_nosep.txt | no-sep text, `regexp_extract` groups, `import re` UDF |
| 29 | multiline_json_badrecord_window | json_multiline.json | `multiLine` read, bad record, dedup, window |
| 30 | tsv_employee_loans_lag_lead | employee_tenure_loans.tsv | tab file, `lag`/`lead`, `add_months`, UTC stamp |
| 31 | users_dat_double_colon_mapping | users.dat | `::` split, `create_map` lookup, UDF code→label |
| 32 | oscars_text_window_regex | Oscars.txt | tab+quotes, `d-MMM-yyyy`, regex birthplace, repeat-winner window |
| 33 | utc_timestamp_timezone_masterclass | iot_events_data.csv | epoch↔ts, `to_utc_timestamp`, `from_utc_timestamp`, offsets |
| 34 | data_profiling_quality_report | nullsdata.txt + employees | reusable null/blank/distinct/fill-rate via list comprehension |
| 35 | json_string_column_from_json_maptype | map-data.txt, mixeddata.txt | `from_json`, `MapType`, `get_json_object`, multi-char delimiter |

## Doc-style set (36-45) — built from your teaching notes

These mirror `spark-date-functions-usecases.txt` and
`spark-most-frequently-used-dataframe-functions.txt`, using the exact style
(imperative, `from pyspark.sql.functions import *`, step-by-step) on datasets
that exist in `D:/bigdata/drivers/`.

| # | File | Dataset | Covers |
|---|------|---------|--------|
| 36 | date_functions_masterclass | empmysql.csv | to_date(multi-fmt coalesce), date_add/sub, date_format, current_date/ts+timeZone, datediff/months_between, year/quarter/…, dayofweek/month/year, last_day/next_day, date_trunc, last Friday, last working day |
| 37 | unix_timestamp_timezone_born_first | unixTimestampData_namedobcity.csv | from_unixtime, unix_timestamp, born-first ordering, from_utc/to_utc many zones, rank+lag gap, offset hours |
| 38 | regexp_replace_masterclass | us-500.csv, indian_dataset.csv | remove 1/many chars, negated classes `[^0-5]`/`[5-9]`, Aadhaar mask (3 ways), email mask |
| 39 | substring_substring_index | us-500.csv | substring by position, substring_index `@`/`.` with +/- counts, provider extract |
| 40 | collect_list_set_when_round | us-500.csv, empmysql.csv | collect_list vs collect_set, when/otherwise, round/ceil/floor |
| 41 | from_json_to_json_struct | multi_csv_jsoncolumn_data.txt, donations_new_tx.csv | from_json→struct→flat, get_json_object, to_json/to_csv, struct packing |
| 42 | multi_structure_cleaning_union | multi_csv_json_mixed_data.txt | CSV+JSON mixed lines → parse each → unionByName |
| 43 | pivot_transpose_rollup_cube | ecommerce_orders_data.csv | pivot values→columns, rollup, cube, SQL WITH ROLLUP |
| 44 | window_functions_full | us-500.csv, empmysql.csv, donations_new_tx.csv | rank/dense_rank/row_number/ntile/percent_rank, lead/lag/first, 2nd-highest, dedup, latest, SQL |
| 45 | union_nullcount_udf_singleline_explode | in-code | union vs unionByName(allowMissingColumns), null-count comprehension, UDF(import re), single-line explode |

## Databricks notebook (46) — NYSE company list assignments

`46_NYSE_companylist_assignments.ipynb` — a full **Databricks-ready** notebook
built from `companylist_noheader.csv` (pipe-delimited, no header). Markdown
**assignment** cell + code **answer** cell, 20 tasks easy→advanced: `toDF(*cols)`
rename, drop junk, cast types, placeholder→null + null-count comprehension,
groupBy/agg, regexp_replace/regexp_extract, when/otherwise CapSize bands,
window dense_rank/row_number/percent_rank/ntile, marketcap share, IPO-year,
collect_list/set, pivot, spark.sql, save as Delta/parquet, + 5 challenge tasks.
Open in Databricks (upload CSV to `dbfs:/FileStore/tables/` and adjust `path`).

## Professional patterns cheat-sheet (used above)
```python
# null count for EVERY column in one line
df.select(*[F.count(F.when(F.col(c).isNull(), c)).alias(f"{c}_nulls") for c in df.columns]).show()

# python UDF with import re
import re
from pyspark.sql.types import StringType
PAT = re.compile(r"\d{4}-\d{4}-\d{4}")
scrub = F.udf(lambda s: PAT.sub("<AADHAR>", s) if s else s, StringType())

# code -> label lookup without a UDF
from itertools import chain
m = F.create_map([F.lit(x) for x in chain(*{1:"a",2:"b"}.items())])
df.withColumn("label", m[F.col("code")])

# UTC conversions
F.to_utc_timestamp(ts, "Asia/Kolkata")     # local -> UTC
F.from_utc_timestamp(utc, "America/New_York")  # UTC -> local
```

## Suggested learning order
1. Cleaning: **01, 02, 17**
2. Group / aggregate: **04, 05, 14, 16**
3. Dates: **06, 07, 15, 19, 20**
4. Windows: **03, 08, 13**
5. Arrays / unpivot: **09, 10, 22**
6. Strings / PII: **11, 18**
7. Joins / union: **12, 21, 24**
8. Final exam: **23**

## Extra datasets to practice on your own
`us-500.csv`, `cloth_reviews.csv`, `donations_details.csv`, `payroll_data.csv`,
`join_departments.csv`, `join_inventory.csv`, `join_returns.csv`,
`datechange.csv`, `Name_phones_emails.csv`, `indian_dataset.csv`.
Try re-doing the assignments above on these files.

## Notes
- Outputs (from files that save) go to `D:/bigdata/pysparkcode/output/`.
- `inferSchema=True` lets Spark guess types; for very dirty files read as
  string first and cast yourself (see file 02).
- Function reference: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html
