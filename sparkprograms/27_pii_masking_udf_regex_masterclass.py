# ============================================================================
# 27 - PII MASKING MASTERCLASS : phone, email, Aadhaar, PAN, credit card
# Dataset : D:/bigdata/drivers/indian_dataset.csv
#           (name, age, city, email, phone, aadhar, dob)
# Topic   : regexp_replace, regexp_extract, PYTHON UDF with `import re`,
#           overlay(), when/otherwise, native-vs-UDF comparison
#
# TWO WAYS to mask are shown:
#   (A) NATIVE spark functions  -> fast, runs in the JVM, always prefer these.
#   (B) PYTHON UDF (import re)   -> flexible, but slower; use only when native
#                                   functions cannot express the logic.
# ============================================================================

import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("pii_masking").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("D:/bigdata/drivers/indian_dataset.csv", header=True, inferSchema=True)
print("========== RAW (sensitive data) ==========")
df.show(3, truncate=False)


# ============================================================================
# PART A : NATIVE spark functions (preferred)
# ============================================================================

# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (EASY) : mask EMAIL -> keep 2 chars + domain (regexp_replace)
# ----------------------------------------------------------------------------
# regex: after the first 2 chars, replace everything up to @ with ****
df = df.withColumn(
    "email_masked",
    F.regexp_replace(F.col("email"), r"(^..)[^@]*(@.*$)", r"$1****$2")
)

# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (EASY) : mask PHONE -> show only last 4 digits
# ----------------------------------------------------------------------------
# First strip non-digits, then keep last 4, prefix with XXXXXX.
df = df.withColumn("phone_digits", F.regexp_replace("phone", r"\D", "")) \
       .withColumn("phone_masked",
                   F.concat(F.lit("XXXXXX"), F.substring("phone_digits", -4, 4)))

# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : mask AADHAAR 1234-5678-9012 -> XXXX-XXXX-9012
# ----------------------------------------------------------------------------
df = df.withColumn(
    "aadhar_masked",
    F.regexp_replace(F.col("aadhar"), r"^\d{4}-\d{4}", "XXXX-XXXX")
)
print("========== NATIVE masked columns ==========")
df.select("name", "email_masked", "phone_masked", "aadhar_masked").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : validate + extract with regexp_extract
# ----------------------------------------------------------------------------
# Pull the email provider (group 1 = text between @ and first dot).
df = df.withColumn("email_provider", F.regexp_extract("email", r"@([^.]+)\.", 1))
# Aadhaar valid only if it matches 4-4-4 digit pattern.
df = df.withColumn(
    "aadhar_valid",
    F.when(F.col("aadhar").rlike(r"^\d{4}-\d{4}-\d{4}$"), "VALID").otherwise("INVALID")
)
print("========== extract + validate ==========")
df.select("email", "email_provider", "aadhar", "aadhar_valid").show(5, truncate=False)


# ============================================================================
# PART B : PYTHON UDFs with `import re` (when you need custom logic)
# ============================================================================

# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (MEDIUM) : generic masking UDF - keep first & last, star middle
# ----------------------------------------------------------------------------
# Plain python function first ...
def mask_middle(value):
    if value is None:
        return None
    s = str(value)
    if len(s) <= 2:
        return "*" * len(s)
    return s[0] + "*" * (len(s) - 2) + s[-1]

# ... then register it as a UDF returning a string.
mask_middle_udf = F.udf(mask_middle, StringType())

df = df.withColumn("name_masked", mask_middle_udf(F.col("name")))
print("========== UDF: name masked ==========")
df.select("name", "name_masked").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : UDF that uses `import re` to mask MANY patterns in text
# ----------------------------------------------------------------------------
# Build one free-text 'profile' column, then scrub every PII pattern from it.
df = df.withColumn(
    "profile",
    F.concat_ws(" | ", F.col("name"), F.col("phone"), F.col("email"), F.col("aadhar"))
)

# compile the regex patterns ONCE at module level (fast, reused per row)
EMAIL_RE  = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_RE  = re.compile(r"(\+91[-\s]?)?\d{10}")
AADHAR_RE = re.compile(r"\d{4}-\d{4}-\d{4}")

@F.udf(returnType=StringType())
def scrub_text(txt):
    if txt is None:
        return None
    txt = EMAIL_RE.sub("<EMAIL>", txt)
    txt = AADHAR_RE.sub("<AADHAR>", txt)
    txt = PHONE_RE.sub("<PHONE>", txt)
    return txt

df = df.withColumn("profile_scrubbed", scrub_text(F.col("profile")))
print("========== UDF: full text scrub ==========")
df.select("profile_scrubbed").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 7 (HARD) : PAN masking + format check (regex on a demo column)
# ----------------------------------------------------------------------------
# Indian PAN format = 5 letters + 4 digits + 1 letter (e.g. ABCDE1234F).
# Build a demo PAN from the name so students see the pattern & masking.
def make_demo_pan(name):
    if name is None:
        return None
    letters = re.sub(r"[^A-Za-z]", "", name).upper()
    letters = (letters + "XXXXX")[:5]
    return f"{letters}1234F"

make_pan_udf = F.udf(make_demo_pan, StringType())
df = df.withColumn("pan", make_pan_udf(F.col("name")))
# mask: keep first 2 and last 1 -> AB******F
df = df.withColumn("pan_masked",
                   F.regexp_replace("pan", r"(^..).{7}(.$)", r"$1*******$2"))
df = df.withColumn("pan_valid",
                   F.when(F.col("pan").rlike(r"^[A-Z]{5}[0-9]{4}[A-Z]$"),
                          "VALID").otherwise("INVALID"))
print("========== PAN mask + validate ==========")
df.select("name", "pan", "pan_masked", "pan_valid").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 8 (HARD) : final safe-to-share dataset (drop raw PII, keep masked)
# ----------------------------------------------------------------------------
safe = df.select("name_masked", "age", "city",
                 "email_masked", "phone_masked", "aadhar_masked", "pan_masked")
print("========== SAFE DATASET ==========")
safe.show(5, truncate=False)

spark.stop()
