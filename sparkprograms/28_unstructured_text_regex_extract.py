# ============================================================================
# 28 - PARSE unstructured text : NO header, NO separator (glued fields)
# Dataset : D:/bigdata/drivers/name_Phone_email_empid_noheader_nosep.txt
#           each line: Aditi8908682121aditi.nidhi@outlook.com112233
#           = name + 10-digit-phone + email + empid  all stuck together
# Topic   : spark.read.text, regexp_extract with capture groups, import re UDF
#
# THE CHALLENGE : there is no comma to split on. We describe each field with a
#                 regular expression and pull it out with capture groups.
# ============================================================================

import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("text_regex").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# read as raw lines -> one column called 'value'
raw = spark.read.text("D:/bigdata/drivers/name_Phone_email_empid_noheader_nosep.txt")
print("========== RAW LINES ==========")
raw.show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : extract NAME = the leading letters
# ----------------------------------------------------------------------------
# ^([A-Za-z]+) = capture the run of letters at the start.
df = raw.withColumn("name", F.regexp_extract("value", r"^([A-Za-z]+)", 1))
print("========== name extracted ==========")
df.select("name").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (MEDIUM) : extract 10-digit PHONE
# ----------------------------------------------------------------------------
# (\d{10}) = the first block of exactly 10 digits (the phone).
df = df.withColumn("phone", F.regexp_extract("value", r"(\d{10})", 1))
print("========== phone extracted ==========")
df.select("name", "phone").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (MEDIUM) : extract EMAIL
# ----------------------------------------------------------------------------
# standard email pattern as one capture group.
df = df.withColumn("email",
                   F.regexp_extract("value", r"([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})", 1))
print("========== email extracted ==========")
df.select("name", "email").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (HARD) : extract EMPID = the digits AFTER the email
# ----------------------------------------------------------------------------
# Anchor on the top-level-domain then capture trailing digits.
df = df.withColumn("empid", F.regexp_extract("value", r"[A-Za-z]{2,}(\d+)$", 1))
print("========== all 4 fields (native regexp_extract) ==========")
df.select("name", "phone", "email", "empid").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : SAME parse in ONE shot with a python `import re` UDF
# ----------------------------------------------------------------------------
# Sometimes one big python regex is clearer than 4 separate extracts.
LINE_RE = re.compile(
    r"^(?P<name>[A-Za-z]+)"
    r"(?P<phone>\d{10})"
    r"(?P<email>[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})"
    r"(?P<empid>\d+)$"
)

@F.udf(returnType=StringType())
def get_domain(line):
    if line is None:
        return None
    m = LINE_RE.match(line)
    if not m:
        return None
    # return just the email domain to prove parsing worked
    return m.group("email").split("@")[1]

df = df.withColumn("email_domain", get_domain(F.col("value")))
print("========== domain via python UDF ==========")
df.select("name", "email", "email_domain").show(5, truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : data-quality - lines that FAILED to parse + provider count
# ----------------------------------------------------------------------------
print("========== rows with a bad/empty field ==========")
df.filter((F.col("name") == "") | (F.col("phone") == "") |
          (F.col("email") == "") | (F.col("empid") == "")) \
  .select("value").show(truncate=False)

print("========== customers per email provider ==========")
df.withColumn("provider", F.regexp_extract("email", r"@([^.]+)\.", 1)) \
  .groupBy("provider").count().orderBy(F.col("count").desc()).show(truncate=False)

spark.stop()
