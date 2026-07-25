# ============================================================================
# 35 - Parsing a JSON/dict STRING column + custom multi-char delimiter
# Datasets: D:/bigdata/drivers/map-data.txt   (name + a dict-like string)
#           D:/bigdata/drivers/mixeddata.txt  (delimiter is "~|")
# Topic   : from_json, to_json, schema_of_json, MapType, StructType,
#           split on multi-char separator, get_json_object
#
# ADVANCED : very often a column holds JSON TEXT. You must parse it into a
#            real struct/map before you can query the inner keys.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, MapType

spark = SparkSession.builder.appName("json_string_col").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ============================================================================
# PART A : mixeddata.txt - a MULTI-CHARACTER delimiter "~|"
# ============================================================================
# CSV reader only takes a single-char sep, so read as text and split ourselves.
raw = spark.read.text("D:/bigdata/drivers/mixeddata.txt")
# first line is the header 'name,age' - drop it, then the field split is by comma,
# but the NAME itself contains "~|" which we clean out.
data = raw.filter(raw["value"] != "name,age")
data = data.withColumn("name_raw", F.split("value", ",").getItem(0)) \
           .withColumn("age",      F.split("value", ",").getItem(1).cast("int"))
# replace the weird "~|" joiner inside the name with a single space
data = data.withColumn("name", F.regexp_replace("name_raw", r"~\|", " "))
print("========== mixeddata cleaned ==========")
data.select("name", "age").show(truncate=False)

# dedup + count (some names repeat)
print("========== distinct people ==========")
data.dropDuplicates(["name"]).orderBy("name").show(truncate=False)


# ============================================================================
# PART B : map-data.txt - a dict string column -> real MAP
# ============================================================================
# file lines look like:  'James',{'hair':'black','eye':'brown'}
# It is NOT valid JSON (single quotes, None). We clean it, then from_json.
md = spark.read.text("D:/bigdata/drivers/map-data.txt")
md = md.filter(~md["value"].startswith("'name'"))    # drop header line

# ----------------------------------------------------------------------------
# ASSIGNMENT 1 (MEDIUM) : split name and the properties blob
# ----------------------------------------------------------------------------
md = md.withColumn("name", F.regexp_extract("value", r"^'([^']+)'", 1)) \
       .withColumn("props_raw", F.regexp_extract("value", r"(\{.*\})", 1))
print("========== raw split ==========")
md.select("name", "props_raw").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 2 (HARD) : turn the python-dict text into valid JSON
# ----------------------------------------------------------------------------
# single quotes -> double quotes, python None -> JSON null.
md = md.withColumn("props_json",
                   F.regexp_replace(F.regexp_replace("props_raw", r"'", '"'),
                                    r"\bNone\b", "null"))
print("========== valid json text ==========")
md.select("name", "props_json").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 3 (HARD) : parse JSON text into a MAP<string,string>
# ----------------------------------------------------------------------------
map_type = MapType(StringType(), StringType())
md = md.withColumn("props", F.from_json("props_json", map_type))
# now pull individual keys out of the map
md = md.withColumn("hair", F.col("props")["hair"]) \
       .withColumn("eye",  F.col("props")["eye"])
print("========== map parsed + keys extracted ==========")
md.select("name", "hair", "eye").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 4 (MEDIUM) : quick key access WITHOUT parsing (get_json_object)
# ----------------------------------------------------------------------------
# get_json_object reads one path straight from a JSON string.
md = md.withColumn("hair_direct", F.get_json_object("props_json", "$.hair"))
print("========== get_json_object ==========")
md.select("name", "hair_direct").show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 5 (HARD) : parse into a fixed STRUCT (when you know the keys)
# ----------------------------------------------------------------------------
schema = StructType([
    StructField("hair", StringType()),
    StructField("eye",  StringType()),
])
md2 = md.withColumn("props_struct", F.from_json("props_json", schema))
md2 = md2.select("name", "props_struct.hair", "props_struct.eye")
print("========== struct parsed ==========")
md2.show(truncate=False)


# ----------------------------------------------------------------------------
# ASSIGNMENT 6 (HARD) : the reverse - build a struct and write it as JSON text
# ----------------------------------------------------------------------------
back = md.select("name",
                 F.to_json(F.struct("hair", "eye")).alias("props_out"))
print("========== struct -> json string (to_json) ==========")
back.show(truncate=False)

spark.stop()
