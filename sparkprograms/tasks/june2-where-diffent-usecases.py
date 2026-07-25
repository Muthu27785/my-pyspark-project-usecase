from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = (SparkSession.builder
    .appName("local-dev")
    .master("local[4]")                          # match physical cores, not logical (8) — avoids oversubscription/context-switch overhead
    .config("spark.driver.memory", "4g")          # leave ~10-11GB for OS/IDE/other apps
    .config("spark.driver.maxResultSize", "1g")
    .config("spark.sql.shuffle.partitions", "8")  # local[4] → 8 partitions is plenty; default 200 causes tiny-task overhead + more objects in memory
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.enabled", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

data = "D:\\bigdata\\drivers\\us-500.csv"

df = (spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(data))

# WHY: zip has mixed forms in source file (70116, "08014", 416) -> inferSchema
# widens the whole column to DoubleType (shows as 416.0) and quoted leading-zero
# zips lose their zero. Force a clean IntegerType so numeric WHERE compares
# (>=, between, etc.) behave predictably instead of tripping on mixed types.
df = df.withColumn("zip", col("zip").cast("int"))

df.createOrReplaceTempView("us500")

# columns: first_name, last_name, company_name, address, city, county,
#          state, zip, phone1, phone2, email, web

# =====================================================================
# 1. equal to
# =====================================================================
ndf = df.where(col("city") == "Brighton")
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city = 'Brighton'").show()

# =====================================================================
# 2. not equal to
# =====================================================================
ndf = df.where(col("city") != "Brighton")
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city != 'Brighton'").show()

# =====================================================================
# 3. isin - match any value in list
# =====================================================================
ndf = df.where(col("city").isin("Brighton", "Bridgeport", "Anchorage"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city IN ('Brighton','Bridgeport','Anchorage')").show()

# =====================================================================
# 4. ~isin - NOT in list
# =====================================================================
ndf = df.where(~col("city").isin("Brighton", "Bridgeport", "Anchorage"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city NOT IN ('Brighton','Bridgeport','Anchorage')").show()

# =====================================================================
# 5. greater than / equal to (zip)
# =====================================================================
ndf = df.where(col("zip") >= 70000)
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip >= 70000").show()

# =====================================================================
# 6. less than
# =====================================================================
ndf = df.where(col("zip") < 500)
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip < 500").show()

# =====================================================================
# 7. AND - multiple condition, both true
# =====================================================================
ndf = df.where((col("zip") >= 70000) & (col("state") == "LA"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip >= 70000 AND state = 'LA'").show()

# =====================================================================
# 8. AND + NOT isin combo
# =====================================================================
ndf = df.where((col("zip") >= 500) & (~col("city").isin("Brighton", "Bridgeport", "Anchorage")))
ndf.show()
spark.sql("""
    SELECT * FROM us500
    WHERE zip >= 500
      AND city NOT IN ('Brighton','Bridgeport','Anchorage')
""").show()

# =====================================================================
# 9. OR - either condition true
# =====================================================================
ndf = df.where((col("zip") >= 90000) | (col("city") == "Bridgeport"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip >= 90000 OR city = 'Bridgeport'").show()

# =====================================================================
# 10. between - inclusive range
# =====================================================================
ndf = df.where(col("zip").between(400, 900))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip BETWEEN 400 AND 900").show()



# =====================================================================
# 11. ~between - outside range
# =====================================================================
ndf = df.where(~col("zip").between(400, 900))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip NOT BETWEEN 400 AND 900").show()

# =====================================================================
# 12. isNull
# =====================================================================
ndf = df.where(col("city").isNull())
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city IS NULL").show()

# =====================================================================
# 13. isNotNull
# =====================================================================
ndf = df.where(col("city").isNotNull())
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city IS NOT NULL").show()

# =====================================================================
# 14. like - starts with 'B'
# =====================================================================
ndf = df.filter(col("city").like("B%"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city LIKE 'B%'").show()

# =====================================================================
# 15. like - contains 'a' anywhere
# =====================================================================
ndf = df.filter(col("city").like("%a%"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city LIKE '%a%'").show()

# =====================================================================
# 16. like - ends with 'a'
# =====================================================================
ndf = df.filter(col("city").like("%a"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city LIKE '%a'").show()

# =====================================================================
# 17. NOT like
# =====================================================================
ndf = df.filter(~col("city").like("B%"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city NOT LIKE 'B%'").show()

# =====================================================================
# 18. rlike - regex, starts with vowel
# =====================================================================
ndf = df.filter(col("city").rlike("^[aeiouAEIOU]"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE city RLIKE '^[aeiouAEIOU]'").show()

# =====================================================================
# 19. rlike - ends with digit-free state code pattern (2 uppercase letters)
# =====================================================================
ndf = df.filter(col("state").rlike("^[A-Z]{2}$"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE state RLIKE '^[A-Z]{2}$'").show()

# =====================================================================
# 20. contains - substring match (email domain check)
# =====================================================================
ndf = df.filter(col("email").contains("gmail.com"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE email LIKE '%gmail.com%'").show()

# =====================================================================
# 21. startswith
# =====================================================================
ndf = df.filter(col("web").startswith("http://www.c"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE web LIKE 'http://www.c%'").show()

# =====================================================================
# 22. endswith
# =====================================================================
ndf = df.filter(col("email").endswith(".org"))
ndf.show()
spark.sql("SELECT * FROM us500 WHERE email LIKE '%.org'").show()

# =====================================================================
# 23. equalTo on numeric column via expr string
# =====================================================================
ndf = df.where("zip = 99501")
ndf.show()
spark.sql("SELECT * FROM us500 WHERE zip = 99501").show()

# =====================================================================
# 24. multiple AND/OR combined with parentheses
# =====================================================================
ndf = df.where((col("state") == "LA") | ((col("state") == "MI") & (col("zip") < 500)))
ndf.show()
spark.sql("""
    SELECT * FROM us500
    WHERE state = 'LA'
       OR (state = 'MI' AND zip < 500)
""").show()

# =====================================================================
# 25. filter on derived/aggregated column - subquery style (avg zip per state)
# =====================================================================
ndf = (df.groupBy("state").agg(avg("zip").alias("avg_zip"))
       .where(col("avg_zip") > 500))
ndf.show()
spark.sql("""
    SELECT * FROM (
        SELECT state, AVG(zip) AS avg_zip
        FROM us500
        GROUP BY state
    ) t
    WHERE avg_zip > 500
""").show()
