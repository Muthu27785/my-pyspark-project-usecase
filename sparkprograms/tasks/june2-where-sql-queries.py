from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()

data = "D:\\bigdata\\drivers\\asl.csv"

# Three ways exist; using the format()+load() style you used:
# header="true"      -> first row has column names (name, age, city)
# inferSchema="true" -> auto-detects types so age becomes numeric
df = (spark.read.format("csv")
      .option("header", "true")
      .option("inferSchema", "true")
      .load(data))

# Create a temp view to run SQL directly
df.createOrReplaceTempView("asl")       # WHY: lets analysts/devs use plain SQL on the DataFrame

# =====================================================================
# SELECT ... WHERE  -  BASIC COMPARISON
# =====================================================================

# 1. Equal to
spark.sql("SELECT * FROM asl WHERE city = 'hyd'").show()

# 2. Not equal to
spark.sql("SELECT * FROM asl WHERE city != 'hyd'").show()
spark.sql("SELECT * FROM asl WHERE city <> 'hyd'").show()

# 3. Greater than / less than
spark.sql("SELECT * FROM asl WHERE age > 25").show()
spark.sql("SELECT * FROM asl WHERE age < 25").show()

# 4. Greater/less than or equal to
spark.sql("SELECT * FROM asl WHERE age >= 25").show()
spark.sql("SELECT * FROM asl WHERE age <= 25").show()

# =====================================================================
# SELECT ... WHERE  -  LOGICAL OPERATORS (AND / OR / NOT)
# =====================================================================

# 5. AND - both conditions must be true
spark.sql("SELECT * FROM asl WHERE city = 'hyd' AND age > 25").show()

# 6. OR - either condition true
spark.sql("SELECT * FROM asl WHERE city = 'hyd' OR city = 'del'").show()

# 7. NOT - negate condition
spark.sql("SELECT * FROM asl WHERE NOT city = 'hyd'").show()

# =====================================================================
# SELECT ... WHERE  -  BETWEEN / IN
# =====================================================================

# 8. BETWEEN - inclusive range
spark.sql("SELECT * FROM asl WHERE age BETWEEN 20 AND 30").show()

# 9. NOT BETWEEN
spark.sql("SELECT * FROM asl WHERE age NOT BETWEEN 20 AND 30").show()

# 10. IN - match any value in list
spark.sql("SELECT * FROM asl WHERE city IN ('hyd', 'del', 'blr')").show()

# 11. NOT IN
spark.sql("SELECT * FROM asl WHERE city NOT IN ('hyd', 'del')").show()

# =====================================================================
# SELECT ... WHERE  -  LIKE PATTERNS
# =====================================================================

# 12. Ends with 'd'  (e.g., city='hyd')
spark.sql("SELECT * FROM asl WHERE city LIKE '%d'").show()

# 13. Starts with 'h'
spark.sql("SELECT * FROM asl WHERE city LIKE 'h%'").show()

# 14. Contains 'yd' anywhere
spark.sql("SELECT * FROM asl WHERE city LIKE '%yd%'").show()

# 15. Exactly 3 characters long (each _ = one char)
spark.sql("SELECT * FROM asl WHERE city LIKE '___'").show()

# 16. Second char is 'y'
spark.sql("SELECT * FROM asl WHERE city LIKE '_y%'").show()

# 17. NOT LIKE
spark.sql("SELECT * FROM asl WHERE city NOT LIKE '%d'").show()

# =====================================================================
# SELECT ... WHERE  -  NULL CHECKS
# =====================================================================

# 18. IS NULL
spark.sql("SELECT * FROM asl WHERE age IS NULL").show()

# 19. IS NOT NULL
spark.sql("SELECT * FROM asl WHERE age IS NOT NULL").show()

# =====================================================================
# SUBQUERIES IN WHERE  -  SCALAR SUBQUERY
# =====================================================================

# 20. Rows with age greater than the overall average age
spark.sql("""
    SELECT *
    FROM asl
    WHERE age > (SELECT AVG(age) FROM asl)
""").show()

# 21. Row(s) with the max age (scalar subquery)
spark.sql("""
    SELECT *
    FROM asl
    WHERE age = (SELECT MAX(age) FROM asl)
""").show()

# =====================================================================
# SUBQUERIES IN WHERE  -  IN / NOT IN
# =====================================================================

# 22. Cities that have at least one person older than 25
spark.sql("""
    SELECT *
    FROM asl
    WHERE city IN (SELECT city FROM asl WHERE age > 25)
""").show()

# 23. Cities NOT in that same set
spark.sql("""
    SELECT *
    FROM asl
    WHERE city NOT IN (SELECT city FROM asl WHERE age > 25)
""").show()

# =====================================================================
# SUBQUERIES IN WHERE  -  EXISTS / NOT EXISTS (correlated)
# =====================================================================

# 24. EXISTS - rows in asl (a) where a matching city also appears with age > 30
spark.sql("""
    SELECT *
    FROM asl a
    WHERE EXISTS (
        SELECT 1 FROM asl b
        WHERE b.city = a.city AND b.age > 30
    )
""").show()

# 25. NOT EXISTS - opposite of above
spark.sql("""
    SELECT *
    FROM asl a
    WHERE NOT EXISTS (
        SELECT 1 FROM asl b
        WHERE b.city = a.city AND b.age > 30
    )
""").show()

# =====================================================================
# SUBQUERY IN FROM CLAUSE (derived table)
# =====================================================================

# 26. Wrap an aggregate result as a table, then filter it with WHERE
spark.sql("""
    SELECT *
    FROM (
        SELECT city, AVG(age) AS avg_age
        FROM asl
        GROUP BY city
    ) city_avg
    WHERE avg_age > 25
""").show()

# =====================================================================
# SUBQUERY IN SELECT CLAUSE
# =====================================================================

# 27. Show each row's age alongside the overall average age
spark.sql("""
    SELECT name, age, city,
           (SELECT AVG(age) FROM asl) AS overall_avg_age
    FROM asl
    WHERE age > (SELECT AVG(age) FROM asl)
""").show()

# =====================================================================
# COMBINED / MULTI-CONDITION EXAMPLES
# =====================================================================

# 28. AND + LIKE + BETWEEN together
spark.sql("""
    SELECT *
    FROM asl
    WHERE city LIKE '%d'
      AND age BETWEEN 18 AND 40
""").show()

# 29. Active query used for output
res = spark.sql("SELECT * FROM asl WHERE city LIKE '%d'")
res.show()
