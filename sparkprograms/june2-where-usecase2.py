from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
data=r"C:\bigdata\drivers\asl.csv"

df=spark.read.format("csv").option("header","true").option("sep",",").load(data)
#df.show()
#ndf=df.filter(col("email").rlike("(gmail|yahoo)\\.com"))
#ndf=df.groupBy("city").agg(count("name").alias("cnt")).orderBy(col("cnt").desc())
ndf=df.groupBy("city").agg(count("name").alias("cnt"), collect_list(col("name"))).orderBy(col("cnt").desc())
ndf.show(7,truncate=False)