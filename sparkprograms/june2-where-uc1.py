from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
#data=r"C:\bigdata\drivers\bank-full.csv"
data=r"C:\bigdata\drivers\asl.csv"
df=spark.read.format("csv").option("header","true").option("sep",",").load(data)
#df.show(5)
#ndf=df.where(col("city")=="hyd")
#ndf=df.where(col("city").isin("hyd","blr","mas"))
#ndf=df.where(col("age")>=40)
#ndf=df.where((col("age")>=40) & (col("city")=="mas"))
#ndf=df.where((col("age")>=40) & (~col("city").isin("hyd","blr","mas")))
#ndf=df.where((col("age")>=50) | (col("city")=="mas"))
#ndf=df.where(col("age").between(40,50))
#ndf=df.where(~col("age").between(30,50))
#ndf=df.where(col("city").isNull())
#ndf=df.f…
