from pyspark.sql import * 
from pyspark.sql.types import *
from pyspark.sql.functions import *
spark = SparkSession.builder.appName("PrythonPoC").master("local[*]").getOrCreate() 
spark.sparkContext.setLogLevel("ERROR")
data=r"D:\bigdata\drivers\Tourist_Places_Data.csv"
df=spark.read.format("csv").option("inferSchema", "true").option("header", "true").load(data)
df=df.withColumn("states", split(col("states"), ",")).withColumn("states", explode(col("states")))  

res=df.where(col("states")=="TX")
res.show(5)
res.printSchema()