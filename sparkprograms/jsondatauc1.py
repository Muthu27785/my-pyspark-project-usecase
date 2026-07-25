#If you open any system for example you are opening Facebook Facebook background using Jason data only in case you are using router maybe Internet router that router background using Jason data only at least WhatsApp in your local computer you are using WhatsApp background background that WhatsApp also using Jason data only everything Jason Jason Jason including cloud also clout why are all systems background using cloud I am explaining right now ?
from pyspark.sql import * 
from pyspark.sql.types import *
from pyspark.sql.functions import *
spark = SparkSession.builder.appName("PrythonPoC").master("local[*]").getOrCreate() 
spark.sparkContext.setLogLevel("ERROR")
data=r"D:\bigdata\drivers\zips.json"
df=spark.read.format("json").option("inferSchema", "true").load(data)
df=df.withColumn("loc", explode(col("loc")))
df.show(5)
df.printSchema()

#explode function is used to convert array of data into multiple rows in spark data frame.
#  In above example we have loc column which is having array of data 
# so we are using explode function to convert that array of data into multiple rows 