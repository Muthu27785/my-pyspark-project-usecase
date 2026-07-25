from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
import pandas as pd 
import pandas 
spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
data=r"D:\bigdata\drivers\json_multiline.json"
df=spark.read.format("json").option("multiLine", "true").option("mode","DROPMALFORMED").load(data)
df.show()