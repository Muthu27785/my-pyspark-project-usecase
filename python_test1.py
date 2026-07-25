from pyspark.sql import *
from pyspark.sql.types import *
from pyspark.sql.functions import *
spark =SparkSession.builder.appName("pysparkpoc").master("local[*]").getOrCreate()
data=r"C:\Users\Muthukumar\DB_Batch_Jul26\drivers\asl.csv"
df = spark.read.format("csv").option("inferSchema","true").option("header","true").load(data)
df.show(5)