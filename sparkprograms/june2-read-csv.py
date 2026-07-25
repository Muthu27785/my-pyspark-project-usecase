 from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("poc").master("local[*]").getOrCreate()
#data=r"C:\bigdata\drivers\bank-full.csv"
data1=r"C:\bigdata\drivers\nep.csv"
#df=spark.read.format("csv").option("header","true").option("sep",";").load(data)
dfgood=spark.read.format("csv").option("header","true").option("mode","DROPMALFORMED").load(data1)
dfall=spark.read.format("csv").option("header","true").load(data1)

ndf=dfall.subtract(dfgood)
ndf.show()
#https://archive.apache.org/dist/spark/docs/3.1.2/api/java/org/apache/spark/sql/DataFrameReader.html#csv-java.lang.String...-
