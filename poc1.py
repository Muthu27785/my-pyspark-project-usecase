import os
import sys

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import *
from pyspark.sql.types import *
from pyspark.sql.functions import *
spark =SparkSession.builder.appName("pysparkpoc").master("local[*]").getOrCreate()
data=r"C:\bigdata\drivers\bank_full.csv"



df = spark.read.format("csv").option("header","true").option("sep",",").load(data)
df.show(5)

#spark when it reading csv data ....
