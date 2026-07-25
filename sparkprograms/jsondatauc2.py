from pyspark.sql import * 
from pyspark.sql.types import *
from pyspark.sql.functions import *
spark = SparkSession.builder.appName("PrythonPoC").master("local[*]").getOrCreate() 
spark.sparkContext.setLogLevel("ERROR")
data=r"D:\bigdata\drivers\world_bank.json"
df=spark.read.format("json").option("inferSchema", "true").load(data)
df=(df.withColumn("majorsector_percent", explode(col("majorsector_percent")))
    .withColumn("mjtheme", explode(col("mjtheme")))
    .withColumn("projectdocs", explode(col("projectdocs")))
    .withColumn("sector", explode(col("sector")))
    .withColumn("sector_namecode", explode(col("sector_namecode")))
    .withColumn("theme_namecode", explode(col("theme_namecode")))
    .withColumn("theme_namecode_code", col("theme_namecode.code"))
    .withColumn("theme_namecode_name", col("theme_namecode.name"))
    .withColumn("theme1_name", col("theme1.Name"))
    .withColumn("theme1_percent", col("theme1.Percent")).drop("theme1").drop("theme_namecode")
)
df.printSchema()
#df.show(5)
#df.select("theme1","theme1_name","theme1_percent","theme_namecode","theme_namecode_code","theme_namecode_name").show(5,False)

#complex json  u have struct datatype and array datatype in json data 
# so we are using explode function to convert array of data into multiple rows 
# if structdata type df.withColumn("newcolumnname", col("parent_column.child_column"))
#   we can get the fieldname from struct column and create new column in data frame
from pyspark.sql import * 
from pyspark.sql.types import *
import re
from pyspark.sql.functions import *
spark = SparkSession.builder.appName("PrythonPoC").master("local[*]").getOrCreate() 
spark.sparkContext.setLogLevel("ERROR")
data=r"D:\bigdata\drivers\world_bank.json"
df=spark.read.format("json").option("inferSchema", "true").load(data)
from pyspark.sql.functions import lit, row_number
from pyspark.sql.window import Window
from pyspark.sql import types as T
from pyspark.sql import functions as F

# COMMAND ----------

def flatten(df):
    complex_fields = dict([
        (field.name, field.dataType) 
        for field in df.schema.fields 
        if isinstance(field.dataType, T.ArrayType) or isinstance(field.dataType, T.StructType)
    ])
    
    qualify = list(complex_fields.keys())[0] + "_"

    while len(complex_fields) != 0:
        col_name = list(complex_fields.keys())[0]
        
        if isinstance(complex_fields[col_name], T.StructType):
            expanded = [F.col(col_name + '.' + k).alias(col_name + '_' + k) 
                        for k in [ n.name for n in  complex_fields[col_name]]
                       ]
            
            df = df.select("*", *expanded).drop(col_name)
    
        elif isinstance(complex_fields[col_name], T.ArrayType): 
            df = df.withColumn(col_name, F.explode(col_name))
    
      
        complex_fields = dict([
            (field.name, field.dataType)
            for field in df.schema.fields
            if isinstance(field.dataType, T.ArrayType) or isinstance(field.dataType, T.StructType)
        ])

    return df

ndf=flatten(df).withColumnRenamed("_id_$oid","idoid")
ndf.printSchema()


'''def read_nested_json(df):
    column_list = []
    for column_name in df.schema.names:
        if isinstance(df.schema[column_name].dataType, ArrayType):
            df = df.withColumn(column_name, explode(column_name))
            column_list.append(column_name)
        elif isinstance(df.schema[column_name].dataType, StructType):
            for field in df.schema[column_name].dataType.fields:
                column_list.append(col(column_name + "." + field.name).alias(column_name + "_" + field.name))
        else:
            column_list.append(column_name)
    df = df.select(column_list)
    cols = [re.sub('[^a-zA-Z0-9]', "", c.lower()) for c in df.columns]
    df = df.toDF(*cols)
    return df


def flatten(df):
    read_nested_json_flag = True
    while read_nested_json_flag:
        df = read_nested_json(df)
        read_nested_json_flag = False
        for column_name in df.schema.names:
            if isinstance(df.schema[column_name].dataType, ArrayType):
                read_nested_json_flag = True
            elif isinstance(df.schema[column_name].dataType, StructType):
                read_nested_json_flag = True
    return df;

ndf=flatten(df)
ndf.printSchema()'''

#df.printSchema()
#df.show(5)
#df.select("theme1","theme1_name","theme1_percent","theme_namecode","theme_namecode_code","theme_namecode_name").show(5,False)

#complex json  u have struct datatype and array datatype in json data 
# so we are using explode function to convert array of data into multiple rows 
# if structdata type df.withColumn("newcolumnname", col("parent_column.child_column"))
'''df=(df.withColumn("majorsector_percent", explode(col("majorsector_percent")))
    .withColumn("mjtheme", explode(col("mjtheme")))
    .withColumn("projectdocs", explode(col("projectdocs")))
    .withColumn("sector", explode(col("sector")))
    .withColumn("sector_namecode", explode(col("sector_namecode")))
    .withColumn("theme_namecode", explode(col("theme_namecode")))
    .withColumn("theme_namecode_code", col("theme_namecode.code"))
    .withColumn("theme_namecode_name", col("theme_namecode.name"))
    .withColumn("theme1_name", col("theme1.Name"))
    .withColumn("theme1_percent", col("theme1.Percent")).drop("theme1","theme_namecode")
)'''