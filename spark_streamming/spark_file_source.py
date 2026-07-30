from pyspark.cloudpickle import dynamic_subimport
from pyspark.sql.session import SparkSession
from pyspark.sql.functions import *


spark = SparkSession.builder.master("local[*]").appName("test").getOrCreate()

x =spark.read.json(r"C:\Users\rupes\Downloads\employees.json",multiLine=True)
x.show(1,False)
dynamic_schema = x.schema
print(dynamic_schema)

print(x.dtypes)



df = spark.readStream.format("json").options(multiLine=True) \
    .schema(dynamic_schema).load("../input_data/streamming/")

df.writeStream.format("console").options(checkPointLocation="../checkpoint/json-file-source",truncate=False) \
    .outputMode("append").start().awaitTermination()