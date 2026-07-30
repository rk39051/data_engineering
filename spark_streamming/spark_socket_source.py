from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create a Spark session
spark = SparkSession.builder \
    .appName("SocketStream") \
    .master("local[14]") \
    .getOrCreate()

df = spark.readStream.format("socket").option("host", "localhost") \
    .option("port", 9999).load()

wc=df.withColumn("word", expr("explode(split(value, ' '))")).groupBy("word").count()

wc.writeStream.format("console").options(checkPointLocation="../checkpoint/socket-source").outputMode("complete").start().awaitTermination()