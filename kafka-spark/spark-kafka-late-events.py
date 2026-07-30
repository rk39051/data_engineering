from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.master("local[*]").appName("kafka-spark-late-events").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.readStream.format("kafka")\
    .option("kafka.bootstrap.servers","localhost:29092,localhost:29093,localhost:29094")\
    .option("subscribe","my-topic") \
    .option("startingOffsets","latest") \
    .option("kafka.security.protocol","plaintext") \
    .load()

schema = """
event_time string,
data string
"""


df = df.selectExpr("CAST(key AS STRING) key", "CAST(value AS STRING) value", "timestamp as kafka_timestamp") \
    .withColumn("json",expr(f"from_json(value,'{schema}')")) \
    .withColumn("event_time", expr("cast(json.event_time as timestamp)"))\
    .selectExpr("event_time","json.data as data")


df = df.withColumn("word", expr("explode(split(data, ' '))")) \
    .withWatermark("event_time","10 minutes")\
    .groupBy(window("event_time", "5 minutes"), "word").count()


# df.writeStream.format("console") \
#     .options(truncate="false",checkpointLocation="../checkpoint/late_events")\
#     .outputMode("complete")\
#     .trigger(processingTime="5 Seconds")\
#     .start().awaitTermination()



# Using withWatermark
df.writeStream.format("console") \
    .options(truncate="false",checkpointLocation="../checkpoint/late_events_watermark") \
    .outputMode("complete") \
    .trigger(processingTime="5 Seconds") \
    .start().awaitTermination()
