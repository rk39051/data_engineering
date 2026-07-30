from pyspark.sql.session import  SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.master("local[*]").appName("test").getOrCreate()


# Rate source

# df = spark.readStream.format("rate").option("rowsPerSecond", 2).load()
#
# df.writeStream.format("console").options(checkPointLocation="../checkpoint/rate-source") \
#     .outputMode("append").start().awaitTermination()





# Rate per micro batch
df = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 5).load()

# df.writeStream.format("console").options(checkPointLocation="../checkpoint/rate-micro-source") \
#     .outputMode("append").start().awaitTermination()


def process_row(row):
   if row["value"]%2 == 0:
       print(f"{row['timestamp']} - {row['value']}: even")


# Implementing spark foreach sink
# df.writeStream.foreach(process_row).options(checkPointLocation="../checkpoint/rate-micro-source") \
#     .outputMode("append").start().awaitTermination()

# Implementing spark foreachBatch sink
def process_batch(batch_df, batch_id):
    batch_df = batch_df.withColumn("even_odd", expr("""
    case 
    when value%2 == 0 then 'even'
    else 'odd'
    end"""))
    batch_df.show()


df.writeStream.foreachBatch(process_batch).outputMode("append").start().awaitTermination()



