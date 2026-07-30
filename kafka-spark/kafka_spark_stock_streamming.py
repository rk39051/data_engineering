from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.master("local[*]").appName("kafka-spark-streamming").getOrCreate()

# Kafka configuration
kafka_options = {
    "kafka.bootstrap.servers": "broker-1:19092,broker-2:19093,broker-3:19094",
    "subscribe": "stock-events",
    "startingOffsets": "earliest"
}

# 1. DYNAMIC SCHEMA INFERENCE (using a batch read)
batch_df = spark.read.format("kafka").options(**kafka_options).load()
sample_row = batch_df.select("value").limit(1).collect()

if not sample_row:
    print("No data found in Kafka topic to infer schema. Please start the producer.")
    exit(1)

sample_json = sample_row[0][0].decode("utf-8")
schema_ddl = spark.range(1).select(schema_of_json(lit(sample_json))).collect()[0][0]
print(f"Inferred Schema DDL: {schema_ddl}")

# 2. READ STREAM
streaming_df = spark.readStream.format("kafka") \
    .options(**kafka_options) \
    .load()

# 3. TRANSFORM
# Parse JSON using the dynamically inferred schema
parsed_df = streaming_df.selectExpr(
    "topic", "partition", "offset", "timestamp","timestamp as kafka_timestamp",
    f"from_json(cast (value as string), '{schema_ddl}') as data"
)


flattened_df = parsed_df.select(
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "data.event_time",
    "data.symbol",
    "data.company_name",
    "data.sector",
    "data.exchange",
    "data.trade_details.side",
    "data.trade_details.order_type",
    "data.trade_details.quantity",
    "data.trade_details.price",
    "data.trade_details.currency",
    "data.market_depth.bid_price",
    "data.market_depth.ask_price",
    "data.market_depth.bid_quantity",
    "data.market_depth.ask_quantity",
    "data.metadata.source",
    "data.metadata.is_outlier",
    "data.metadata.is_late"
)

max_stock_price = flattened_df.groupBy(window("event_time","5 seconds"), "symbol","company_name","sector","exchange") \
    .agg(max("ask_price").alias("max_price")).orderBy("window")

max_stock_price.printSchema()
# ─────────────────────────────────────────────
# All Major Spark Streaming Sinks
# ─────────────────────────────────────────────

# 1. CONSOLE SINK
console_query = max_stock_price.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .outputMode("Complete") \
    .trigger(processingTime='3 seconds') \
    .start()

# 2. FILE SINK (Parquet, ORC, JSON, CSV)
# file_query = final_df.writeStream \
#     .format("parquet") \
#     .option("path", "../output_data/parquet_output") \
#     .option("checkpointLocation", "../checkpoint/file_sink") \
#     .outputMode("append") \
#     .start()

# 3. KAFKA SINK
# kafka_query = final_df.selectExpr("CAST(employee_id AS STRING) as key", "to_json(struct(*)) as value") \
#     .writeStream \
#     .format("kafka") \
#     .option("kafka.bootstrap.servers", "localhost:29092") \
#     .option("topic", "output-topic") \
#     .option("checkpointLocation", "../checkpoint/kafka_sink") \
#     .start()

# 4. FOREACHBATCH SINK (JDBC, NoSQL, etc.)
def process_batch(batch_df, batch_id):
    # batch_df.write.format("jdbc").save()
    pass

# foreach_batch_query = final_df.writeStream \
#     .foreachBatch(process_batch) \
#     .option("checkpointLocation", "../checkpoint/foreach_batch_sink") \
#     .start()

# 5. FOREACH SINK (Row-level)
class RowProcessor:
    def open(self, partition_id, epoch_id): return True
    def process(self, row): pass
    def close(self, error): pass

# foreach_query = final_df.writeStream \
#     .foreach(RowProcessor()) \
#     .option("checkpointLocation", "../checkpoint/foreach_sink") \
#     .start()

# 6. MEMORY SINK (Testing)
# memory_query = final_df.writeStream \
#     .queryName("test_table") \
#     .format("memory") \
#     .outputMode("append") \
#     .start()

# 7. DELTA SINK
# delta_query = final_df.writeStream \
#     .format("delta") \
#     .outputMode("append") \
#     .option("checkpointLocation", "../checkpoint/delta_sink") \
#     .start("../output_data/delta_table")

# 8. NO-OP SINK
# noop_query = final_df.writeStream \
#     .format("noop") \
#     .option("checkpointLocation", "../checkpoint/noop_sink") \
#     .start()

spark.streams.awaitAnyTermination()