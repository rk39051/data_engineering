import json
from pyspark.sql.session import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.master("local[*]").appName("spark-kafka-stock-consumer").getOrCreate()

# ─────────────────────────────────────────────
# KAFKA OFFSET CONFIGURATION GUIDE
# ─────────────────────────────────────────────
# You can control the starting and ending points of your read:
#
# 1. "earliest": Start from the beginning of the topic.
# 2. "latest": Start from the very end (only new messages).
# 3. JSON Offset: Specific partition offsets.
#    .option("startingOffsets", '{"stock-events":{"0":10,"1":20}}')
# 4. JSON Timestamp: Specific time (Spark 3.0+).
#    .option("startingOffsetsByTimestamp", '{"stock-events":{"0": 1611151200000}}')
# ─────────────────────────────────────────────

df = spark.read.format("kafka") \
    .option("kafka.bootstrap.servers", "broker-1:19092,broker-2:19093,broker-3:19094") \
    .option("subscribe", "stock-events") \
    .option("startingOffsets", "earliest") \
    .load()

# Basic Metadata Selection
df = df.selectExpr(
    "Cast(value as string) as json_payload", 
    "timestamp as kafka_timestamp", 
    "offset", 
    "partition",
    "topic"
)

try:
    sample_row = df.select("json_payload").first()
    if sample_row:
        sample_json_str = sample_row[0]
        # Pretty print the sample JSON record
        print("\n--- Sample JSON Record ---")
        print(json.dumps(json.loads(sample_json_str), indent=4))
        
        # Infer Schema
        sample_schema = spark.range(1).select(schema_of_json(lit(sample_json_str))).collect()[0][0]
        
        # Parse JSON and Flatten
        parsed_df = df.withColumn("data", from_json(col("json_payload"), sample_schema))
        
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
        
        print("\n--- Flattened Stock Details ---")
        flattened_df.show(20, False)
        
        print("\n--- Inferred Schema (DDL) ---")
        print(sample_schema)
        
    else:
        print("No data found in 'stock-events' topic.")
except Exception as e:
    print(f"Error: {e}")
