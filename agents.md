# Agent Context: Data Engineering Project

This file provides context for AI agents working on the `data_engineering` project. It outlines the project's architecture, components, and goals.

## Project Overview
A real-time data engineering pipeline that ingests, processes, and stores employee data.

### Tech Stack
- **Message Broker:** Kafka (3-node KRaft cluster).
- **Processing Engine:** Apache Spark (PySpark Structured Streaming).
- **Storage:** PostgreSQL.
- **Orchestration:** Docker Compose.

## Project Structure & Context

- **`docker/`**: Contains infrastructure definitions.
    - `kafka/`: KRaft-based Kafka setup (3 controllers, 3 brokers).
    - `postgresql/`: Database setup for persistent storage.
- **`kafka-spark/`**: Core Python logic.
    - `kafka_producer.py`: Generates and sends mock employee records to Kafka.
    - `record_generator.py`: Helper script for data generation.
    - `kafka_spark_streamming.py`: PySpark application for real-time stream processing.
    - `kafka-spark-consumer.py`: Standard Kafka consumer for testing/verification.
- **`commands/`**: Documentation of useful Kafka and Docker commands.
- **`input_data/`**: Directory for source data or schemas.
- **`checkpoint/`**: Spark Streaming checkpoint directory to ensure fault tolerance.

## Data Flow
1. `kafka_producer.py` -> Produces JSON records to Kafka topic `my-topic`.
2. `kafka_spark_streamming.py` -> Consumes from Kafka, applies transformations, and (eventually) writes to PostgreSQL.

---

## 👤 User Section
*Users: Add specific instructions, current tasks, or constraints here for the agent to follow.*

### 🛠 Operational Guidelines for Agents
- **MANDATORY:** Every time `kafka_spark_streamming.py` is updated with a new transformation, you **MUST** ensure all possible output sinks (Console, Kafka, File, JDBC/foreachBatch) are updated and commented out in the code for the user to easily enable.
- **Persistence:** Maintain the `checkpoint/` directory logic for all file and Kafka sinks.

### 📝 Possible Input/Output References
<!-- 
POSSIBLE INPUT SOURCES (Spark Structured Streaming):
- Kafka: .format("kafka").option("kafka.bootstrap.servers", "host:port").option("subscribe", "topic")
- File: .format("json/csv/parquet/text").load("path/")
- Socket: .format("socket").option("host", "localhost").option("port", 9999)
- Rate: .format("rate") (For testing)

POSSIBLE OUTPUT SINKS (Spark Structured Streaming):
- Kafka: .format("kafka").option("kafka.bootstrap.servers", "host:port").option("topic", "topic")
- PostgreSQL/JDBC: .writeStream.foreachBatch(save_to_db_func)
- File: .format("json/csv/parquet/orc").option("path", "path/").option("checkpointLocation", "path/")
- Console: .format("console").option("truncate", "false")
- Memory: .format("memory").queryName("table_name")
-->

- **Current Status:** Implementing max salary aggregation logic.
- **Target Transformations:** Calculate highest paid employee per department and designation.
- **Output Requirements:** All sinks should be updated to point to the `max_salary_per_dept` DataFrame.

---
*Note: Agents should refer to this file to maintain consistency with the existing architecture and practices.*
