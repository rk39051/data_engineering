# Data Engineering Project: Kafka to Spark Streaming Pipeline

This project demonstrates a real-time data engineering pipeline where employee data is produced to Kafka and consumed using Spark Streaming for processing.

## Architecture

- **Kafka Cluster**: A 3-node KRaft-based cluster (3 controllers + 3 brokers) for distributed data ingestion.
- **Spark Streaming**: A PySpark consumer that reads data from Kafka and processes it.
- **PostgreSQL**: A database for storing processed data (setup included).

---

## 🚀 Getting Started

### 1. Start the Infrastructure

Run the following command to start the Kafka cluster and PostgreSQL:

```bash
# Start Kafka (3 controllers, 3 brokers)
docker-compose -f docker/kafka/kafka-docker-compose.yaml up -d

# Start PostgreSQL
docker-compose -f docker/postgresql/postgresql-docker-compose.yaml up -d
```

### 2. Prepare the Environment

Create a virtual environment and install dependencies:

```bash
python -m venv .venv
source .venv/bin/activate  # or .venv\Scripts\activate on Windows
pip install kafka-python pyspark
```

### 3. Run the Pipeline

1.  **Start the Producer**: This script generates random employee records and sends them to the `my-topic`.
    ```bash
    python kafka-spark/kafka_producer.py
    ```
2.  **Start the Spark Consumer**: This script consumes the data from Kafka using Spark.
    ```bash
    python kafka-spark/kafka-spark-consumer.py
    ```

---

## 🛠 Configuration Details

### Kafka Log Retention Policy
The Kafka brokers are configured with a retention policy to manage disk space. In `docker/kafka/kafka-docker-compose.yaml`, you can adjust:

*   `KAFKA_LOG_RETENTION_HOURS`: Set to `168` (7 days) by default.
*   `KAFKA_LOG_RETENTION_BYTES`: Maximum size before deletion (currently `-1` for unlimited).
*   `KAFKA_LOG_SEGMENT_BYTES`: Maximum size of a single segment (1GB).

To apply new retention settings:
```bash
docker-compose -f docker/kafka/kafka-docker-compose.yaml up -d
```

### Useful Commands
Check the `commands/kafka` file for a comprehensive list of commands for:
*   Creating/Listing/Deleting topics.
*   Interactive producers/consumers.
*   Monitoring consumer group lag.
*   Checking cluster metadata.

---

## 📁 Project Structure
*   `docker/`: Docker Compose configurations.
*   `kafka-spark/`: Python source code for producers and consumers.
*   `kafka-logs/`: Persistent storage for Kafka data (mapped to containers).
*   `commands/`: Shell command reference for manual operations.
