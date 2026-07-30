# Kafka Commands Reference (Linux/Bash Edition)

Complete guide to Apache Kafka command-line tools for Bash/Linux. All commands use correct docker-compose file paths and internal broker addresses.

---

## Bootstrap Server Configuration
```
Internal: broker-1:19092,broker-2:19093,broker-3:19094
Docker Compose File: -f docker/kafka/kafka-docker-compose.yaml
Broker Containers: broker-1, broker-2, broker-3
Direct Docker Exec: docker exec broker-1 (no -f flag needed)
```

---

## Table of Contents
1. [Broker & Cluster Management](#broker--cluster-management)
2. [Topic Operations](#topic-operations)
3. [Producer Commands](#producer-commands)
4. [Consumer Commands](#consumer-commands)
5. [Configuration & Administration](#configuration--administration)
6. [Monitoring & Diagnostics](#monitoring--diagnostics)
7. [Log Operations](#log-operations)
8. [Troubleshooting Commands](#troubleshooting-commands)

---

## Broker & Cluster Management

### Start/Stop Kafka Cluster
```bash
# Start Kafka cluster
docker-compose -f docker/kafka/kafka-docker-compose.yaml up -d

# Start PostgreSQL
docker-compose -f docker/postgresql/postgresql-docker-compose.yaml up -d

# View Kafka services status
docker-compose -f docker/kafka/kafka-docker-compose.yaml ps

# View Kafka logs (follow mode)
docker-compose -f docker/kafka/kafka-docker-compose.yaml logs -f broker-1

# Stop Kafka cluster
docker-compose -f docker/kafka/kafka-docker-compose.yaml down

# Alternative: Use docker exec directly (simpler)
docker exec broker-1 # then run commands inside container
```

### Check Broker Status
```bash
# Get broker info from KRaft metadata
docker exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094

# Describe cluster (shows brokers, controller)
docker exec broker-1 /opt/kafka/bin/kafka-metadata.sh \
  --snapshot /var/lib/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --print
```

---

## Topic Operations

### Create a Topic
```bash
# Create topic with default partitions and replication factor
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --create \
  --topic my-topic \
  --partitions 3 \
  --replication-factor 3

# Create topic with custom configuration (retention)
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --create \
  --topic my-topic-compact \
  --partitions 3 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config cleanup.policy=compact

# Create topic with minimum in-sync replicas (ISR)
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --create \
  --topic my-topic-critical \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2
```

### List All Topics
```bash
# List topics
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --list

# List with detailed info
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --list \
  --under-replicated-partitions

# List topics with internal topics included
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --list --include-internal
```

### Describe Topic
```bash
# Describe single topic
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic my-topic

# Describe all topics
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe

# Show topic configuration details
docker exec broker-1 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --entity-type topic \
  --entity-name my-topic
```

### Alter Topic Configuration
```bash
# Increase partitions
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --alter \
  --topic my-topic \
  --partitions 5

# Modify retention policy (7 days in milliseconds)
docker exec broker-1 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --alter \
  --entity-type topic \
  --entity-name my-topic \
  --add-config retention.ms=604800000

# Set compression type
docker exec broker-1 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --alter \
  --entity-type topic \
  --entity-name my-topic \
  --add-config compression.type=snappy
```

### Delete Topic
```bash
# Delete topic (must enable delete.topic.enable in broker config)
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --delete \
  --topic my-topic
```

---

## Producer Commands

### Console Producer (Text Messages)
```bash
# Start interactive producer
docker exec -it broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic

# Type messages and press Ctrl+D to exit
```

### Console Producer with Key-Value
```bash
# Producer with key separator
docker exec -it broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property parse.key=true \
  --property key.separator=:

# Format: key:value
# Example:
# 1:{"emp_id": 1, "name": "John"}
# 2:{"emp_id": 2, "name": "Jane"}
```

### Producer with Custom Properties
```bash
# Producer with acknowledgment settings (acks=all for high reliability)
docker exec -it broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --producer-property acks=all \
  --producer-property compression.type=snappy

# Producer with batch tuning
docker exec -it broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --producer-property batch.size=32768 \
  --producer-property linger.ms=10
```

### Producer from File
```bash
# Send messages from file
cat messages.json | docker exec -i broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic

# With employee data
cat input_data/employees.json | docker exec -i broker-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic
```

---

## Consumer Commands

### Console Consumer (Read Messages)
```bash
# Read from beginning of topic
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --from-beginning

# Read from latest messages (real-time)
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic
```

### Consumer with Display Options
```bash
# Consumer with key display
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property print.key=true \
  --property key.separator=: \
  --from-beginning

# Consumer with timestamp display
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property print.timestamp=true \
  --from-beginning

# Consumer with partition info
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property print.partition=true \
  --from-beginning
```

### Consumer with Offset Control
```bash
# Read from specific offset
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --partition 0 \
  --offset 10

# Read last N messages
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --partition 0 \
  --offset -10
```

### Consumer with Consumer Group
```bash
# Create/join consumer group
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --group emp-consumer-group \
  --from-beginning

# Consumer group with offset reset to earliest
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --group emp-consumer-group \
  --reset-offsets \
  --to-earliest
```

### Consumer with JSON Filtering (Requires jq)
```bash
# Pretty print JSON messages
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property print.key=true \
  --from-beginning | jq '.'

# Filter JSON messages (salary > 50000)
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --from-beginning | jq 'select(.salary > 50000)'
```

---

## Configuration & Administration

### Consumer Group Management
```bash
# List all consumer groups
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --list

# Describe consumer group
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --group emp-consumer-group

# Show consumer group members
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --group emp-consumer-group \
  --members

# Detailed member info
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --group emp-consumer-group \
  --members \
  --verbose
```

### Reset Consumer Group Offset
```bash
# Reset to earliest
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --group emp-consumer-group \
  --reset-offsets \
  --to-earliest \
  --topic my-topic \
  --execute

# Reset to latest
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --group emp-consumer-group \
  --reset-offsets \
  --to-latest \
  --topic my-topic \
  --execute

# Reset to specific offset
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --group emp-consumer-group \
  --reset-offsets \
  --to-offset 100 \
  --topic my-topic \
  --partition 0 \
  --execute
```

### Delete Consumer Group
```bash
# Delete consumer group (must have no active members)
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --delete \
  --group emp-consumer-group
```

### Broker Configuration
```bash
# Describe broker configuration
docker exec broker-1 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --entity-type broker \
  --entity-name 4

# Alter broker configuration (e.g., retention)
docker exec broker-1 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --alter \
  --entity-type broker \
  --entity-name 4 \
  --add-config log.retention.hours=168
```

---

## Monitoring & Diagnostics

### Check Replication Status
```bash
# Show under-replicated partitions
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --under-replicated-partitions

# Check partition replicas for specific topic
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic my-topic
```

### Cluster Metadata
```bash
# Check cluster metadata
docker exec broker-1 /opt/kafka/bin/kafka-cluster.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  cluster-info

# Get broker API versions
docker exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094
```

### Topic Metrics
```bash
# Get topic log size and message count
docker exec broker-1 /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic-list my-topic

# Check all topics log size
docker exec broker-1 /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe
```

### Monitor Consumer Lag
```bash
# Get consumer lag for consumer group
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --group emp-consumer-group \
  --describe

# Monitor in loop (every 5 seconds)
watch -n 5 'docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --group emp-consumer-group \
  --describe'
```

---

## Log Operations

### Inspect Log Segments
```bash
# Find log segment files
docker exec broker-1 find /var/lib/kafka-logs -name "*.log" -type f

# Get log segment info
docker exec broker-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka-logs/my-topic-0/00000000000000000000.log \
  --print-data-log
```

---

## Troubleshooting Commands

### Verify Connection
```bash
# Test broker connectivity
docker exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094

# Test consumer connectivity (read 1 message with 5 second timeout)
docker exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --max-messages 1 \
  --from-beginning \
  --timeout-ms 5000
```

### Check Partition Leaders
```bash
# Verify partition leaders
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic my-topic \
  --under-replicated-partitions

# Get full partition assignment
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic my-topic
```

### Message Count & Offsets
```bash
# Get min and max offset for partition
docker exec broker-1 /opt/kafka/bin/kafka-run-class.sh \
  kafka.tools.GetOffsetShell \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic

# Get total message count
docker exec broker-1 /opt/kafka/bin/kafka-run-class.sh \
  kafka.tools.GetOffsetShell \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --time -1
```

### Replica & ISR Status
```bash
# Check in-sync replicas (ISR)
docker exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --describe \
  --topic my-topic
```

### Check Broker Logs
```bash
# View Kafka broker logs (follow mode)
docker logs -f broker-1

# View last 100 lines
docker logs broker-1 --tail 100

# View logs from specific time
docker logs broker-1 --since 2024-01-14
```

---

## Performance Testing

### Producer Performance Test
```bash
# Basic performance test
docker exec broker-1 /opt/kafka/bin/kafka-producer-perf-test.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --num-records 100000 \
  --record-size 1024 \
  --throughput 10000 \
  --producer-props acks=all

# Measure producer throughput
docker exec broker-1 /opt/kafka/bin/kafka-producer-perf-test.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --num-records 1000 \
  --record-size 512
```

### Consumer Performance Test
```bash
# Single-threaded consumer test
docker exec broker-1 /opt/kafka/bin/kafka-consumer-perf-test.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --messages 100000 \
  --threads 1

# Multi-threaded consumer test
docker exec broker-1 /opt/kafka/bin/kafka-consumer-perf-test.sh \
  --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --messages 1000000 \
  --threads 4
```

---

## Container Access

### Access Broker Shell
```bash
# Access broker-1 shell
docker exec -it broker-1 /bin/bash

# Access broker-2 shell
docker exec -it broker-2 /bin/bash

# Access broker-3 shell
docker exec -it broker-3 /bin/bash
```

### Access PostgreSQL
```bash
# Access PostgreSQL shell
docker exec -it postgres psql -U admin -d employee_db

# View PostgreSQL logs
docker logs -f postgres
```

---

## Quick Reference Cheat Sheet

| Task | Command |
|------|---------|
| List topics | `docker exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list` |
| Create topic | `docker exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --create --topic [name] --partitions 3 --replication-factor 3` |
| Describe topic | `docker exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic [name]` |
| Consumer groups | `docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list` |
| Group details | `docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --group [name]` |
| Consumer lag | `docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group [name] --describe` |

---

## Important Notes

### Bootstrap Server
- **Internal (Docker):** `broker-1:19092,broker-2:19093,broker-3:19094`
- Used when running commands inside containers
- Different from external ports (29092, 29093, 29094)

### Docker vs Docker Compose
- **Simpler:** `docker exec broker-1 ...` (recommended for Linux)
- **Verbose:** `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 ...`
- Both work identically since containers have explicit names

### Bash Syntax
- Use backslash `\` for line continuation
- Use `-it` flags for interactive commands (producer, consumer)
- Use `-i` for pipe input, `-t` for terminal

### Command Patterns
- All broker names are: `broker-1:19092`, `broker-2:19093`, `broker-3:19094`
- Full kafka script path: `/opt/kafka/bin/kafka-[script].sh`
- Bootstrap server flag: `--bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094`

---

## Tips & Tricks

### Create Aliases for Quick Access
```bash
# Add to ~/.bashrc or ~/.bash_profile
alias kafka-list='docker exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list'
alias kafka-broker='docker exec -it broker-1 /bin/bash'

# Use like: kafka-list
```

### Monitor Topic in Real-Time
```bash
# Read messages as they arrive with timestamp
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --property print.timestamp=true \
  --property print.key=true
```

### Export Topics to File
```bash
# Export all messages from topic to file
docker exec -it broker-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 \
  --topic my-topic \
  --from-beginning > my-topic-export.txt
```

### Create Script for Batch Operations
```bash
#!/bin/bash
# kafka-commands.sh

BOOTSTRAP="broker-1:19092,broker-2:19093,broker-3:19094"
CONTAINER="broker-1"

case "$1" in
  list-topics)
    docker exec $CONTAINER /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server $BOOTSTRAP --list
    ;;
  describe)
    docker exec $CONTAINER /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server $BOOTSTRAP --describe --topic $2
    ;;
  *)
    echo "Usage: $0 {list-topics|describe <topic>}"
    ;;
esac
```

---

## Troubleshooting Guide

### "Connection refused"
- ✓ Check if containers are running: `docker ps | grep broker`
- ✓ Use internal broker names: `broker-1:19092` (not `localhost:9092`)
- ✓ All three brokers must be up

### "Container not found"
- ✓ Use correct container name: `broker-1`, `broker-2`, or `broker-3` (not `kafka`)
- ✓ Check container status: `docker ps`

### "Topic not found"
- ✓ List topics first: `... --list`
- ✓ Check spelling of topic name
- ✓ Verify topic exists with: `... --describe --topic [name]`

### "bash: docker: command not found"
- ✓ Install Docker: `sudo apt-get install docker.io`
- ✓ Add user to docker group: `sudo usermod -aG docker $USER`
- ✓ Restart bash: `exec bash`

### Consumer Hangs
- ✓ Use timeout: `--timeout-ms 5000`
- ✓ Use max messages: `--max-messages 10`
- ✓ Press Ctrl+C to exit

---

## Linux-Specific Tips

### Enable Docker Service
```bash
# Start Docker daemon
sudo systemctl start docker

# Enable on boot
sudo systemctl enable docker

# Check status
sudo systemctl status docker
```

### Check Docker Network
```bash
# List Docker networks
docker network ls

# Inspect network
docker network inspect kafka_default

# Check container network
docker inspect broker-1 | grep -A 10 NetworkSettings
```

### Disk Space Issues
```bash
# Check Kafka log size
du -sh kafka-logs/

# Clean up docker (WARNING: removes unused data)
docker system prune -a

# View docker disk usage
docker system df
```

